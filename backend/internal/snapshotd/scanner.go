// Copyright 2026 The Crater Project Team, RAIDS-Lab
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package snapshotd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/raids-lab/crater/pkg/utils"
)

const (
	defaultScannerMaxAttempts = 5
	defaultScannerRetryDelay  = 2 * time.Minute
	scannerHistorySubdir      = "scanner"
	scannerHistoryFileName    = "scan-history.json"
	scannerHistoryVersion     = 1
	maxScannerHistoryEntries  = 512
	maxScannerHistoryBytes    = 256 * 1024
)

// ExitedCandidateLister lists exited containers still retained on the local node.
type ExitedCandidateLister interface {
	ExitedCandidates() []ExitedPodCandidate
}

type scanHistoryEntry struct {
	Done        bool      `json:"done"`
	Attempts    int       `json:"attempts"`
	NextRetryAt time.Time `json:"nextRetryAt,omitempty"`
	UpdatedAt   time.Time `json:"updatedAt"`
}

type scanHistoryFile struct {
	Version int                         `json:"version"`
	Entries map[string]scanHistoryEntry `json:"entries"`
}

// PeriodicScannerConfig defines the dependencies for periodic missed-exit recovery.
type PeriodicScannerConfig struct {
	Lister         ExitedCandidateLister
	MetadataLoader MetadataLoader
	Processor      CaptureProcessor
	Queue          CaptureQueue
	StateDirectory string
	Interval       time.Duration
	MaxAttempts    int
	RetryDelay     time.Duration
	Logger         *slog.Logger
	Clock          func() time.Time
}

// PeriodicScanner periodically inspects retained exited Pods on this node and captures
// any eligible container missed during daemon restarts, queue saturation, or transient failures.
type PeriodicScanner struct {
	lister         ExitedCandidateLister
	metadataLoader MetadataLoader
	processor      CaptureProcessor
	queue          CaptureQueue
	historyPath    string
	interval       time.Duration
	maxAttempts    int
	retryDelay     time.Duration
	logger         *slog.Logger
	now            func() time.Time

	mu      sync.Mutex
	entries map[string]scanHistoryEntry
}

// NewPeriodicScanner validates dependencies and loads any persisted scan history.
func NewPeriodicScanner(config *PeriodicScannerConfig) (*PeriodicScanner, error) {
	if config == nil || config.Lister == nil || config.MetadataLoader == nil ||
		config.Processor == nil || config.Queue == nil {
		return nil, fmt.Errorf("periodic scanner dependencies are required")
	}
	if config.Interval <= 0 {
		return nil, fmt.Errorf("periodic scanner interval must be positive")
	}
	maxAttempts := config.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = defaultScannerMaxAttempts
	}
	retryDelay := config.RetryDelay
	if retryDelay <= 0 {
		retryDelay = defaultScannerRetryDelay
	}
	logger := config.Logger
	if logger == nil {
		logger = slog.Default()
	}
	clock := config.Clock
	if clock == nil {
		clock = time.Now
	}
	var historyPath string
	if config.StateDirectory != "" {
		if !filepath.IsAbs(config.StateDirectory) {
			return nil, fmt.Errorf("periodic scanner state directory must be absolute")
		}
		// Keep scan history in a subdirectory so FileQueue's root *.json scan never sees it.
		historyPath = filepath.Join(filepath.Clean(config.StateDirectory), scannerHistorySubdir, scannerHistoryFileName)
	}
	scanner := &PeriodicScanner{
		lister:         config.Lister,
		metadataLoader: config.MetadataLoader,
		processor:      config.Processor,
		queue:          config.Queue,
		historyPath:    historyPath,
		interval:       config.Interval,
		maxAttempts:    maxAttempts,
		retryDelay:     retryDelay,
		logger:         logger,
		now:            clock,
		entries:        make(map[string]scanHistoryEntry),
	}
	if historyPath != "" {
		if err := scanner.loadHistory(); err != nil {
			logger.Warn("failed to load snapshot scan history, starting fresh", "error", sanitizeError(err))
		}
	}
	return scanner, nil
}

// MarkDone records that one canonical exit event has been completed or permanently rejected.
func (s *PeriodicScanner) MarkDone(idempotencyKey string) {
	if !queueKeyPattern.MatchString(idempotencyKey) {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	entry := s.entries[idempotencyKey]
	entry.Done = true
	entry.UpdatedAt = s.now().UTC()
	s.entries[idempotencyKey] = entry
	s.pruneAndSaveLocked()
}

// Run executes an initial scan and then scans on each configured interval until ctx is canceled.
func (s *PeriodicScanner) Run(ctx context.Context) error {
	s.ScanOnce(ctx)
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			s.ScanOnce(ctx)
		}
	}
}

// ScanOnce inspects all retained exited Pods on this node and captures eligible missed ones.
func (s *PeriodicScanner) ScanOnce(ctx context.Context) {
	candidates := s.lister.ExitedCandidates()
	for i := range candidates {
		if ctx.Err() != nil {
			return
		}
		s.processCandidate(ctx, &candidates[i])
	}
}

func (s *PeriodicScanner) processCandidate(ctx context.Context, candidate *ExitedPodCandidate) {
	containerIDHash := utils.HashRuntimeContainerID(candidate.Event.ContainerID)
	key := utils.CanonicalSnapshotEventKey(
		candidate.Metadata.PodNamespace,
		candidate.Metadata.PodUID,
		candidate.Metadata.ContainerName,
		containerIDHash,
	)
	if !s.shouldAttempt(key) {
		return
	}
	if _, err := s.queue.Get(key); err == nil {
		return
	} else if !errors.Is(err, errQueueRecordMissing) {
		s.logger.Warn("periodic scan queue lookup failed", "error", sanitizeError(err))
		return
	}

	metadata, err := s.metadataLoader.Load(ctx, candidate.Event.ContainerID)
	if err != nil {
		s.recordFailure(key, err)
		return
	}
	if _, err := s.processor.Process(ctx, candidate.Event, &metadata); err != nil {
		if isTransientResourceDeferral(err) {
			s.logger.Info("periodic scan deferred due to transient node resource pressure",
				"snapshot", correlationID(key),
				"error", sanitizeError(err),
			)
			return
		}
		s.recordFailure(key, err)
		return
	}
	s.logger.Info("periodic scan captured missed exited container", "snapshot", correlationID(key))
}

func isTransientResourceDeferral(err error) bool {
	return errors.Is(err, ErrQueueFull) ||
		errors.Is(err, ErrNodeDiskPressure) ||
		errors.Is(err, ErrInsufficientDisk) ||
		errors.Is(err, ErrDiskSpaceUnavailable)
}

func (s *PeriodicScanner) shouldAttempt(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, found := s.entries[key]
	if !found {
		return true
	}
	if entry.Done || entry.Attempts >= s.maxAttempts {
		return false
	}
	return !entry.NextRetryAt.After(s.now().UTC())
}

func (s *PeriodicScanner) recordFailure(key string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now().UTC()
	entry := s.entries[key]
	entry.Attempts++
	entry.UpdatedAt = now
	entry.NextRetryAt = now.Add(s.retryDelay * time.Duration(entry.Attempts))
	s.entries[key] = entry
	s.pruneAndSaveLocked()
	s.logger.Warn("periodic scan capture attempt failed",
		"snapshot", correlationID(key),
		"attempts", entry.Attempts,
		"max_attempts", s.maxAttempts,
		"error", sanitizeError(err),
	)
}

func (s *PeriodicScanner) loadHistory() error {
	file, err := os.Open(s.historyPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer func() { _ = file.Close() }()
	data, err := io.ReadAll(io.LimitReader(file, maxScannerHistoryBytes+1))
	if err != nil {
		return err
	}
	if len(data) > maxScannerHistoryBytes {
		return fmt.Errorf("scan history exceeds size limit")
	}
	var parsed scanHistoryFile
	if err := json.Unmarshal(data, &parsed); err != nil {
		return err
	}
	if parsed.Version != scannerHistoryVersion {
		return fmt.Errorf("unsupported scan history version %d", parsed.Version)
	}
	if parsed.Entries != nil {
		s.entries = parsed.Entries
	}
	return nil
}

func (s *PeriodicScanner) pruneAndSaveLocked() {
	if len(s.entries) > maxScannerHistoryEntries {
		type keyTime struct {
			key string
			at  time.Time
		}
		items := make([]keyTime, 0, len(s.entries))
		for k, v := range s.entries {
			items = append(items, keyTime{key: k, at: v.UpdatedAt})
		}
		sort.Slice(items, func(i, j int) bool {
			return items[i].at.Before(items[j].at)
		})
		excess := len(items) - maxScannerHistoryEntries
		for i := range excess {
			delete(s.entries, items[i].key)
		}
	}
	if s.historyPath == "" {
		return
	}
	payload := scanHistoryFile{
		Version: scannerHistoryVersion,
		Entries: s.entries,
	}
	data, err := json.Marshal(&payload)
	if err != nil {
		s.logger.Warn("failed to marshal snapshot scan history", "error", sanitizeError(err))
		return
	}
	if len(data) > maxScannerHistoryBytes {
		s.logger.Warn("snapshot scan history exceeds size limit, skipping persistence", "bytes", len(data))
		return
	}
	dir := filepath.Dir(s.historyPath)
	if err := os.MkdirAll(dir, queueDirectoryMode); err != nil {
		s.logger.Warn("failed to create snapshot scan history directory", "error", sanitizeError(err))
		return
	}
	tmp, err := os.CreateTemp(dir, ".scan-history-*.tmp")
	if err != nil {
		s.logger.Warn("failed to create temporary snapshot scan history file", "error", sanitizeError(err))
		return
	}
	tmpPath := tmp.Name()
	defer func() { _ = os.Remove(tmpPath) }()
	if err := tmp.Chmod(queueRecordMode); err != nil {
		_ = tmp.Close()
		s.logger.Warn("failed to chmod snapshot scan history file", "error", sanitizeError(err))
		return
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		s.logger.Warn("failed to write snapshot scan history file", "error", sanitizeError(err))
		return
	}
	if err := tmp.Close(); err != nil {
		s.logger.Warn("failed to close snapshot scan history file", "error", sanitizeError(err))
		return
	}
	if err := os.Rename(tmpPath, s.historyPath); err != nil {
		s.logger.Warn("failed to replace snapshot scan history file", "error", sanitizeError(err))
	}
}
