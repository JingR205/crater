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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"regexp"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"
)

const (
	maximumBackendResponseBytes = 1024 * 1024
	maximumBackendMessageRunes  = 256
	minimumInternalTokenLength  = 32
)

var operationIDPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)

// RegistrationAction tells the Agent whether to retain or delete its local capture.
type RegistrationAction string

const (
	RegistrationQueued          RegistrationAction = "queued"
	RegistrationDiscard         RegistrationAction = "discard"
	RegistrationAlreadyFinished RegistrationAction = "already_finished"
	RegistrationRetry           RegistrationAction = "retry"
)

// SnapshotRegistration is the Backend response to a durable local capture.
type SnapshotRegistration struct {
	OperationID           string             `json:"operationID"`
	Action                RegistrationAction `json:"action"`
	Status                string             `json:"status"`
	Stage                 string             `json:"stage,omitempty"`
	LocalRetentionSeconds int64              `json:"localRetentionSeconds"`
	RetryAfterSeconds     int64              `json:"retryAfterSeconds,omitempty"`
}

// SnapshotOperationStatus is the Backend-authoritative cleanup decision.
type SnapshotOperationStatus struct {
	OperationID       string `json:"operationID"`
	Stage             string `json:"stage,omitempty"`
	Status            string `json:"status"`
	CanDeleteLocal    bool   `json:"canDeleteLocal"`
	RetryAfterSeconds int64  `json:"retryAfterSeconds,omitempty"`
}

// SnapshotBackend coordinates registration and status without exposing registry credentials.
type SnapshotBackend interface {
	Register(ctx context.Context, payload *SnapshotRegisterPayload) (*SnapshotRegistration, error)
	Status(ctx context.Context, operationID string) (*SnapshotOperationStatus, error)
}

// SnapshotHeartbeatBackend reports node Agent liveness independently of capture registration.
type SnapshotHeartbeatBackend interface {
	Heartbeat(
		ctx context.Context,
		nodeName string,
		payload *SnapshotDaemonHeartbeatPayload,
	) (*SnapshotDaemonHeartbeatAcknowledgement, error)
}

type SnapshotDaemonHeartbeatPayload struct {
	DaemonVersion string `json:"daemonVersion"`
	Mode          string `json:"mode"`
}

type SnapshotDaemonHeartbeatAcknowledgement struct {
	LastHeartbeatAt          time.Time `json:"lastHeartbeatAt"`
	HeartbeatIntervalSeconds int64     `json:"heartbeatIntervalSeconds"`
	OfflineAfterSeconds      int64     `json:"offlineAfterSeconds"`
}

type backendEnvelope[T any] struct {
	Code    int    `json:"code"`
	Data    T      `json:"data"`
	Message string `json:"msg"`
}

// BackendHTTPStatusError reports a non-2xx HTTP status returned by the Snapshot Backend
// without exposing raw response body content in logs or error strings.
type BackendHTTPStatusError struct {
	StatusCode int
}

func (e *BackendHTTPStatusError) Error() string {
	return fmt.Sprintf("snapshot Backend returned HTTP %d", e.StatusCode)
}

// IsPermanent reports whether retrying the exact same registration request cannot succeed.
func (e *BackendHTTPStatusError) IsPermanent() bool {
	return e.StatusCode == http.StatusBadRequest ||
		e.StatusCode == http.StatusNotFound ||
		e.StatusCode == http.StatusConflict ||
		e.StatusCode == http.StatusUnprocessableEntity
}

// HTTPBackendClient calls only the dedicated internal Snapshot endpoints.
type HTTPBackendClient struct {
	baseURL *url.URL
	token   string
	client  *http.Client
}

// NewHTTPBackendClient validates all connection settings before any request is sent.
func NewHTTPBackendClient(
	baseURL, token string,
	timeout time.Duration,
	client *http.Client,
) (*HTTPBackendClient, error) {
	parsed, err := url.Parse(strings.TrimSpace(baseURL))
	if err != nil {
		return nil, fmt.Errorf("parse Snapshot Backend URL: %w", err)
	}
	if (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" ||
		parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return nil, fmt.Errorf("snapshot Backend URL must be an absolute HTTP(S) URL without credentials, query, or fragment")
	}
	parsed.Path = strings.TrimRight(parsed.Path, "/")
	parsed.RawPath = ""
	token = strings.TrimSpace(token)
	if len(token) < minimumInternalTokenLength {
		return nil, fmt.Errorf("snapshot Backend token must contain at least %d characters", minimumInternalTokenLength)
	}
	if timeout <= 0 {
		return nil, fmt.Errorf("snapshot Backend timeout must be positive")
	}
	if client == nil {
		client = &http.Client{}
	}
	clientCopy := *client
	clientCopy.Timeout = timeout
	clientCopy.CheckRedirect = func(_ *http.Request, _ []*http.Request) error {
		return http.ErrUseLastResponse
	}
	client = &clientCopy
	return &HTTPBackendClient{baseURL: parsed, token: token, client: client}, nil
}

func (c *HTTPBackendClient) Register(
	ctx context.Context,
	payload *SnapshotRegisterPayload,
) (*SnapshotRegistration, error) {
	if payload == nil {
		return nil, fmt.Errorf("snapshot registration payload is required")
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("encode Snapshot registration: %w", err)
	}
	var envelope backendEnvelope[SnapshotRegistration]
	if err := c.do(ctx, http.MethodPost, "internal/v1/node-snapshots/register", body, &envelope); err != nil {
		return nil, err
	}
	if envelope.Data.Action == "" {
		return nil, fmt.Errorf("snapshot Backend returned an empty registration action")
	}
	return &envelope.Data, nil
}

func (c *HTTPBackendClient) Status(
	ctx context.Context,
	operationID string,
) (*SnapshotOperationStatus, error) {
	operationID = strings.TrimSpace(operationID)
	if !operationIDPattern.MatchString(operationID) {
		return nil, fmt.Errorf("snapshot operation ID is invalid")
	}
	var envelope backendEnvelope[SnapshotOperationStatus]
	endpoint := path.Join("internal/v1/node-snapshots", operationID)
	if err := c.do(ctx, http.MethodGet, endpoint, nil, &envelope); err != nil {
		return nil, err
	}
	if envelope.Data.OperationID != operationID {
		return nil, fmt.Errorf("snapshot Backend returned a mismatched operation ID")
	}
	return &envelope.Data, nil
}

func (c *HTTPBackendClient) Heartbeat(
	ctx context.Context,
	nodeName string,
	payload *SnapshotDaemonHeartbeatPayload,
) (*SnapshotDaemonHeartbeatAcknowledgement, error) {
	nodeName = strings.TrimSpace(nodeName)
	if problems := validation.IsDNS1123Subdomain(nodeName); len(problems) != 0 {
		return nil, fmt.Errorf("snapshot daemon node name is invalid")
	}
	if payload == nil {
		return nil, fmt.Errorf("snapshot daemon heartbeat payload is required")
	}
	payloadCopy := *payload
	payloadCopy.DaemonVersion = strings.TrimSpace(payloadCopy.DaemonVersion)
	payloadCopy.Mode = strings.TrimSpace(payloadCopy.Mode)
	if payloadCopy.DaemonVersion == "" || len(payloadCopy.DaemonVersion) > 64 {
		return nil, fmt.Errorf("snapshot daemon version is invalid")
	}
	if payloadCopy.Mode != string(ModeObserve) && payloadCopy.Mode != string(ModeCapture) {
		return nil, fmt.Errorf("snapshot daemon mode is invalid")
	}
	body, err := json.Marshal(&payloadCopy)
	if err != nil {
		return nil, fmt.Errorf("encode Snapshot Daemon heartbeat: %w", err)
	}
	var envelope backendEnvelope[SnapshotDaemonHeartbeatAcknowledgement]
	endpoint := path.Join("internal/v1/snapshotds", nodeName, "heartbeat")
	if err := c.do(ctx, http.MethodPut, endpoint, body, &envelope); err != nil {
		return nil, err
	}
	if envelope.Data.HeartbeatIntervalSeconds <= 0 ||
		envelope.Data.OfflineAfterSeconds < envelope.Data.HeartbeatIntervalSeconds {
		return nil, fmt.Errorf("snapshot Backend returned an invalid heartbeat policy")
	}
	return &envelope.Data, nil
}

func (c *HTTPBackendClient) do(
	ctx context.Context,
	method, endpoint string,
	body []byte,
	output any,
) error {
	requestURL := *c.baseURL
	requestURL.Path = strings.TrimRight(c.baseURL.Path, "/") + "/" + strings.TrimLeft(endpoint, "/")
	request, err := http.NewRequestWithContext(ctx, method, requestURL.String(), bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("create Snapshot Backend request: %w", err)
	}
	request.Header.Set("Authorization", "Bearer "+c.token)
	request.Header.Set("Accept", "application/json")
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := c.client.Do(request)
	if err != nil {
		return fmt.Errorf("call Snapshot Backend: %w", err)
	}
	defer func() { _ = response.Body.Close() }()
	limited := io.LimitReader(response.Body, maximumBackendResponseBytes+1)
	responseBody, err := io.ReadAll(limited)
	if err != nil {
		return fmt.Errorf("read Snapshot Backend response: %w", err)
	}
	if len(responseBody) > maximumBackendResponseBytes {
		return fmt.Errorf("snapshot Backend response exceeds size limit")
	}
	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		return &BackendHTTPStatusError{StatusCode: response.StatusCode}
	}
	if err := json.Unmarshal(responseBody, output); err != nil {
		return fmt.Errorf("decode Snapshot Backend response: %w", err)
	}
	code, message, err := envelopeResult(output)
	if err != nil {
		return err
	}
	if code != 0 {
		if message == "" {
			message = "Snapshot Backend rejected the request"
		}
		return fmt.Errorf("snapshot Backend error %d: %s", code, truncateText(message, maximumBackendMessageRunes))
	}
	return nil
}

func envelopeResult(value any) (code int, message string, err error) {
	switch envelope := value.(type) {
	case *backendEnvelope[SnapshotRegistration]:
		return envelope.Code, envelope.Message, nil
	case *backendEnvelope[SnapshotOperationStatus]:
		return envelope.Code, envelope.Message, nil
	case *backendEnvelope[SnapshotDaemonHeartbeatAcknowledgement]:
		return envelope.Code, envelope.Message, nil
	default:
		return 0, "", fmt.Errorf("unsupported Snapshot Backend response type")
	}
}

func truncateText(value string, maximum int) string {
	runes := []rune(strings.TrimSpace(value))
	if len(runes) <= maximum {
		return string(runes)
	}
	return string(runes[:maximum])
}
