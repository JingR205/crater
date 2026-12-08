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
	"errors"
	"reflect"
	"regexp"
	"testing"
	"time"
)

const testLocalReference = "localhost/crater-snapshot:0123456789abcdef"

type commandRunnerFunc func(context.Context, string, ...string) (CommandResult, error)

func (fn commandRunnerFunc) Run(ctx context.Context, name string, args ...string) (CommandResult, error) {
	return fn(ctx, name, args...)
}

func TestCapturerUsesExactContainerWithoutShell(t *testing.T) {
	var gotName string
	var gotArgs []string
	runner := commandRunnerFunc(func(_ context.Context, name string, args ...string) (CommandResult, error) {
		gotName = name
		gotArgs = append([]string(nil), args...)
		return CommandResult{Output: "committed"}, nil
	})
	capturer, err := NewCapturer(&CapturerConfig{
		Runner:           runner,
		NerdctlBinary:    "/usr/local/bin/nerdctl",
		ContainerdSocket: "/run/containerd/../containerd/containerd.sock",
		NerdctlDataRoot:  "/tmp/nerdctl/../nerdctl",
		RuntimeNamespace: "k8s.io",
		Timeout:          time.Minute,
	})
	if err != nil {
		t.Fatalf("NewCapturer() error = %v", err)
	}
	request := CaptureRequest{
		ContainerID: "container-id-with-$()-characters",
		ExitedAt:    time.Date(2026, time.November, 17, 1, 2, 3, 4, time.UTC),
	}
	result, err := capturer.Capture(t.Context(), request)
	if err != nil {
		t.Fatalf("Capture() error = %v", err)
	}
	if gotName != "/usr/local/bin/nerdctl" {
		t.Fatalf("command name = %q", gotName)
	}
	wantArgs := []string{
		"--address", "/run/containerd/containerd.sock",
		"--data-root", "/tmp/nerdctl",
		"-n", "k8s.io", "commit", "--pause=false", request.ContainerID, result.LocalReference,
	}
	if !reflect.DeepEqual(gotArgs, wantArgs) {
		t.Fatalf("command args = %#v, want %#v", gotArgs, wantArgs)
	}
	if matched := regexp.MustCompile(`^localhost/crater-snapshot:[a-f0-9]{16}$`).MatchString(result.LocalReference); !matched {
		t.Fatalf("unsafe local reference %q", result.LocalReference)
	}
	if result.Output != "committed" || result.OutputTruncated {
		t.Fatalf("Capture() result = %#v", result)
	}
	if second, secondErr := capturer.Capture(t.Context(), CaptureRequest{
		ContainerID: request.ContainerID,
		ExitedAt:    request.ExitedAt.Truncate(time.Second),
	}); secondErr != nil || second.LocalReference != result.LocalReference {
		t.Fatalf("repeated Capture() = %#v, %v; want stable local reference regardless of ExitedAt precision", second, secondErr)
	}
}

func TestCapturerEnforcesTimeout(t *testing.T) {
	runner := commandRunnerFunc(func(ctx context.Context, _ string, _ ...string) (CommandResult, error) {
		<-ctx.Done()
		return CommandResult{}, ctx.Err()
	})
	capturer, err := NewCapturer(&CapturerConfig{
		Runner: runner, NerdctlBinary: "nerdctl", ContainerdSocket: "/run/containerd/containerd.sock",
		NerdctlDataRoot:  "/tmp/nerdctl",
		RuntimeNamespace: "k8s.io", Timeout: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewCapturer() error = %v", err)
	}
	_, err = capturer.Capture(t.Context(), CaptureRequest{ContainerID: "container-1"})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Capture() error = %v, want context deadline exceeded", err)
	}
}

func TestCapturerReturnsBoundedOutputMetadataOnFailure(t *testing.T) {
	wantErr := errors.New("commit failed")
	runner := commandRunnerFunc(func(_ context.Context, _ string, _ ...string) (CommandResult, error) {
		return CommandResult{Output: "bounded", Truncated: true}, wantErr
	})
	capturer, err := NewCapturer(&CapturerConfig{
		Runner: runner, NerdctlBinary: "nerdctl", ContainerdSocket: "/run/containerd/containerd.sock",
		NerdctlDataRoot:  "/tmp/nerdctl",
		RuntimeNamespace: "k8s.io", Timeout: time.Second,
	})
	if err != nil {
		t.Fatalf("NewCapturer() error = %v", err)
	}
	result, err := capturer.Capture(t.Context(), CaptureRequest{ContainerID: "container-1"})
	if !errors.Is(err, wantErr) {
		t.Fatalf("Capture() error = %v, want wrapped command error", err)
	}
	if result.Output != "bounded" || !result.OutputTruncated {
		t.Fatalf("Capture() result = %#v", result)
	}
}

func TestNewCapturerRejectsInvalidPaths(t *testing.T) {
	if _, err := NewCapturer(nil); err == nil {
		t.Fatal("NewCapturer() accepted a nil config")
	}

	const validSocket = "/run/containerd/containerd.sock"
	const validDataRoot = "/tmp/nerdctl"
	runner := commandRunnerFunc(func(context.Context, string, ...string) (CommandResult, error) {
		return CommandResult{}, nil
	})
	tests := []struct {
		name       string
		socketPath string
		dataRoot   string
	}{
		{name: "empty socket", socketPath: "  ", dataRoot: validDataRoot},
		{name: "relative socket", socketPath: "run/containerd/containerd.sock", dataRoot: validDataRoot},
		{name: "empty data root", socketPath: validSocket, dataRoot: "  "},
		{name: "relative data root", socketPath: validSocket, dataRoot: "tmp/nerdctl"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := NewCapturer(&CapturerConfig{
				Runner:           runner,
				NerdctlBinary:    "nerdctl",
				ContainerdSocket: test.socketPath,
				NerdctlDataRoot:  test.dataRoot,
				RuntimeNamespace: "k8s.io",
				Timeout:          time.Second,
			})
			if err == nil {
				t.Fatalf("NewCapturer() error = nil, want invalid path error")
			}
		})
	}
}

func TestCapturerRemoveIsScopedAndIdempotent(t *testing.T) {
	var calls [][]string
	runner := commandRunnerFunc(func(_ context.Context, _ string, args ...string) (CommandResult, error) {
		calls = append(calls, append([]string(nil), args...))
		return CommandResult{Output: "image not found"}, errors.New("exit status 1")
	})
	capturer, err := NewCapturer(&CapturerConfig{
		Runner: runner, NerdctlBinary: "nerdctl", ContainerdSocket: "/run/containerd/containerd.sock",
		NerdctlDataRoot: "/tmp/nerdctl", RuntimeNamespace: "k8s.io", Timeout: time.Second,
	})
	if err != nil {
		t.Fatalf("NewCapturer() error = %v", err)
	}
	reference := testLocalReference
	if err := capturer.Remove(t.Context(), reference); err != nil {
		t.Fatalf("Remove() error = %v", err)
	}
	want := []string{
		"--address", "/run/containerd/containerd.sock", "--data-root", "/tmp/nerdctl",
		"-n", "k8s.io", "rmi", reference,
	}
	if len(calls) != 1 || !reflect.DeepEqual(calls[0], want) {
		t.Fatalf("Remove() calls = %#v, want %#v", calls, want)
	}
	if err := capturer.Remove(t.Context(), "registry.example/project/image:tag"); err == nil {
		t.Fatal("Remove() accepted a non-local Snapshot reference")
	}
}

func TestCapturerListsOnlyValidatedReservedReferences(t *testing.T) {
	var gotArgs []string
	runner := commandRunnerFunc(func(_ context.Context, _ string, args ...string) (CommandResult, error) {
		gotArgs = append([]string(nil), args...)
		return CommandResult{Output: "localhost/crater-snapshot:bbbbbbbbbbbbbbbb\n" +
			"localhost/crater-snapshot:aaaaaaaaaaaaaaaa\n" +
			"localhost/crater-snapshot:bbbbbbbbbbbbbbbb\n"}, nil
	})
	capturer, err := NewCapturer(&CapturerConfig{
		Runner: runner, NerdctlBinary: "nerdctl", ContainerdSocket: "/run/containerd/containerd.sock",
		NerdctlDataRoot: "/tmp/nerdctl", RuntimeNamespace: "k8s.io", Timeout: time.Second,
	})
	if err != nil {
		t.Fatalf("NewCapturer() error = %v", err)
	}
	references, err := capturer.ListLocalReferences(t.Context())
	if err != nil {
		t.Fatalf("ListLocalReferences() error = %v", err)
	}
	wantReferences := []string{
		"localhost/crater-snapshot:aaaaaaaaaaaaaaaa",
		"localhost/crater-snapshot:bbbbbbbbbbbbbbbb",
	}
	if !reflect.DeepEqual(references, wantReferences) {
		t.Fatalf("references = %v, want %v", references, wantReferences)
	}
	wantArgs := []string{
		"--address", "/run/containerd/containerd.sock", "--data-root", "/tmp/nerdctl",
		"-n", "k8s.io", "images", "--filter", "reference=" + localReferenceRepository + ":*",
		"--format", "{{.Repository}}:{{.Tag}}",
	}
	if !reflect.DeepEqual(gotArgs, wantArgs) {
		t.Fatalf("ListLocalReferences() args = %#v, want %#v", gotArgs, wantArgs)
	}
}

func TestCapturerRejectsUnsafeOrTruncatedImageInventory(t *testing.T) {
	for _, result := range []CommandResult{
		{Output: "registry.example/unrelated:image"},
		{Output: "localhost/crater-snapshot:aaaaaaaaaaaaaaaa", Truncated: true},
	} {
		runner := commandRunnerFunc(func(context.Context, string, ...string) (CommandResult, error) {
			return result, nil
		})
		capturer, err := NewCapturer(&CapturerConfig{
			Runner: runner, NerdctlBinary: "nerdctl", ContainerdSocket: "/run/containerd/containerd.sock",
			NerdctlDataRoot: "/tmp/nerdctl", RuntimeNamespace: "k8s.io", Timeout: time.Second,
		})
		if err != nil {
			t.Fatalf("NewCapturer() error = %v", err)
		}
		if _, err := capturer.ListLocalReferences(t.Context()); err == nil {
			t.Fatalf("ListLocalReferences() accepted result %#v", result)
		}
	}
}

func TestLimitedWriterTruncatesWithoutShortWrite(t *testing.T) {
	writer := newLimitedWriter(5)
	if written, err := writer.Write([]byte("abcdefgh")); err != nil || written != 8 {
		t.Fatalf("Write() = %d, %v; want 8, nil", written, err)
	}
	if writer.String() != "abcde" || !writer.Truncated() {
		t.Fatalf("limited writer = %q, truncated=%v", writer.String(), writer.Truncated())
	}
}
