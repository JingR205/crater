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

package snapshotagent

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"
)

type commandCall struct {
	name string
	args []string
}

func TestPusherRetriesAndAlwaysRemovesRemoteAlias(t *testing.T) {
	var calls []commandCall
	pushAttempts := 0
	runner := commandRunnerFunc(func(_ context.Context, name string, args ...string) (CommandResult, error) {
		calls = append(calls, commandCall{name: name, args: append([]string(nil), args...)})
		if args[6] == "push" {
			pushAttempts++
			if pushAttempts == 1 {
				return CommandResult{}, errors.New("temporary registry failure")
			}
		}
		return CommandResult{}, nil
	})
	pusher := testPusher(t, runner, 3)
	pusher.sleep = func(context.Context, time.Duration) error { return nil }
	local := "localhost/crater-snapshot:0123456789abcdef"
	remote := "registry.example/user-alice/snapshot-job:0123456789abcdef"
	if err := pusher.Push(t.Context(), local, remote); err != nil {
		t.Fatalf("Push() error = %v", err)
	}
	commands := make([]string, 0, len(calls))
	for i := range calls {
		commands = append(commands, calls[i].args[6])
	}
	if want := []string{"tag", "push", "push", "rmi"}; !reflect.DeepEqual(commands, want) {
		t.Fatalf("commands = %v, want %v", commands, want)
	}
	if calls[len(calls)-1].args[len(calls[len(calls)-1].args)-1] != remote {
		t.Fatalf("cleanup target = %v, want remote alias", calls[len(calls)-1].args)
	}
}

func TestPusherCleansAliasAfterPushFailureAndCancellation(t *testing.T) {
	for _, test := range []struct {
		name   string
		cancel bool
	}{
		{name: "failure"},
		{name: "cancellation", cancel: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var commands []string
			runner := commandRunnerFunc(func(commandCtx context.Context, _ string, args ...string) (CommandResult, error) {
				command := args[6]
				commands = append(commands, command)
				if command == "tag" && test.cancel {
					cancel()
					return CommandResult{}, nil
				}
				if command == "push" {
					if test.cancel {
						return CommandResult{}, commandCtx.Err()
					}
					return CommandResult{}, errors.New("push failed")
				}
				return CommandResult{}, nil
			})
			pusher := testPusher(t, runner, 1)
			err := pusher.Push(ctx,
				"localhost/crater-snapshot:0123456789abcdef",
				"registry.example/user-alice/snapshot-job:0123456789abcdef",
			)
			if err == nil {
				t.Fatal("Push() error = nil")
			}
			want := []string{"tag", "push", "rmi"}
			if test.cancel {
				want = []string{"tag", "rmi"}
			}
			if !reflect.DeepEqual(commands, want) {
				t.Fatalf("commands = %v, want %v", commands, want)
			}
		})
	}
}

func TestPusherRejectsUnscopedReferencesBeforeCommands(t *testing.T) {
	called := false
	pusher := testPusher(t, commandRunnerFunc(func(context.Context, string, ...string) (CommandResult, error) {
		called = true
		return CommandResult{}, nil
	}), 1)
	if err := pusher.Push(
		t.Context(),
		"docker.io/library/alpine:latest",
		"https://registry.example/project/image:tag",
	); err == nil {
		t.Fatal("Push() accepted unsafe references")
	}
	if called {
		t.Fatal("Push() executed a command for unsafe references")
	}
}

func testPusher(t *testing.T, runner CommandRunner, attempts int) *Pusher {
	t.Helper()
	pusher, err := NewPusher(&PusherConfig{
		Runner: runner, NerdctlBinary: "/usr/local/bin/nerdctl",
		ContainerdSocket: "/run/containerd/containerd.sock",
		NerdctlDataRoot:  "/tmp/nerdctl",
		RuntimeNamespace: "k8s.io",
		Timeout:          time.Second,
		MaxAttempts:      attempts,
		InitialBackoff:   time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewPusher() error = %v", err)
	}
	return pusher
}
