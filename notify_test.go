package main

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

type fakeAsyncPublisher struct {
	publish func(subj string, data []byte, opts ...nats.PubOpt) (*nats.PubAck, error)
}

func (f fakeAsyncPublisher) Publish(subj string, data []byte, opts ...nats.PubOpt) (*nats.PubAck, error) {
	return f.publish(subj, data, opts...)
}

type fakeSyncRequester struct {
	request func(ctx context.Context, subj string, data []byte) (*nats.Msg, error)
}

func (f fakeSyncRequester) RequestWithContext(ctx context.Context, subj string, data []byte) (*nats.Msg, error) {
	return f.request(ctx, subj, data)
}

func TestPublishAsyncPublishesToJetStream(t *testing.T) {
	payload := []byte("hello")
	calls := 0
	publisher := fakeAsyncPublisher{
		publish: func(subj string, data []byte, opts ...nats.PubOpt) (*nats.PubAck, error) {
			calls++
			if subj != "piper.ASYNC.jobs" {
				t.Fatalf("subject = %q, want %q", subj, "piper.ASYNC.jobs")
			}
			if string(data) != string(payload) {
				t.Fatalf("data = %q, want %q", data, payload)
			}
			if len(opts) == 0 {
				t.Fatal("expected context publish option")
			}
			return &nats.PubAck{Stream: "PIPER"}, nil
		},
	}

	if err := publishAsync(context.Background(), publisher, "piper.ASYNC.jobs", payload); err != nil {
		t.Fatalf("publishAsync() unexpected error: %v", err)
	}
	if calls != 1 {
		t.Fatalf("Publish called %d times, want 1", calls)
	}
}

func TestPublishAsyncWrapsPublishError(t *testing.T) {
	expected := errors.New("no stream")
	publisher := fakeAsyncPublisher{
		publish: func(subj string, data []byte, opts ...nats.PubOpt) (*nats.PubAck, error) {
			return nil, expected
		},
	}

	err := publishAsync(context.Background(), publisher, "piper.ASYNC.jobs", []byte("hello"))
	if !errors.Is(err, expected) {
		t.Fatalf("publishAsync() error = %v, want wrapped %v", err, expected)
	}
}

func TestPublishAsyncReturnsContextErrorWhenCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	publisher := fakeAsyncPublisher{
		publish: func(subj string, data []byte, opts ...nats.PubOpt) (*nats.PubAck, error) {
			return nil, errors.New("publish failed after cancellation")
		},
	}

	err := publishAsync(ctx, publisher, "piper.ASYNC.jobs", []byte("hello"))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("publishAsync() error = %v, want context.Canceled", err)
	}
}

func TestPublishSyncRetriesNonContextErrors(t *testing.T) {
	calls := 0
	requester := fakeSyncRequester{
		request: func(ctx context.Context, subj string, data []byte) (*nats.Msg, error) {
			calls++
			if subj != "piper.jobs" {
				t.Fatalf("subject = %q, want %q", subj, "piper.jobs")
			}
			if string(data) != "hello" {
				t.Fatalf("data = %q, want %q", data, "hello")
			}
			if calls == 1 {
				return nil, errors.New("temporary")
			}
			return &nats.Msg{}, nil
		},
	}

	if err := publishSync(context.Background(), requester, "piper.jobs", []byte("hello"), time.Minute); err != nil {
		t.Fatalf("publishSync() unexpected error: %v", err)
	}
	if calls != 2 {
		t.Fatalf("RequestWithContext called %d times, want 2", calls)
	}
}

func TestPublishSyncStopsRetryWhenCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	requester := fakeSyncRequester{
		request: func(ctx context.Context, subj string, data []byte) (*nats.Msg, error) {
			return nil, errors.New("temporary")
		},
	}

	err := publishSync(ctx, requester, "piper.jobs", []byte("hello"), time.Minute)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("publishSync() error = %v, want context.Canceled", err)
	}
}

func TestPublishSyncReportsTimeoutWhenDeadlineExceeded(t *testing.T) {
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()

	requester := fakeSyncRequester{
		request: func(ctx context.Context, subj string, data []byte) (*nats.Msg, error) {
			return nil, errors.New("temporary")
		},
	}

	err := publishSync(ctx, requester, "piper.jobs", []byte("hello"), 3*time.Second)
	if err == nil {
		t.Fatal("publishSync() expected timeout error, got nil")
	}
	if errors.Is(err, context.Canceled) {
		t.Fatalf("publishSync() error = %v, did not expect context.Canceled", err)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("publishSync() error = %v, want wrapped deadline exceeded", err)
	}
	if got, want := err.Error(), "timeout after 3s: context deadline exceeded"; got != want {
		t.Fatalf("publishSync() error = %q, want %q", got, want)
	}
}

func TestRequestContextDone(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"canceled", context.Canceled, true},
		{"deadline exceeded", context.DeadlineExceeded, true},
		{"wrapped canceled", fmt.Errorf("request failed: %w", context.Canceled), true},
		{"wrapped deadline exceeded", fmt.Errorf("request failed: %w", context.DeadlineExceeded), true},
		{"other error", fmt.Errorf("request failed"), false},
		{"nil", nil, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := requestContextDone(tt.err); got != tt.want {
				t.Fatalf("requestContextDone(%v) = %t, want %t", tt.err, got, tt.want)
			}
		})
	}
}

func TestPublishSyncPreservesContextErrors(t *testing.T) {
	for _, canceled := range []bool{false, true} {
		name := "deadline"
		if canceled {
			name = "canceled"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
			if canceled {
				cancel()
				ctx, cancel = context.WithCancel(context.Background())
				cancel()
			}
			defer cancel()

			requester := fakeSyncRequester{request: func(attempt context.Context, _ string, _ []byte) (*nats.Msg, error) {
				return nil, attempt.Err()
			}}
			err := publishSync(ctx, requester, "piper.test", nil, time.Second)
			if !errors.Is(err, ctx.Err()) {
				t.Fatalf("publishSync() error = %v, want wrapped %v", err, ctx.Err())
			}
		})
	}
}

func TestPublishSyncReleasesAttemptContexts(t *testing.T) {
	parent, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	type contextKey struct{}
	parent = context.WithValue(parent, contextKey{}, "request metadata")
	var attempts []context.Context
	requester := fakeSyncRequester{
		request: func(ctx context.Context, subject string, data []byte) (*nats.Msg, error) {
			if len(attempts) > 0 && attempts[len(attempts)-1].Err() != context.Canceled {
				t.Fatal("previous attempt was not canceled before retry")
			}
			if ctx.Err() != nil {
				t.Fatalf("new attempt already done: %v", ctx.Err())
			}
			if ctx.Value(contextKey{}) != "request metadata" {
				t.Fatal("attempt lost parent context values")
			}
			deadline, ok := ctx.Deadline()
			if !ok || time.Until(deadline) > 2*time.Second {
				t.Fatal("attempt is not bounded by the request timeout")
			}
			attempts = append(attempts, ctx)
			if len(attempts) == 1 {
				return nil, fmt.Errorf("request expired: %w", context.DeadlineExceeded)
			}
			return &nats.Msg{}, nil
		},
	}
	if err := publishSync(parent, requester, "piper.jobs", []byte("hello"), time.Minute); err != nil {
		t.Fatalf("publishSync() = %v", err)
	}
	if len(attempts) != 2 {
		t.Fatalf("attempt count = %d, want 2", len(attempts))
	}
	for index, attempt := range attempts {
		if attempt.Err() != context.Canceled {
			t.Errorf("attempt %d remains active after return", index)
		}
	}
	if parent.Err() != nil {
		t.Fatalf("publishSync canceled caller context: %v", parent.Err())
	}
}

func TestPublishSyncCancellationDuringRequestStopsRetries(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	calls := 0
	requester := fakeSyncRequester{
		request: func(attempt context.Context, subject string, data []byte) (*nats.Msg, error) {
			calls++
			cancel()
			<-attempt.Done()
			return nil, fmt.Errorf("request interrupted: %w", attempt.Err())
		},
	}
	if err := publishSync(ctx, requester, "piper.jobs", nil, time.Minute); !errors.Is(err, context.Canceled) {
		t.Fatalf("publishSync() = %v, want cancellation", err)
	}
	if calls != 1 {
		t.Fatalf("request count = %d, want 1", calls)
	}
}
