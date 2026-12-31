package main

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

// Embed the interface so any unexpected API call fails instead of silently succeeding.
type setupJetStream struct {
	nats.JetStreamContext
	lookupErr error
	addErr    error
	stream    *nats.StreamConfig
	consumer  *nats.ConsumerConfig
	lookups   int
	additions int
}

func (js *setupJetStream) StreamInfo(name string, opts ...nats.JSOpt) (*nats.StreamInfo, error) {
	if name != "PIPER" {
		panic("unexpected stream lookup: " + name)
	}
	js.lookups++
	return nil, js.lookupErr
}

func (js *setupJetStream) AddStream(config *nats.StreamConfig, opts ...nats.JSOpt) (*nats.StreamInfo, error) {
	js.additions++
	js.stream = config
	return nil, js.addErr
}

func (js *setupJetStream) ConsumerInfo(stream, name string, opts ...nats.JSOpt) (*nats.ConsumerInfo, error) {
	if stream != "PIPER" || name != "jobs" {
		panic("unexpected consumer lookup")
	}
	js.lookups++
	return nil, js.lookupErr
}

func (js *setupJetStream) AddConsumer(stream string, config *nats.ConsumerConfig, opts ...nats.JSOpt) (*nats.ConsumerInfo, error) {
	if stream != "PIPER" {
		panic("unexpected consumer stream: " + stream)
	}
	js.additions++
	js.consumer = config
	return nil, js.addErr
}

func TestJetStreamSetup(t *testing.T) {
	unavailable := errors.New("server unavailable")
	for _, resource := range []struct {
		name    string
		missing error
		setup   func(*setupJetStream) error
	}{
		{"stream", nats.ErrStreamNotFound, func(js *setupJetStream) error { return createStream(js) }},
		{"consumer", nats.ErrConsumerNotFound, func(js *setupJetStream) error { return createConsumer("jobs", js) }},
	} {
		t.Run(resource.name, func(t *testing.T) {
			for _, scenario := range []struct {
				name       string
				lookupErr  error
				addErr     error
				wantErr    error
				wantPrefix string
				additions  int
			}{
				{name: "existing"},
				{name: "missing", lookupErr: resource.missing, additions: 1},
				{name: "wrapped missing", lookupErr: fmt.Errorf("lookup: %w", resource.missing), additions: 1},
				{name: "lookup failure", lookupErr: unavailable, wantErr: unavailable, wantPrefix: "could not check " + resource.name},
				{name: "creation failure", lookupErr: resource.missing, addErr: unavailable, wantErr: unavailable, wantPrefix: "could not create " + resource.name, additions: 1},
			} {
				t.Run(scenario.name, func(t *testing.T) {
					js := &setupJetStream{lookupErr: scenario.lookupErr, addErr: scenario.addErr}
					err := resource.setup(js)
					if !errors.Is(err, scenario.wantErr) {
						t.Fatalf("error = %v, want %v", err, scenario.wantErr)
					}
					if scenario.wantErr != nil && !strings.HasPrefix(err.Error(), scenario.wantPrefix) {
						t.Fatalf("error = %v, want prefix %q", err, scenario.wantPrefix)
					}
					if js.lookups != 1 || js.additions != scenario.additions {
						t.Fatalf("lookups/additions = %d/%d, want 1/%d", js.lookups, js.additions, scenario.additions)
					}
					if js.stream != nil {
						want := &nats.StreamConfig{Name: "PIPER", Subjects: []string{"piper.ASYNC.>"}, Retention: nats.WorkQueuePolicy, MaxAge: 7 * 24 * time.Hour, Storage: nats.FileStorage}
						if !reflect.DeepEqual(js.stream, want) {
							t.Errorf("stream config = %+v, want %+v", js.stream, want)
						}
					}
					if js.consumer != nil {
						want := &nats.ConsumerConfig{Durable: "jobs", DeliverPolicy: nats.DeliverAllPolicy, AckPolicy: nats.AckExplicitPolicy, AckWait: 30 * time.Second, FilterSubject: "piper.ASYNC.jobs"}
						if !reflect.DeepEqual(js.consumer, want) {
							t.Errorf("consumer config = %+v, want %+v", js.consumer, want)
						}
					}
				})
			}
		})
	}
}
