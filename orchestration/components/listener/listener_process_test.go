package listener

import (
	"context"
	"errors"
	"testing"

	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/external/kafka"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/options"
)

type consumerStub struct {
	payload []byte
	topic   string
	fetched chan struct{}
	sent    bool
}

func (c *consumerStub) FetchMessage(ctx context.Context) ([]byte, func() error, error) {
	if !c.sent {
		c.sent = true
		close(c.fetched)
		return c.payload, func() error { return nil }, nil
	}
	<-ctx.Done()
	return nil, nil, ctx.Err()
}
func (*consumerStub) CommitMessage(context.Context, int, int64) error { return nil }
func (c *consumerStub) GetTopic() string                              { return c.topic }

func TestListenerStartStopAndEventMapping(t *testing.T) {
	consumer := &consumerStub{payload: []byte("event"), topic: "input", fetched: make(chan struct{})}
	process := &ListenerProcess{consumer: consumer}
	events := make(chan kafka.Event, 1)
	if err := process.Start(context.Background(), events); err != nil {
		t.Fatal(err)
	}
	event := <-events
	if string(event.EventBytes) != "event" || event.InputTopic != "input" || event.Commit == nil {
		t.Fatalf("event=%#v", event)
	}
	if err := process.Stop(); err != nil {
		t.Fatal(err)
	}
	if _, open := <-events; open {
		t.Fatal("event channel not closed")
	}
}

func TestListenerRunValidationAndFetchFailureCancellation(t *testing.T) {
	process := &ListenerProcess{}
	if _, err := process.Run(context.Background(), "bad"); err == nil {
		t.Fatal("invalid channel accepted")
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	process.consumer = errorConsumer{}
	if _, err := process.Run(ctx, make(chan kafka.Event)); err != nil {
		t.Fatalf("cancel err=%v", err)
	}
}

type errorConsumer struct{}

func (errorConsumer) FetchMessage(ctx context.Context) ([]byte, func() error, error) {
	return nil, nil, errors.New("transport")
}
func (errorConsumer) CommitMessage(context.Context, int, int64) error { return nil }
func (errorConsumer) GetTopic() string                                { return "input" }

func TestNewListenerProcess(t *testing.T) {
	proc, err := NewListenerProcess(context.Background(), options.ListenerConfig{
		Brokers: []string{"broker:9092"}, GroupID: "group", Topic: "input",
	})
	if err != nil {
		t.Fatal(err)
	}
	if proc.(*ListenerProcess).consumer == nil {
		t.Fatal("consumer missing")
	}
}
