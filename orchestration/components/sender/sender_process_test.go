package sender

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/options"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/ports"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/dispatcher"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/producer"
)

type recordingProducer struct {
	messages [][]byte
	err      error
	settings []producer.ProducerSettings
}

func (p *recordingProducer) PushMessage(ctx context.Context, messages ...[]byte) error {
	settings, _ := producer.ProducerSettingsFromContext(ctx)
	p.settings = append(p.settings, settings)
	p.messages = append(p.messages, messages...)
	return p.err
}

func (*recordingProducer) GetSettings(context.Context) map[string]any { return nil }

func TestSenderRunSuccessAndSideEffects(t *testing.T) {
	prd := &recordingProducer{}
	s := &Sender{producer: prd, topic: "out"}
	got, err := s.Run(context.Background(), []map[string]any{{"id": 1}, {"id": 2}})
	if err != nil || got != true {
		t.Fatalf("got=%#v err=%v", got, err)
	}
	if len(prd.messages) != 2 || string(prd.messages[0]) != `{"id":1}` {
		t.Fatalf("messages=%q", prd.messages)
	}
	if prd.settings[0].TopicName != "out" {
		t.Fatalf("settings=%#v", prd.settings[0])
	}
}

func TestSenderRunValidationAndDependencyErrors(t *testing.T) {
	s := &Sender{producer: &recordingProducer{}}
	if _, err := s.Run(context.Background(), nil); err == nil {
		t.Fatal("nil input accepted")
	}
	if _, err := s.Run(context.Background(), map[string]any{"bad": make(chan int)}); err == nil || !strings.Contains(err.Error(), "marshal") {
		t.Fatalf("marshal err=%v", err)
	}
	s.producer = &recordingProducer{err: errors.New("transport down")}
	if _, err := s.Run(context.Background(), map[string]any{"id": 1}); err == nil || !strings.Contains(err.Error(), "transport down") {
		t.Fatalf("transport err=%v", err)
	}
}

func TestSplitByFields(t *testing.T) {
	got, err := splitByFields(map[string]any{
		"plu":      []any{"a", "b"},
		"quantity": []any{1, 2},
		"shop":     7,
	}, []string{"plu", "quantity"})
	if err != nil {
		t.Fatal(err)
	}
	want := []map[string]any{
		{"plu": "a", "quantity": 1, "shop": 7},
		{"plu": "b", "quantity": 2, "shop": 7},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v, want %#v", got, want)
	}
	for _, tc := range []struct {
		name   string
		input  map[string]any
		fields []string
	}{
		{name: "no fields", input: map[string]any{}},
		{name: "missing", input: map[string]any{}, fields: []string{"x"}},
		{name: "unequal", input: map[string]any{"x": []any{1}, "y": []any{1, 2}}, fields: []string{"x", "y"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := splitByFields(tc.input, tc.fields); err == nil {
				t.Fatal("expected error")
			}
		})
	}
}

func TestSenderRunConfiguredSplit(t *testing.T) {
	multiple := true
	prd := &recordingProducer{}
	s := &Sender{
		producer:  prd,
		Multiple:  &multiple,
		configMap: map[string]any{"split_by": []string{"ids"}},
	}
	got, err := s.Run(context.Background(), map[string]any{"ids": []any{1, 2}})
	if err != nil || got != true || len(prd.messages) != 2 {
		t.Fatalf("got=%#v messages=%q err=%v", got, prd.messages, err)
	}
}

type outboxRecorder struct {
	addedTopic string
	added      ports.Producer
}

func (*outboxRecorder) PushMessage(context.Context, ...[]byte) error { return nil }
func (*outboxRecorder) GetSettings(context.Context) map[string]any   { return nil }
func (o *outboxRecorder) AddProducer(_ context.Context, topic string, producer ports.Producer) {
	o.addedTopic, o.added = topic, producer
}

func TestNewSenderConfigAndOutboxRegistration(t *testing.T) {
	lock := "2m"
	multiple := true
	outbox := &outboxRecorder{}
	ctx := dispatcher.WithOutbox(context.Background(), outbox)
	proc, err := NewSender(ctx, options.SenderConfig{
		Name: "sender", Brokers: []string{"broker:9092"}, Topic: "out",
		Multiple: &multiple, SplitBy: []string{"products"}, Locked: true, LockTime: &lock,
	})
	if err != nil {
		t.Fatal(err)
	}
	s := proc.(*Sender)
	if s.name != "sender" || s.topic != "out" || !s.Locked ||
		s.LockTime == nil || *s.LockTime != 2*time.Minute ||
		outbox.addedTopic != "out" || outbox.added == nil {
		t.Fatalf("sender=%#v outbox=%#v", s, outbox)
	}
}

func TestNewSenderOutboxAndLockFailures(t *testing.T) {
	ctx := dispatcher.WithOutbox(context.Background(), &recordingProducer{})
	if _, err := NewSender(ctx, options.SenderConfig{Topic: "out"}); err == nil {
		t.Fatal("non-dispatching outbox accepted")
	}
	bad := "not-a-duration"
	proc, err := NewSender(context.Background(), options.SenderConfig{Topic: "out", Locked: true, LockTime: &bad})
	if err != nil {
		t.Fatal(err)
	}
	if proc.(*Sender).LockTime != nil {
		t.Fatalf("invalid lock time retained: %#v", proc)
	}
}
