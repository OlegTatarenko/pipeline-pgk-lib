package utils_test

import (
	"context"
	"testing"

	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/ports"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/dispatcher"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/producer"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/uow"
)

type fakeProducer struct{}

func (fakeProducer) PushMessage(context.Context, ...[]byte) error { return nil }
func (fakeProducer) GetSettings(context.Context) map[string]any   { return nil }

type fakeUOW struct {
	ports.UnitOfWork
}

func TestContextValues(t *testing.T) {
	ctx := context.Background()
	if _, ok := dispatcher.OutboxFromContext(ctx); ok {
		t.Fatal("unexpected outbox")
	}
	ctx = dispatcher.WithOutbox(ctx, fakeProducer{})
	if _, ok := dispatcher.OutboxFromContext(ctx); !ok {
		t.Fatal("outbox missing")
	}

	settings := producer.ProducerSettings{TopicName: "topic", Locked: true}
	if _, ok := producer.ProducerSettingsFromContext(ctx); ok {
		t.Fatal("unexpected settings")
	}
	ctx = producer.WithProducerSettings(ctx, settings)
	if got, ok := producer.ProducerSettingsFromContext(ctx); !ok || got.TopicName != "topic" {
		t.Fatalf("settings=%#v ok=%v", got, ok)
	}

	tx := &fakeUOW{}
	if _, ok := uow.UOWFromContext(ctx); ok {
		t.Fatal("unexpected uow")
	}
	ctx = uow.WithUOW(ctx, tx)
	if got, ok := uow.UOWFromContext(ctx); !ok || got != tx {
		t.Fatalf("uow=%#v ok=%v", got, ok)
	}
}
