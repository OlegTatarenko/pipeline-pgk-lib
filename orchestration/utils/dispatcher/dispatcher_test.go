package dispatcher

import (
	"context"
	"testing"

	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/ports"
)

type producerStub struct{}

func (producerStub) PushMessage(context.Context, ...[]byte) error { return nil }
func (producerStub) GetSettings(context.Context) map[string]any   { return nil }

func TestContextRoundTrip(t *testing.T) {
	ctx := context.Background()
	if _, ok := OutboxFromContext(ctx); ok {
		t.Fatal("unexpected outbox")
	}
	var expected ports.Producer = producerStub{}
	ctx = WithOutbox(ctx, expected)
	if got, ok := OutboxFromContext(ctx); !ok || got != expected {
		t.Fatalf("got=%#v ok=%v", got, ok)
	}
}
