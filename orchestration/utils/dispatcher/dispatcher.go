package dispatcher

import (
	"context"

	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/ports"
)

type outboxKey string

const (
	outboxKeyValue outboxKey = "outBoxDispatcher"
)

// WithOutbox ...
func WithOutbox(ctx context.Context, outbox ports.Producer) context.Context {
	return context.WithValue(ctx, outboxKeyValue, outbox)
}

// OutboxFromContext ...
func OutboxFromContext(ctx context.Context) (ports.Producer, bool) {
	outboxProducer, ok := ctx.Value(outboxKeyValue).(ports.Producer)
	return outboxProducer, ok
}
