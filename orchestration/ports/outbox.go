package ports

import "context"

type OutboxProducer interface {
	AddProducer(ctx context.Context, topicName string, producer Producer)
}
