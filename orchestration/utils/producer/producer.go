package producer

import (
	"context"
	"time"
)

type producerTopicKey string

type ProducerSettings struct {
	TopicName string
	Locked    bool
	LockTime  *time.Duration
}

const (
	producerTopicValue producerTopicKey = "producerTopicKey"
)

// WithProducerSettings ...
func WithProducerSettings(ctx context.Context, settings ProducerSettings) context.Context {
	return context.WithValue(ctx, producerTopicValue, settings)
}

// ProducerSettingsFromContext ...
func ProducerSettingsFromContext(ctx context.Context) (ProducerSettings, bool) {
	pS, ok := ctx.Value(producerTopicValue).(ProducerSettings)
	return pS, ok
}
