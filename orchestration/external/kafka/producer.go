package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/ports"
)

type producer struct {
	kafka *kafka.Writer
}

// PushMessage ...
func (p *producer) PushMessage(ctx context.Context, msgData ...[]byte) (err error) {
	if len(msgData) == 0 {
		return
	}
	now := time.Now()
	messages := make([]kafka.Message, len(msgData))
	for i := range msgData {
		messages[i].Time = now
		messages[i].Value = msgData[i]
	}
	err = p.kafka.WriteMessages(ctx, messages...)
	if err != nil {
		err = fmt.Errorf("error write kafka message: %w", err)
	}
	return
}

func (p *producer) GetSettings(ctx context.Context) (settings map[string]any) {
	return map[string]any{
		"HOST":  p.kafka.Addr,
		"TOPIC": p.kafka.Topic,
	}
}

// NewProducer ...
func NewProducer(client *kafka.Writer) ports.Producer {
	return &producer{
		kafka: client,
	}
}
