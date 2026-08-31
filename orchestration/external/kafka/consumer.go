package kafka

import (
	"context"
	"fmt"

	kafkaclient "github.com/segmentio/kafka-go"

	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/ports"
	"github.com/OlegTatarenko/pipeline-pgk-lib/orchestration/utils/metrics"
)

type consumer struct {
	kafka *kafkaclient.Reader
}

// FetchMessage ...
func (c *consumer) FetchMessage(ctx context.Context) (data []byte, commit func() (err error), err error) {
	msg, err := c.kafka.FetchMessage(ctx)
	if err != nil {
		err = fmt.Errorf("error read kafka message: %w", err)
		return
	}
	metrics.ObserveConsumerLag(c.kafka.Config().GroupID, c.GetTopic(),
		msg.Partition, msg.HighWaterMark, msg.Offset, msg.Time)

	data = msg.Value
	partition := msg.Partition
	offset := msg.Offset

	commit = func() (err error) {
		err = c.CommitMessage(ctx, partition, offset)
		return
	}
	return
}

// CommitMessage ...
func (c *consumer) CommitMessage(ctx context.Context, partition int, offset int64) (err error) {
	err = c.kafka.CommitMessages(ctx, kafkaclient.Message{
		Topic:     c.kafka.Config().Topic,
		Partition: partition,
		Offset:    offset,
	})
	return
}

// GetTopic возвращает имя Kafka-топика consumer'а.
func (c *consumer) GetTopic() string {
	return c.kafka.Config().Topic
}

// NewConsumer ...
func NewConsumer(client *kafkaclient.Reader) ports.Consumer {
	return &consumer{
		kafka: client,
	}
}
