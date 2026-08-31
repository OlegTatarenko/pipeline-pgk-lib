package metrics

import (
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

var (
	KafkaConsumerLagMessages *prometheus.GaugeVec
	KafkaConsumerLagSeconds  *prometheus.GaugeVec
)

// ObserveConsumerLag обновляет метрики отставания consumer'а по только что вычитанному сообщению.
func ObserveConsumerLag(groupID, topic string, partition int, highWaterMark, offset int64, producedAt time.Time) {
	if KafkaConsumerLagMessages == nil {
		return
	}
	partitionLabel := strconv.Itoa(partition)

	// highWaterMark — offset следующего ещё не записанного сообщения,
	// значит после обработки текущего в партиции остаётся highWaterMark-offset-1 сообщений.
	lag := max(highWaterMark-offset-1, 0)
	KafkaConsumerLagMessages.WithLabelValues(groupID, topic, partitionLabel).Set(float64(lag))

	if producedAt.IsZero() || KafkaConsumerLagSeconds == nil {
		return
	}
	lagSeconds := max(time.Since(producedAt).Seconds(), 0)
	KafkaConsumerLagSeconds.WithLabelValues(groupID, topic, partitionLabel).Set(lagSeconds)
}
