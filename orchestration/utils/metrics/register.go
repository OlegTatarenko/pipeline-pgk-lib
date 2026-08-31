package metrics

import (
	"sync"

	"github.com/prometheus/client_golang/prometheus"
)

var registerOnce sync.Once

// MustRegister создаёт и регистрирует метрики каркаса с заданным Prometheus namespace.
// Вызывать один раз при старте сервиса (из cmd), до запуска flow.
func MustRegister(namespace string) {
	if namespace == "" {
		panic("metrics: namespace must not be empty")
	}
	registerOnce.Do(func() {
		KafkaConsumerLagMessages = prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Namespace: namespace,
				Subsystem: "kafka",
				Name:      "consumer_lag_messages",
				Help:      "Consumer lag in messages: high watermark minus the offset of the last fetched message.",
			},
			[]string{"group_id", "topic", "partition"},
		)
		KafkaConsumerLagSeconds = prometheus.NewGaugeVec(
			prometheus.GaugeOpts{
				Namespace: namespace,
				Subsystem: "kafka",
				Name:      "consumer_lag_seconds",
				Help:      "Consumer lag in seconds: age of the last fetched message at the moment it was fetched.",
			},
			[]string{"group_id", "topic", "partition"},
		)
		PostgresWriteErrorsTotal = prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: namespace,
				Subsystem: "postgres",
				Name:      "write_errors_total",
				Help:      "Total PostgreSQL INSERT/UPDATE errors.",
			},
			[]string{"operation", "repository"},
		)
		DLQMessagesTotal = prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: namespace,
				Subsystem: "dlq",
				Name:      "messages_total",
				Help:      "Total messages written to DLQ.",
			},
			[]string{"input_topic", "handler"},
		)
		prometheus.MustRegister(
			KafkaConsumerLagMessages,
			KafkaConsumerLagSeconds,
			PostgresWriteErrorsTotal,
			DLQMessagesTotal,
		)
	})
}
