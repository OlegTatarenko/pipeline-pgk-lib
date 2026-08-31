package metrics

import "github.com/prometheus/client_golang/prometheus"

const (
	PostgresOperationInsert = "insert"
	PostgresOperationUpdate = "update"
)

var PostgresWriteErrorsTotal *prometheus.CounterVec

func IncPostgresWriteError(operation, repository string) {
	if PostgresWriteErrorsTotal == nil {
		return
	}
	PostgresWriteErrorsTotal.WithLabelValues(operation, repository).Inc()
}
