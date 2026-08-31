package metrics

import "github.com/prometheus/client_golang/prometheus"

var DLQMessagesTotal *prometheus.CounterVec

func IncDLQMessage(inputTopic, handler string) {
	if DLQMessagesTotal == nil {
		return
	}
	DLQMessagesTotal.WithLabelValues(inputTopic, handler).Inc()
}
