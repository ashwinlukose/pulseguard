package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	TelemetryIngestedTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "pulseguard_telemetry_ingested_total",
			Help: "Total number of telemetry events accepted by the Go gateway",
		},
		[]string{"service_name", "status"},
	)

	KafkaPublishDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "pulseguard_kafka_publish_duration_seconds",
			Help:    "Latency of publishing telemetry batches to Redpanda/Kafka",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"topic"},
	)

	RateLimitDroppedTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "pulseguard_ratelimit_dropped_total",
			Help: "Total telemetry requests rejected due to token-bucket rate limiting",
		},
		[]string{"service_name"},
	)

	IncidentDecisionsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "pulseguard_incident_decisions_total",
			Help: "Total human-in-the-loop incident approval or rejection decisions",
		},
		[]string{"decision"},
	)
)