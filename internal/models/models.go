package models

import (
	"encoding/json"
	"time"
)

type TelemetryEvent struct {
	EventID      string            `json:"event_id"`
	ServiceName  string            `json:"service_name" binding:"required"`
	Environment  string            `json:"environment"`
	Timestamp    time.Time         `json:"timestamp"`
	LatencyMs    float64           `json:"latency_ms" binding:"gte=0"`
	ErrorRate    float64           `json:"error_rate" binding:"gte=0,lte=1"`
	CPUPercent   float64           `json:"cpu_percent" binding:"gte=0,lte=100"`
	MemoryMB     float64           `json:"memory_mb" binding:"gte=0"`
	ActiveDBConn int               `json:"active_db_conn" binding:"gte=0"`
	LogLevel     string            `json:"log_level"`
	Message      string            `json:"message"`
	Tags         map[string]string `json:"tags,omitempty"`
}

type Incident struct {
	ID                  string          `json:"id"`
	ServiceName         string          `json:"service_name"`
	AnomalyType         string          `json:"anomaly_type"`
	Severity            string          `json:"severity"`
	Status              string          `json:"status"`
	MetricSnapshot      json.RawMessage `json:"metric_snapshot"`
	ZScore              *float64        `json:"z_score,omitempty"`
	RootCauseHypothesis *string         `json:"root_cause_hypothesis,omitempty"`
	ProposedAction      *string         `json:"proposed_action,omitempty"`
	ActionParameters    json.RawMessage `json:"action_parameters,omitempty"`
	MatchedRunbookID    *string         `json:"matched_runbook_id,omitempty"`
	ConfidenceScore     *float64        `json:"confidence_score,omitempty"`
	CreatedAt           time.Time       `json:"created_at"`
	UpdatedAt           time.Time       `json:"updated_at"`
}

type DecisionRequest struct {
	Operator string `json:"operator" binding:"required"`
	Notes    string `json:"notes"`
}