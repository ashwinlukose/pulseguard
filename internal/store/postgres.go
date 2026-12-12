package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/ashwinlukose/pulseguard/gateway-go/internal/models"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrIncidentNotFound     = errors.New("incident not found")
	ErrInvalidStateTransfer = errors.New("incident is not in PENDING_APPROVAL state")
)

type PostgresStore struct {
	pool *pgxpool.Pool
}

func NewPostgresStore(ctx context.Context, dsn string) (*PostgresStore, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("create pgx pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	return &PostgresStore{pool: pool}, nil
}

func (s *PostgresStore) ListIncidents(ctx context.Context, statusFilter string, limit int) ([]models.Incident, error) {
	if limit <= 0 || limit > 100 {
		limit = 25
	}

	var rows pgx.Rows
	var err error

	baseQuery := `
		SELECT id::text, service_name, anomaly_type, severity::text, status::text,
		       metric_snapshot, z_score, root_cause_hypothesis, proposed_action,
		       action_parameters, matched_runbook_id::text, confidence_score,
		       created_at, updated_at
		FROM incidents`

	if statusFilter != "" {
		rows, err = s.pool.Query(ctx, baseQuery+` WHERE status = $1::incident_status ORDER BY created_at DESC LIMIT $2`, statusFilter, limit)
	} else {
		rows, err = s.pool.Query(ctx, baseQuery+` ORDER BY created_at DESC LIMIT $1`, limit)
	}
	if err != nil {
		return nil, fmt.Errorf("query incidents: %w", err)
	}
	defer rows.Close()

	incidents := make([]models.Incident, 0)
	for rows.Next() {
		var inc models.Incident
		err := rows.Scan(
			&inc.ID, &inc.ServiceName, &inc.AnomalyType, &inc.Severity, &inc.Status,
			&inc.MetricSnapshot, &inc.ZScore, &inc.RootCauseHypothesis, &inc.ProposedAction,
			&inc.ActionParameters, &inc.MatchedRunbookID, &inc.ConfidenceScore,
			&inc.CreatedAt, &inc.UpdatedAt,
		)
		if err != nil {
			return nil, fmt.Errorf("scan incident: %w", err)
		}
		incidents = append(incidents, inc)
	}
	return incidents, rows.Err()
}

func (s *PostgresStore) DecideIncident(ctx context.Context, incidentID string, approve bool, operator string, notes string) (*models.Incident, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback(ctx)

	var currentStatus string
	err = tx.QueryRow(ctx, `SELECT status::text FROM incidents WHERE id = $1::uuid FOR UPDATE`, incidentID).Scan(&currentStatus)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrIncidentNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("lock incident row: %w", err)
	}

	if currentStatus != "PENDING_APPROVAL" {
		return nil, fmt.Errorf("%w: current status is %s", ErrInvalidStateTransfer, currentStatus)
	}

	newStatus := "REJECTED"
	if approve {
		newStatus = "APPROVED"
	}

	var updated models.Incident
	err = tx.QueryRow(ctx, `
		UPDATE incidents
		SET status = $1::incident_status, updated_at = NOW()
		WHERE id = $2::uuid
		RETURNING id::text, service_name, anomaly_type, severity::text, status::text,
		          metric_snapshot, z_score, root_cause_hypothesis, proposed_action,
		          action_parameters, matched_runbook_id::text, confidence_score,
		          created_at, updated_at
	`, newStatus, incidentID).Scan(
		&updated.ID, &updated.ServiceName, &updated.AnomalyType, &updated.Severity, &updated.Status,
		&updated.MetricSnapshot, &updated.ZScore, &updated.RootCauseHypothesis, &updated.ProposedAction,
		&updated.ActionParameters, &updated.MatchedRunbookID, &updated.ConfidenceScore,
		&updated.CreatedAt, &updated.UpdatedAt,
	)
	if err != nil {
		return nil, fmt.Errorf("update incident status: %w", err)
	}

	actor := "operator:" + operator
	_, err = tx.Exec(ctx, `
		INSERT INTO incident_audit_logs (incident_id, previous_status, new_status, actor, notes)
		VALUES ($1::uuid, $2::incident_status, $3::incident_status, $4, $5)
	`, incidentID, currentStatus, newStatus, actor, notes)
	if err != nil {
		return nil, fmt.Errorf("insert audit log: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit tx: %w", err)
	}
	return &updated, nil
}

func (s *PostgresStore) Close() {
	s.pool.Close()
}