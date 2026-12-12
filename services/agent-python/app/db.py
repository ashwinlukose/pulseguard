import json
from typing import Any, Dict, Optional
import psycopg
from pgvector.psycopg import register_vector
from sentence_transformers import SentenceTransformer


class IncidentRepository:
    def __init__(self, dsn: str, embedder: SentenceTransformer):
        self.dsn = dsn
        self.embedder = embedder

    def _connect(self):
        conn = psycopg.connect(self.dsn)
        register_vector(conn)
        return conn

    def ensure_runbook_embeddings(self) -> None:
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute("SELECT id, title, symptoms FROM runbooks WHERE embedding IS NULL;")
            rows = cur.fetchall()
            for rb_id, title, symptoms in rows:
                vec = self.embedder.encode(f"{title}. {symptoms}", normalize_embeddings=True)
                cur.execute(
                    "UPDATE runbooks SET embedding = %s WHERE id = %s;",
                    (vec, rb_id),
                )
            conn.commit()

    def find_matching_runbook(self, anomaly_summary: str) -> Optional[Dict[str, Any]]:
        query_vec = self.embedder.encode(anomaly_summary, normalize_embeddings=True)
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT id::text, slug, title, symptoms, remediation_steps,
                       allowed_tool, requires_human_approval,
                       1 - (embedding <=> %s) AS similarity
                FROM runbooks
                WHERE embedding IS NOT NULL
                ORDER BY embedding <=> %s
                LIMIT 1;
                """,
                (query_vec, query_vec),
            )
            row = cur.fetchone()
            if not row:
                return None
            return {
                "id": row[0],
                "slug": row[1],
                "title": row[2],
                "symptoms": row[3],
                "remediation_steps": row[4],
                "allowed_tool": row[5],
                "requires_human_approval": row[6],
                "similarity": round(float(row[7]), 3),
            }

    def create_incident_proposal(
        self,
        service_name: str,
        anomaly_type: str,
        severity: str,
        metric_snapshot: Dict[str, Any],
        z_score: float,
        hypothesis: str,
        proposed_action: str,
        action_parameters: Dict[str, Any],
        matched_runbook_id: Optional[str],
        confidence_score: float,
        requires_approval: bool,
    ) -> str:
        initial_status = "PENDING_APPROVAL" if requires_approval else "APPROVED"
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO incidents (
                    service_name, anomaly_type, severity, status,
                    metric_snapshot, z_score, root_cause_hypothesis,
                    proposed_action, action_parameters, matched_runbook_id,
                    confidence_score
                )
                VALUES (%s, %s, %s::severity_level, %s::incident_status,
                        %s::jsonb, %s, %s, %s, %s::jsonb, %s::uuid, %s)
                RETURNING id::text;
                """,
                (
                    service_name,
                    anomaly_type,
                    severity,
                    initial_status,
                    json.dumps(metric_snapshot),
                    z_score,
                    hypothesis,
                    proposed_action,
                    json.dumps(action_parameters),
                    matched_runbook_id,
                    confidence_score,
                ),
            )
            incident_id = cur.fetchone()[0]

            cur.execute(
                """
                INSERT INTO incident_audit_logs (incident_id, previous_status, new_status, actor, notes)
                VALUES (%s::uuid, 'DETECTED'::incident_status, %s::incident_status, 'ollama-ops-agent', %s);
                """,
                (
                    incident_id,
                    initial_status,
                    f"Proposed tool '{proposed_action}' (confidence={confidence_score:.2f})",
                ),
            )
            conn.commit()
            return incident_id

    def claim_approved_incident(self) -> Optional[Dict[str, Any]]:
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT id::text, service_name, proposed_action, action_parameters
                FROM incidents
                WHERE status = 'APPROVED'::incident_status
                ORDER BY updated_at ASC
                LIMIT 1
                FOR UPDATE SKIP LOCKED;
                """
            )
            row = cur.fetchone()
            if not row:
                return None
            return {
                "id": row[0],
                "service_name": row[1],
                "proposed_action": row[2],
                "action_parameters": row[3] or {},
            }

    def mark_incident_executed(self, incident_id: str, success: bool, execution_notes: str) -> None:
        new_status = "EXECUTED" if success else "FAILED"
        with self._connect() as conn, conn.cursor() as cur:
            cur.execute(
                """
                UPDATE incidents
                SET status = %s::incident_status, updated_at = NOW()
                WHERE id = %s::uuid AND status = 'APPROVED'::incident_status;
                """,
                (new_status, incident_id),
            )
            cur.execute(
                """
                INSERT INTO incident_audit_logs (incident_id, previous_status, new_status, actor, notes)
                VALUES (%s::uuid, 'APPROVED'::incident_status, %s::incident_status, 'remediation-executor', %s);
                """,
                (incident_id, new_status, execution_notes),
            )
            conn.commit()