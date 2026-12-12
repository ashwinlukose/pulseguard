import logging
import threading
import time
from typing import Any, Dict
from prometheus_client import Counter
from app.agent import ALLOWED_TOOLS
from app.db import IncidentRepository

log = logging.getLogger("pulseguard-executor")

REMEDIATIONS_EXECUTED = Counter(
    "pulseguard_remediations_executed_total",
    "Total approved remediations executed",
    ["action", "outcome"],
)


class RemediationExecutor:
    def __init__(self, repo: IncidentRepository, poll_interval: float = 2.0):
        self.repo = repo
        self.poll_interval = poll_interval
        self._stop_event = threading.Event()
        self._thread = threading.Thread(target=self._run_loop, daemon=True)

    def start(self) -> None:
        self._thread.start()
        log.info("Remediation executor polling every %.1fs for APPROVED incidents", self.poll_interval)

    def stop(self) -> None:
        self._stop_event.set()
        self._thread.join(timeout=5.0)

    def _execute_tool(self, action: str, service: str, params: Dict[str, Any]) -> str:
        if action not in ALLOWED_TOOLS:
            raise ValueError(f"Blocked non-allowlisted action: {action}")

        # Simulated safe infrastructure control hooks (replace with K8s/AWS/pgx admin calls in prod)
        time.sleep(0.4)
        if action == "recycle_db_pool":
            return f"Terminated idle-in-transaction connections >60s and recycled pgxpool on {service}."
        if action == "rolling_restart_service":
            return f"Triggered zero-downtime rolling restart across replicas for {service}."
        if action == "enable_circuit_breaker":
            return f"Activated exponential backoff and shed non-critical retry webhooks on {service}."
        if action == "enable_cache_coalescing":
            return f"Enabled singleflight cache coalescing on hot keys for {service}."
        return f"Paged primary on-call engineer with diagnostic bundle for {service} (params={params})."

    def _run_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                job = self.repo.claim_approved_incident()
                if not job:
                    self._stop_event.wait(self.poll_interval)
                    continue

                incident_id = job["id"]
                action = job["proposed_action"] or "escalate_to_oncall"
                service = job["service_name"]

                try:
                    notes = self._execute_tool(action, service, job["action_parameters"])
                    self.repo.mark_incident_executed(incident_id, True, notes)
                    REMEDIATIONS_EXECUTED.labels(action=action, outcome="executed").inc()
                    log.info("Executed remediation for incident %s: %s", incident_id, notes)
                except Exception as exc:
                    self.repo.mark_incident_executed(incident_id, False, f"Execution error: {exc}")
                    REMEDIATIONS_EXECUTED.labels(action=action, outcome="failed").inc()
                    log.error("Failed remediation for incident %s: %s", incident_id, exc)
            except Exception as loop_exc:
                log.error("Executor poll error: %s", loop_exc)
                self._stop_event.wait(self.poll_interval)