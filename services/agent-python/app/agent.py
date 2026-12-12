import json
from typing import Any, Dict, Optional
import httpx


ALLOWED_TOOLS = {
    "recycle_db_pool",
    "rolling_restart_service",
    "enable_circuit_breaker",
    "enable_cache_coalescing",
    "escalate_to_oncall",
}


class OpsSynthesisAgent:
    def __init__(self, ollama_url: str, model: str):
        self.ollama_url = ollama_url.rstrip("/")
        self.model = model

    def diagnose(
        self,
        event: Dict[str, Any],
        anomaly_summary: str,
        runbook: Optional[Dict[str, Any]],
    ) -> Dict[str, Any]:
        runbook_context = (
            f"Matched Runbook: {runbook['title']} (slug={runbook['slug']})\n"
            f"Symptoms: {runbook['symptoms']}\n"
            f"Steps: {runbook['remediation_steps']}\n"
            f"Allowlisted Tool: {runbook['allowed_tool']}"
            if runbook
            else "No matching runbook found. Use 'escalate_to_oncall'."
        )

        prompt = f"""You are an SRE incident triage agent. Analyze the telemetry anomaly and matched runbook, then return ONLY valid JSON.

Anomaly Summary:
{anomaly_summary}

Raw Telemetry Snapshot:
{json.dumps(event)}

{runbook_context}

Return JSON with exact keys:
- "root_cause_hypothesis": concise 1-2 sentence technical diagnosis
- "proposed_action": must be the runbook's Allowlisted Tool or "escalate_to_oncall"
- "action_parameters": object with "target_service" and safe operational parameters
- "confidence_score": float between 0.0 and 1.0
"""

        try:
            resp = httpx.post(
                f"{self.ollama_url}/api/generate",
                json={
                    "model": self.model,
                    "prompt": prompt,
                    "format": "json",
                    "stream": False,
                    "options": {"temperature": 0.1},
                },
                timeout=30.0,
            )
            resp.raise_for_status()
            parsed = json.loads(resp.json().get("response", "{}"))
        except Exception as exc:
            fallback_tool = runbook["allowed_tool"] if runbook else "escalate_to_oncall"
            return {
                "root_cause_hypothesis": f"Automated heuristic match due to LLM timeout/error ({exc}): {anomaly_summary}",
                "proposed_action": fallback_tool,
                "action_parameters": {"target_service": event.get("service_name", "unknown")},
                "confidence_score": 0.65,
            }

        action = parsed.get("proposed_action", "escalate_to_oncall")
        if action not in ALLOWED_TOOLS:
            action = runbook["allowed_tool"] if runbook else "escalate_to_oncall"

        return {
            "root_cause_hypothesis": str(parsed.get("root_cause_hypothesis", anomaly_summary)),
            "proposed_action": action,
            "action_parameters": parsed.get("action_parameters")
            or {"target_service": event.get("service_name", "unknown")},
            "confidence_score": float(parsed.get("confidence_score", 0.75)),
        }