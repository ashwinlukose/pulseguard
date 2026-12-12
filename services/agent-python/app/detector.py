import time
from collections import defaultdict, deque
from dataclasses import dataclass
from typing import Any, Dict, Optional
import numpy as np


@dataclass
class AnomalyResult:
    is_anomaly: bool
    anomaly_type: str
    severity: str
    z_score: float
    summary: str


class RollingAnomalyDetector:
    def __init__(self, window_size: int = 30, z_threshold: float = 3.0, cooldown_sec: int = 20):
        self.window_size = window_size
        self.z_threshold = z_threshold
        self.cooldown_sec = cooldown_sec
        self.windows: Dict[str, Dict[str, deque]] = defaultdict(
            lambda: {
                "latency_ms": deque(maxlen=window_size),
                "error_rate": deque(maxlen=window_size),
                "memory_mb": deque(maxlen=window_size),
                "active_db_conn": deque(maxlen=window_size),
            }
        )
        self.last_triggered: Dict[str, float] = {}

    def evaluate(self, event: Dict[str, Any]) -> Optional[AnomalyResult]:
        service = event.get("service_name", "unknown")
        svc_windows = self.windows[service]

        metrics_to_check = {
            "latency_ms": float(event.get("latency_ms", 0.0)),
            "error_rate": float(event.get("error_rate", 0.0)),
            "memory_mb": float(event.get("memory_mb", 0.0)),
            "active_db_conn": float(event.get("active_db_conn", 0.0)),
        }

        # Warm up baseline window before scoring
        if len(svc_windows["latency_ms"]) < 10:
            for k, val in metrics_to_check.items():
                svc_windows[k].append(val)
            return None

        max_z = 0.0
        triggered_metric = ""
        triggered_val = 0.0
        baseline_mean = 0.0

        for metric_name, current_val in metrics_to_check.items():
            history = np.array(svc_windows[metric_name], dtype=float)
            mean = float(np.mean(history))
            std = float(np.std(history))
            # Floor std to avoid division by zero on flat baselines
            effective_std = max(std, 1e-3 if metric_name == "error_rate" else 1.0)
            z = (current_val - mean) / effective_std

            if z > max_z:
                max_z = z
                triggered_metric = metric_name
                triggered_val = current_val
                baseline_mean = mean

        # Append non-extreme points or cap influence so baseline adapts without masking sustained spikes
        if max_z < self.z_threshold:
            for k, val in metrics_to_check.items():
                svc_windows[k].append(val)
            return None

        now = time.time()
        if now - self.last_triggered.get(service, 0.0) < self.cooldown_sec:
            return None
        self.last_triggered[service] = now

        severity = "HIGH" if max_z < 5.0 else "CRITICAL"
        anomaly_type = f"{triggered_metric.upper()}_SPIKE"
        summary = (
            f"{service} experienced {anomaly_type}: current={triggered_val:.2f} "
            f"vs rolling_mean={baseline_mean:.2f} (z_score={max_z:.2f}). "
            f"Log message: {event.get('message', '')}"
        )
        return AnomalyResult(
            is_anomaly=True,
            anomaly_type=anomaly_type,
            severity=severity,
            z_score=round(max_z, 2),
            summary=summary,
        )