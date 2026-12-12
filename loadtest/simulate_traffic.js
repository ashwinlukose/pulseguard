import http from "k6/http";
import { check, sleep } from "k6";

const GATEWAY_URL =
  __ENV.GATEWAY_URL || "http://localhost:8080/api/v1/telemetry";

export const options = {
  scenarios: {
    baseline_traffic: {
      executor: "constant-vus",
      vus: 2,
      duration: "25s",
      exec: "sendHealthyTelemetry",
    },
    db_pool_exhaustion_spike: {
      executor: "constant-vus",
      vus: 3,
      startTime: "25s",
      duration: "20s",
      exec: "sendDbPoolSpike",
    },
  },
};

function randomBetween(min, max) {
  return Math.random() * (max - min) + min;
}

export function sendHealthyTelemetry() {
  const payload = JSON.stringify({
    service_name: "order-service",
    environment: "prod",
    latency_ms: Number(randomBetween(85, 145).toFixed(2)),
    error_rate: Number(randomBetween(0.001, 0.015).toFixed(4)),
    cpu_percent: Number(randomBetween(32, 52).toFixed(2)),
    memory_mb: Number(randomBetween(480, 530).toFixed(1)),
    active_db_conn: Math.floor(randomBetween(12, 22)),
    log_level: "INFO",
    message: "Order checkout completed successfully",
  });

  const res = http.post(GATEWAY_URL, payload, {
    headers: {
      "Content-Type": "application/json",
      "X-Service-Name": "order-service",
    },
  });

  check(res, {
    "baseline status is 202": (r) => r.status === 202,
  });

  sleep(0.5);
}

export function sendDbPoolSpike() {
  const payload = JSON.stringify({
    service_name: "order-service",
    environment: "prod",
    latency_ms: Number(randomBetween(2400, 3900).toFixed(2)),
    error_rate: Number(randomBetween(0.28, 0.45).toFixed(4)),
    cpu_percent: Number(randomBetween(78, 92).toFixed(2)),
    memory_mb: Number(randomBetween(690, 760).toFixed(1)),
    active_db_conn: Math.floor(randomBetween(95, 100)),
    log_level: "ERROR",
    message:
      "pgxpool acquire timeout: remaining connection slots are reserved; HTTP 503",
  });

  const res = http.post(GATEWAY_URL, payload, {
    headers: {
      "Content-Type": "application/json",
      "X-Service-Name": "order-service",
    },
  });

  check(res, {
    "spike status is 202": (r) => r.status === 202,
  });

  sleep(0.5);
}
