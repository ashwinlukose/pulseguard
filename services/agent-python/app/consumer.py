import json
import logging
import signal
import time
from confluent_kafka import Consumer, Producer, KafkaError
from prometheus_client import Counter, Histogram, start_http_server
from sentence_transformers import SentenceTransformer
from app.executor import RemediationExecutor

from app.agent import OpsSynthesisAgent
from app.config import settings
from app.db import IncidentRepository
from app.detector import RollingAnomalyDetector

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("pulseguard-worker")

EVENTS_PROCESSED = Counter(
    "pulseguard_worker_events_processed_total",
    "Total raw telemetry events evaluated by Python worker",
    ["service_name", "outcome"],
)
ANOMALIES_DETECTED = Counter(
    "pulseguard_anomalies_detected_total",
    "Total anomalies detected and triaged",
    ["service_name", "anomaly_type"],
)
AGENT_TRIAGE_DURATION = Histogram(
    "pulseguard_agent_triage_duration_seconds",
    "Latency of pgvector lookup + Ollama root-cause diagnosis",
)

running = True


def _handle_sigterm(signum, frame):
    global running
    log.info("Shutdown signal received, draining consumer...")
    running = False


def main():
    signal.signal(signal.SIGINT, _handle_sigterm)
    signal.signal(signal.SIGTERM, _handle_sigterm)
    executor = RemediationExecutor(repo, poll_interval=2.0)
    executor.start()

    start_http_server(settings.metrics_port)
    log.info("Prometheus metrics exposed on :%d/metrics", settings.metrics_port)

    log.info("Loading local embedding model: %s", settings.embedding_model)
    embedder = SentenceTransformer(settings.embedding_model)

    repo = IncidentRepository(settings.database_url, embedder)
    repo.ensure_runbook_embeddings()
    log.info("Verified pgvector runbook embeddings in PostgreSQL")

    detector = RollingAnomalyDetector(
        window_size=settings.window_size,
        z_threshold=settings.z_threshold,
    )
    agent = OpsSynthesisAgent(settings.ollama_url, settings.ollama_model)

    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_brokers,
            "group.id": settings.consumer_group,
            "auto.offset.reset": "latest",
            "enable.auto.commit": False,
        }
    )
    producer = Producer({"bootstrap.servers": settings.kafka_brokers})
    consumer.subscribe([settings.raw_topic])

    log.info("Subscribed to %s; waiting for telemetry...", settings.raw_topic)

    try:
        while running:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    log.error("Kafka consumer error: %s", msg.error())
                continue

            try:
                event = json.loads(msg.value().decode("utf-8"))
            except Exception as exc:
                log.warning("Malformed JSON sent to DLQ: %s", exc)
                producer.produce(settings.dlq_topic, value=msg.value())
                producer.flush()
                consumer.commit(message=msg)
                EVENTS_PROCESSED.labels(service_name="unknown", outcome="dlq").inc()
                continue

            service = event.get("service_name", "unknown")
            anomaly = detector.evaluate(event)

            if not anomaly:
                EVENTS_PROCESSED.labels(service_name=service, outcome="normal").inc()
                consumer.commit(message=msg)
                continue

            log.warning("ANOMALY DETECTED: %s", anomaly.summary)
            ANOMALIES_DETECTED.labels(
                service_name=service, anomaly_type=anomaly.anomaly_type
            ).inc()

            start_t = time.time()
            runbook = repo.find_matching_runbook(anomaly.summary)
            diagnosis = agent.diagnose(event, anomaly.summary, runbook)
            AGENT_TRIAGE_DURATION.observe(time.time() - start_t)

            requires_approval = (
                runbook["requires_human_approval"] if runbook else True
            )
            incident_id = repo.create_incident_proposal(
                service_name=service,
                anomaly_type=anomaly.anomaly_type,
                severity=anomaly.severity,
                metric_snapshot=event,
                z_score=anomaly.z_score,
                hypothesis=diagnosis["root_cause_hypothesis"],
                proposed_action=diagnosis["proposed_action"],
                action_parameters=diagnosis["action_parameters"],
                matched_runbook_id=runbook["id"] if runbook else None,
                confidence_score=diagnosis["confidence_score"],
                requires_approval=requires_approval,
            )

            anomaly_event = {
                "incident_id": incident_id,
                "service_name": service,
                "anomaly_type": anomaly.anomaly_type,
                "z_score": anomaly.z_score,
                "proposed_action": diagnosis["proposed_action"],
                "requires_human_approval": requires_approval,
            }
            producer.produce(
                settings.anomalies_topic,
                key=service.encode("utf-8"),
                value=json.dumps(anomaly_event).encode("utf-8"),
            )
            producer.flush()
            consumer.commit(message=msg)
            EVENTS_PROCESSED.labels(service_name=service, outcome="anomaly").inc()

            log.info(
                "Created incident %s (status=%s, action=%s)",
                incident_id,
                "PENDING_APPROVAL" if requires_approval else "APPROVED",
                diagnosis["proposed_action"],
            )
    finally:
        consumer.close()
        executor.stop()
        consumer.close()
        log.info("PulseGuard Python worker stopped cleanly.")

if __name__ == "__main__":
    main()
