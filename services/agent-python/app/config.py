import os
from pydantic import BaseModel


class Settings(BaseModel):
    kafka_brokers: str = os.getenv("KAFKA_BROKERS", "localhost:19092")
    raw_topic: str = os.getenv("KAFKA_RAW_TOPIC", "telemetry.raw")
    anomalies_topic: str = os.getenv("KAFKA_ANOMALIES_TOPIC", "telemetry.anomalies")
    dlq_topic: str = os.getenv("KAFKA_DLQ_TOPIC", "telemetry.dlq")
    consumer_group: str = os.getenv("KAFKA_CONSUMER_GROUP", "pulseguard-agent-workers")
    database_url: str = os.getenv(
        "DATABASE_URL",
        "postgresql://pulseguard:pulseguard_dev_password@localhost:5433/pulseguard",
    )
    ollama_url: str = os.getenv("OLLAMA_URL", "http://localhost:11434")
    ollama_model: str = os.getenv("OLLAMA_MODEL", "qwen2.5:7b")
    embedding_model: str = os.getenv("EMBEDDING_MODEL", "BAAI/bge-small-en-v1.5")
    metrics_port: int = int(os.getenv("METRICS_PORT", "8000"))
    window_size: int = int(os.getenv("WINDOW_SIZE", "30"))
    z_threshold: float = float(os.getenv("Z_THRESHOLD", "3.0"))


settings = Settings()