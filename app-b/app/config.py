"""Konfigurasi runtime Aplikasi B (Inventaris Lab)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from urllib.parse import quote

WIB = timezone(timedelta(hours=7))


def now_iso() -> str:
    """Mengembalikan timestamp ISO-8601 saat ini dengan zona waktu +07:00."""
    return datetime.now(WIB).isoformat(timespec="seconds")


def _resolve_db_path() -> str:
    explicit = os.getenv("APP_B_DB_PATH", "").strip()
    if explicit:
        return explicit
    db_url = os.getenv("APP_B_DATABASE_URL", "").strip()
    if db_url.startswith("sqlite:///"):
        return db_url[len("sqlite:///") :]
    return "/data/app_b.db" if os.path.isdir("/data") else "./app_b.db"


def _resolve_rabbitmq_url() -> str:
    explicit = os.getenv("RABBITMQ_URL", "").strip()
    if explicit:
        return explicit
    user = quote(os.getenv("RABBITMQ_USER", "guest"), safe="")
    password = quote(os.getenv("RABBITMQ_PASSWORD", "guest"), safe="")
    host = os.getenv("RABBITMQ_HOST", "rabbitmq")
    port = os.getenv("RABBITMQ_PORT", "5672")
    vhost = os.getenv("RABBITMQ_VHOST", "/")
    encoded_vhost = "" if vhost == "/" else quote(vhost, safe="")
    return f"amqp://{user}:{password}@{host}:{port}/{encoded_vhost}"


@dataclass(frozen=True)
class Settings:
    """Pengaturan Aplikasi B dari environment variables."""

    service_name: str = "app-b-inventaris-lab"
    schema_version: str = "1.0.0"
    rest_port: int = int(os.getenv("APP_B_PORT", "8002"))
    grpc_port: int = int(os.getenv("APP_B_GRPC_PORT", "50051"))
    db_path: str = _resolve_db_path()

    # RabbitMQ
    rabbitmq_url: str = _resolve_rabbitmq_url()
    rabbitmq_exchange: str = os.getenv("RABBITMQ_EXCHANGE", "loan.commands.exchange")
    rabbitmq_queue: str = os.getenv("RABBITMQ_LOAN_COMMANDS_QUEUE", "loan.commands.queue")
    rabbitmq_dlx: str = os.getenv("RABBITMQ_LOAN_COMMANDS_DLX", "loan.commands.dlx")
    rabbitmq_failed_queue: str = os.getenv(
        "RABBITMQ_LOAN_COMMANDS_FAILED_QUEUE", "loan.commands.failed"
    )
    rabbitmq_max_retries: int = int(os.getenv("RABBITMQ_MAX_RETRIES", "3"))
    rabbitmq_retry_delay_seconds: float = float(
        os.getenv("RABBITMQ_RETRY_DELAY_SECONDS", "1.0")
    )

    # Kafka
    kafka_bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    kafka_topic_loan_status_changed: str = os.getenv(
        "KAFKA_TOPIC_LOAN_STATUS_CHANGED", "loan.status.changed"
    )
    outbox_poll_interval_seconds: float = float(
        os.getenv("OUTBOX_POLL_INTERVAL_SECONDS", "1.0")
    )

    # Demo Operator Auth
    operator_username: str = os.getenv("OPERATOR_USERNAME", "operator_lab")
    operator_password: str = os.getenv("OPERATOR_PASSWORD", "operator123")
    operator_id: str = os.getenv("OPERATOR_ID", "OPR-101")
    operator_name: str = os.getenv("OPERATOR_NAME", "Operator Lab")
    operator_token_secret: str = os.getenv(
        "OPERATOR_TOKEN_SECRET", "eai-g05-operator-demo-secret"
    )
    operator_token_ttl_seconds: int = int(
        os.getenv("OPERATOR_TOKEN_TTL_SECONDS", "43200")
    )


settings = Settings()
