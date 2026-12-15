"""Konfigurasi runtime Aplikasi A (Peminjaman Alat Lab)."""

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
    explicit = os.getenv("APP_A_DB_PATH", "").strip()
    if explicit:
        return explicit
    db_url = os.getenv("APP_A_DATABASE_URL", "").strip()
    if db_url.startswith("sqlite:///"):
        return db_url[len("sqlite:///") :]
    return "/data/app_a.db" if os.path.isdir("/data") else "./app_a.db"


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


def _resolve_app_b_url() -> str:
    explicit = os.getenv("APP_B_INTERNAL_URL", "").strip()
    if explicit:
        return explicit.rstrip("/")
    host = os.getenv("APP_B_HOST", "app-b").strip() or "app-b"
    port = os.getenv("APP_B_PORT", "8002").strip() or "8002"
    return f"http://{host}:{port}"


@dataclass(frozen=True)
class Settings:
    """Pengaturan Aplikasi A dari environment variables."""

    service_name: str = "app-a-peminjaman-alat-lab"
    schema_version: str = "1.0.0"
    rest_port: int = int(os.getenv("APP_A_PORT", "8001"))
    db_path: str = _resolve_db_path()

    # Integrasi ke Aplikasi B
    app_b_url: str = _resolve_app_b_url()
    app_b_http_timeout_seconds: float = float(
        os.getenv("APP_B_HTTP_TIMEOUT_SECONDS", "3.0")
    )
    app_b_grpc_target: str = os.getenv("APP_B_GRPC_TARGET", "app-b:50051")
    app_b_grpc_timeout_seconds: float = float(
        os.getenv("APP_B_GRPC_TIMEOUT_SECONDS", "2.0")
    )

    # RabbitMQ Outbox
    rabbitmq_url: str = _resolve_rabbitmq_url()
    rabbitmq_exchange: str = os.getenv("RABBITMQ_EXCHANGE", "loan.commands.exchange")
    rabbitmq_queue: str = os.getenv("RABBITMQ_LOAN_COMMANDS_QUEUE", "loan.commands.queue")
    rabbitmq_dlx: str = os.getenv("RABBITMQ_LOAN_COMMANDS_DLX", "loan.commands.dlx")
    rabbitmq_failed_queue: str = os.getenv(
        "RABBITMQ_LOAN_COMMANDS_FAILED_QUEUE", "loan.commands.failed"
    )
    rabbitmq_routing_key: str = os.getenv("RABBITMQ_ROUTING_KEY", "loan.process")
    outbox_poll_interval_seconds: float = float(
        os.getenv("OUTBOX_POLL_INTERVAL_SECONDS", "1.0")
    )

    # Kafka Consumer
    kafka_bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    kafka_topic_loan_status_changed: str = os.getenv(
        "KAFKA_TOPIC_LOAN_STATUS_CHANGED", "loan.status.changed"
    )
    kafka_consumer_group: str = os.getenv(
        "KAFKA_CONSUMER_GROUP", "app-a-loan-status-consumer"
    )

    # Demo Student Auth
    student_username: str = os.getenv("STUDENT_USERNAME", "mahasiswa1")
    student_password: str = os.getenv("STUDENT_PASSWORD", "mhs123")
    student_borrower_id: str = os.getenv("STUDENT_BORROWER_ID", "USR-2413000012")
    student_nim: str = os.getenv("STUDENT_NIM", "2413000012")
    student_name: str = os.getenv("STUDENT_NAME", "Dimas Wahyu Saputra")
    student_email: str = os.getenv("STUDENT_EMAIL", "dimas.wahyu@lab.example.ac.id")
    student_study_program: str = os.getenv(
        "STUDENT_STUDY_PROGRAM", "Rekayasa Perangkat Lunak"
    )
    student_token_secret: str = os.getenv(
        "STUDENT_TOKEN_SECRET", "eai-g05-student-demo-secret"
    )
    student_token_ttl_seconds: int = int(
        os.getenv("STUDENT_TOKEN_TTL_SECONDS", "43200")
    )


settings = Settings()
