"""Lapisan database SQLite Aplikasi A (`app_a.db`) dan transaksi atomik."""

from __future__ import annotations

import os
import sqlite3
import threading
from contextlib import contextmanager
from typing import Iterator

_WRITE_LOCK = threading.RLock()


def get_connection(db_path: str) -> sqlite3.Connection:
    """Membuka koneksi SQLite dengan Row factory dan pengaturan concurrency."""
    parent = os.path.dirname(os.path.abspath(db_path))
    if parent:
        os.makedirs(parent, exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=30.0, isolation_level=None, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("PRAGMA busy_timeout=5000;")
    conn.execute("PRAGMA foreign_keys=ON;")
    return conn


@contextmanager
def read_connection(db_path: str) -> Iterator[sqlite3.Connection]:
    """Context manager koneksi baca-saja."""
    conn = get_connection(db_path)
    try:
        yield conn
    finally:
        conn.close()


@contextmanager
def write_transaction(db_path: str) -> Iterator[sqlite3.Connection]:
    """Context manager transaksi tulis atomik menggunakan BEGIN IMMEDIATE dan lock."""
    with _WRITE_LOCK:
        conn = get_connection(db_path)
        try:
            conn.execute("BEGIN IMMEDIATE;")
            yield conn
            conn.execute("COMMIT;")
        except Exception:
            try:
                conn.execute("ROLLBACK;")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()


def init_db(db_path: str) -> None:
    """Membuat tabel `loan_requests`, `loan_timeline`, `outbox_commands`, dan `processed_events`."""
    with _WRITE_LOCK:
        conn = get_connection(db_path)
        try:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS loan_requests (
                    transaction_id TEXT PRIMARY KEY,
                    loan_id TEXT NOT NULL,
                    correlation_id TEXT NOT NULL,
                    borrower_id TEXT NOT NULL,
                    borrower_nim TEXT NOT NULL,
                    borrower_name TEXT NOT NULL,
                    borrower_email TEXT,
                    study_program TEXT,
                    asset_id TEXT NOT NULL,
                    asset_code TEXT,
                    asset_name TEXT NOT NULL,
                    quantity INTEGER NOT NULL CHECK (quantity >= 1),
                    unit TEXT NOT NULL DEFAULT 'unit',
                    loan_purpose TEXT NOT NULL,
                    lab_location TEXT,
                    planned_pickup_at TEXT,
                    due_at TEXT,
                    notes TEXT,
                    status TEXT NOT NULL,
                    last_aggregate_version INTEGER NOT NULL DEFAULT 0,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_loan_requests_status
                    ON loan_requests (status);
                CREATE INDEX IF NOT EXISTS idx_loan_requests_created_at
                    ON loan_requests (created_at DESC);

                CREATE TABLE IF NOT EXISTS loan_timeline (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    transaction_id TEXT NOT NULL,
                    event_id TEXT,
                    status TEXT NOT NULL,
                    aggregate_version INTEGER NOT NULL,
                    occurred_at TEXT NOT NULL,
                    actor_name TEXT,
                    note TEXT,
                    created_at TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_loan_timeline_tx
                    ON loan_timeline (transaction_id, aggregate_version, id);

                CREATE TABLE IF NOT EXISTS outbox_commands (
                    message_id TEXT PRIMARY KEY,
                    transaction_id TEXT NOT NULL,
                    command_type TEXT NOT NULL,
                    exchange TEXT NOT NULL,
                    routing_key TEXT NOT NULL,
                    correlation_id TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'PENDING',
                    attempts INTEGER NOT NULL DEFAULT 0,
                    last_error TEXT,
                    created_at TEXT NOT NULL,
                    sent_at TEXT
                );

                CREATE INDEX IF NOT EXISTS idx_outbox_commands_pending
                    ON outbox_commands (status, created_at);

                CREATE TABLE IF NOT EXISTS processed_events (
                    event_id TEXT PRIMARY KEY,
                    transaction_id TEXT NOT NULL,
                    aggregate_version INTEGER NOT NULL,
                    event_type TEXT NOT NULL,
                    status_applied TEXT NOT NULL,
                    ignored_reason TEXT,
                    processed_at TEXT NOT NULL
                );
                """
            )
        finally:
            conn.close()


def check_db_health(db_path: str) -> dict:
    """Memeriksa keterhubungan SQLite dan ringkasan antrean outbox/event."""
    with read_connection(db_path) as conn:
        conn.execute("SELECT 1;").fetchone()
        loan_count = conn.execute("SELECT COUNT(*) AS cnt FROM loan_requests;").fetchone()["cnt"]
        pending_outbox = conn.execute(
            "SELECT COUNT(*) AS cnt FROM outbox_commands WHERE status = 'PENDING';"
        ).fetchone()["cnt"]
        processed_events = conn.execute(
            "SELECT COUNT(*) AS cnt FROM processed_events;"
        ).fetchone()["cnt"]
    return {
        "ok": True,
        "db_path": db_path,
        "loan_requests_count": loan_count,
        "pending_outbox_commands": pending_outbox,
        "processed_events_count": processed_events,
    }
