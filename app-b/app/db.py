"""Lapisan database SQLite, inisialisasi skema, transaksi atomik, dan seed data."""

from __future__ import annotations

import os
import sqlite3
import threading
from contextlib import contextmanager
from typing import Iterator

from .config import now_iso

_WRITE_LOCK = threading.RLock()

SEED_ASSETS = [
    (
        "AST-001",
        "LAB-MIC-01",
        "Mikroskop Binokuler Olympus CX23",
        "Optik",
        10,
        10,
        "unit",
        "GOOD",
        "Lab Biologi Dasar - Rak A1",
    ),
    (
        "AST-002",
        "LAB-OSC-02",
        "Osiloskop Digital Rigol DS1054Z",
        "Elektronika",
        5,
        5,
        "unit",
        "GOOD",
        "Lab Elektronika - Rak B1",
    ),
    (
        "AST-003",
        "LAB-DMM-03",
        "Multimeter Digital Fluke 117",
        "Elektronika",
        12,
        12,
        "unit",
        "GOOD",
        "Lab Elektronika - Rak B2",
    ),
    (
        "AST-004",
        "LAB-ESP-04",
        "Mikrokontroler ESP32 DevKit V1",
        "IoT & Embedded",
        25,
        25,
        "unit",
        "GOOD",
        "Lab Sistem Tertanam - Rak C1",
    ),
    (
        "AST-005",
        "LAB-LGA-05",
        "Logic Analyzer Saleae 8-Channel",
        "IoT & Embedded",
        6,
        6,
        "unit",
        "GOOD",
        "Lab Sistem Tertanam - Rak C2",
    ),
    (
        "AST-006",
        "LAB-PSU-06",
        "DC Power Supply 30V 5A Korad KA3005D",
        "Elektronika",
        8,
        8,
        "unit",
        "GOOD",
        "Lab Elektronika - Rak B3",
    ),
    (
        "AST-007",
        "LAB-FGN-07",
        "Function Generator Siglent SDG1032X",
        "Elektronika",
        4,
        4,
        "unit",
        "GOOD",
        "Lab Elektronika - Rak B4",
    ),
    (
        "AST-008",
        "LAB-ARD-08",
        "Arduino Mega 2560 Starter Kit",
        "IoT & Embedded",
        15,
        15,
        "kit",
        "GOOD",
        "Lab Sistem Tertanam - Rak C3",
    ),
    (
        "AST-009",
        "LAB-RPI-09",
        "Raspberry Pi 4 Model B 4GB",
        "Komputasi & IoT",
        8,
        8,
        "unit",
        "GOOD",
        "Lab Jaringan & IoT - Rak D1",
    ),
    (
        "AST-010",
        "LAB-SDR-10",
        "Soldering Station Hakko FX-888D",
        "Perakitan",
        10,
        10,
        "unit",
        "FAIR",
        "Lab Elektronika - Rak B5",
    ),
    (
        "AST-011",
        "LAB-SPK-11",
        "Spektrofotometer UV-Vis Mini",
        "Kimia Analitik",
        3,
        3,
        "unit",
        "GOOD",
        "Lab Kimia Dasar - Rak E1",
    ),
    (
        "AST-012",
        "LAB-THM-12",
        "Thermal Camera FLIR C5",
        "Diagnostik",
        2,
        2,
        "unit",
        "GOOD",
        "Lab Fisika Terapan - Rak F1",
    ),
]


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
    """Membuat tabel skema Aplikasi B dan mengisi 12 data awal alat lab jika kosong."""
    with _WRITE_LOCK:
        conn = get_connection(db_path)
        try:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS assets (
                    asset_id TEXT PRIMARY KEY,
                    code TEXT NOT NULL UNIQUE,
                    name TEXT NOT NULL,
                    category TEXT NOT NULL,
                    total_stock INTEGER NOT NULL CHECK (total_stock >= 0),
                    available_stock INTEGER NOT NULL CHECK (available_stock >= 0),
                    unit TEXT NOT NULL DEFAULT 'unit',
                    condition TEXT NOT NULL,
                    location TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS loans (
                    transaction_id TEXT PRIMARY KEY,
                    loan_id TEXT NOT NULL,
                    asset_id TEXT NOT NULL,
                    asset_code TEXT NOT NULL,
                    asset_name TEXT NOT NULL,
                    quantity INTEGER NOT NULL CHECK (quantity >= 1),
                    unit TEXT NOT NULL DEFAULT 'unit',
                    borrower_id TEXT NOT NULL,
                    borrower_nim TEXT NOT NULL,
                    borrower_name TEXT NOT NULL,
                    borrower_email TEXT,
                    study_program TEXT,
                    loan_purpose TEXT,
                    lab_location TEXT,
                    requested_at TEXT,
                    planned_pickup_at TEXT,
                    due_at TEXT,
                    status TEXT NOT NULL,
                    aggregate_version INTEGER NOT NULL CHECK (aggregate_version >= 1),
                    correlation_id TEXT NOT NULL,
                    operator_id TEXT,
                    operator_name TEXT,
                    notes TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE INDEX IF NOT EXISTS idx_loans_status ON loans (status);
                CREATE INDEX IF NOT EXISTS idx_loans_created_at ON loans (created_at DESC);

                CREATE TABLE IF NOT EXISTS inbox_messages (
                    message_id TEXT PRIMARY KEY,
                    transaction_id TEXT NOT NULL,
                    command_type TEXT NOT NULL,
                    correlation_id TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    processed_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS outbox_events (
                    event_id TEXT PRIMARY KEY,
                    topic TEXT NOT NULL,
                    partition_key TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    schema_version TEXT NOT NULL,
                    correlation_id TEXT NOT NULL,
                    transaction_id TEXT NOT NULL,
                    occurred_at TEXT NOT NULL,
                    aggregate_version INTEGER NOT NULL,
                    payload_json TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'PENDING',
                    attempts INTEGER NOT NULL DEFAULT 0,
                    last_error TEXT,
                    created_at TEXT NOT NULL,
                    sent_at TEXT
                );

                CREATE INDEX IF NOT EXISTS idx_outbox_pending
                    ON outbox_events (status, created_at, aggregate_version);

                CREATE TABLE IF NOT EXISTS idempotency_records (
                    idempotency_key TEXT PRIMARY KEY,
                    endpoint TEXT NOT NULL,
                    response_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                """
            )
        finally:
            conn.close()

    with write_transaction(db_path) as conn:
        count = conn.execute("SELECT COUNT(*) AS cnt FROM assets;").fetchone()["cnt"]
        if count == 0:
            timestamp = now_iso()
            conn.executemany(
                """
                INSERT INTO assets (
                    asset_id, code, name, category,
                    total_stock, available_stock, unit,
                    condition, location, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                [(*row, timestamp) for row in SEED_ASSETS],
            )


def check_db_health(db_path: str) -> dict:
    """Memeriksa keterhubungan SQLite dan statistik ringkas tabel."""
    with read_connection(db_path) as conn:
        conn.execute("SELECT 1;").fetchone()
        asset_count = conn.execute("SELECT COUNT(*) AS cnt FROM assets;").fetchone()["cnt"]
        loan_count = conn.execute("SELECT COUNT(*) AS cnt FROM loans;").fetchone()["cnt"]
        pending_outbox = conn.execute(
            "SELECT COUNT(*) AS cnt FROM outbox_events WHERE status = 'PENDING';"
        ).fetchone()["cnt"]
    return {
        "ok": True,
        "db_path": db_path,
        "assets_count": asset_count,
        "loans_count": loan_count,
        "pending_outbox_events": pending_outbox,
    }
