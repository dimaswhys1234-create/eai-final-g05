"""Layanan domain Aplikasi A: pengajuan pinjaman, outbox command, timeline, dan consumer Kafka."""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta
from typing import Optional

from .config import WIB, now_iso, settings
from .db import read_connection, write_transaction
from .schemas import (
    CreateLoanAcceptedResponse,
    CreateLoanRequest,
    LoanDetailResponse,
    LoanListResponse,
    StudentProfile,
    TimelineEntry,
)


class DomainError(Exception):
    """Error terstruktur domain bisnis untuk dipetakan ke ErrorResponse HTTP."""

    def __init__(
        self,
        status_code: int,
        error_code: str,
        message: str,
        *,
        extra: Optional[dict] = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.error_code = error_code
        self.message = message
        self.extra = extra or {}


def _generate_ids() -> tuple[str, str]:
    stamp = datetime.now(WIB).strftime("%Y%m%d%H%M%S")
    suffix = uuid.uuid4().hex[:6].upper()
    return f"TXN-{stamp}-{suffix}", f"LN-{stamp}-{suffix}"


def _build_process_loan_command(
    *,
    message_id: str,
    correlation_id: str,
    transaction_id: str,
    loan_id: str,
    occurred_at: str,
    req: CreateLoanRequest,
    student: StudentProfile,
) -> dict:
    due_at = req.due_at or (datetime.now(WIB) + timedelta(days=2)).isoformat(timespec="seconds")
    planned_pickup_at = req.planned_pickup_at or (
        datetime.now(WIB) + timedelta(hours=1)
    ).isoformat(timespec="seconds")
    asset_name = req.asset_name or req.asset_id

    return {
        "message_id": message_id,
        "command_type": "ProcessLoan",
        "schema_version": settings.schema_version,
        "correlation_id": correlation_id,
        "transaction_id": transaction_id,
        "occurred_at": occurred_at,
        "aggregate_version": 1,
        "data": {
            "loan_id": loan_id,
            "borrower": {
                "borrower_id": student.borrower_id,
                "nim": student.nim,
                "name": student.name,
                "email": student.email,
                "study_program": student.study_program,
            },
            "item": {
                "asset_id": req.asset_id,
                "asset_code": req.asset_code,
                "asset_name": asset_name,
                "quantity": req.quantity,
                "unit": req.unit,
            },
            "loan_purpose": req.loan_purpose,
            "lab_location": req.lab_location,
            "requested_at": occurred_at,
            "planned_pickup_at": planned_pickup_at,
            "due_at": due_at,
            "requested_status": "PENDING_APPROVAL",
            "notes": req.notes,
        },
    }


def create_loan_request(
    db_path: str,
    *,
    req: CreateLoanRequest,
    student: StudentProfile,
    available_stock_snapshot: int,
    correlation_id: Optional[str] = None,
) -> CreateLoanAcceptedResponse:
    """Menyimpan pengajuan pinjaman (`PENDING`) dan outbox `ProcessLoan` dalam satu transaksi."""
    transaction_id, loan_id = _generate_ids()
    corr_id = correlation_id or str(uuid.uuid4())
    message_id = str(uuid.uuid4())
    timestamp = now_iso()
    asset_name = req.asset_name or req.asset_id

    command_payload = _build_process_loan_command(
        message_id=message_id,
        correlation_id=corr_id,
        transaction_id=transaction_id,
        loan_id=loan_id,
        occurred_at=timestamp,
        req=req,
        student=student,
    )
    due_at = command_payload["data"]["due_at"]
    planned_pickup_at = command_payload["data"]["planned_pickup_at"]

    with write_transaction(db_path) as conn:
        conn.execute(
            """
            INSERT INTO loan_requests (
                transaction_id, loan_id, correlation_id,
                borrower_id, borrower_nim, borrower_name, borrower_email, study_program,
                asset_id, asset_code, asset_name, quantity, unit,
                loan_purpose, lab_location, planned_pickup_at, due_at, notes,
                status, last_aggregate_version, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'PENDING', 0, ?, ?);
            """,
            (
                transaction_id,
                loan_id,
                corr_id,
                student.borrower_id,
                student.nim,
                student.name,
                student.email,
                student.study_program,
                req.asset_id,
                req.asset_code,
                asset_name,
                req.quantity,
                req.unit,
                req.loan_purpose,
                req.lab_location,
                planned_pickup_at,
                due_at,
                req.notes,
                timestamp,
                timestamp,
            ),
        )

        conn.execute(
            """
            INSERT INTO loan_timeline (
                transaction_id, event_id, status, aggregate_version,
                occurred_at, actor_name, note, created_at
            ) VALUES (?, NULL, 'PENDING', 0, ?, ?, ?, ?);
            """,
            (
                transaction_id,
                timestamp,
                student.name,
                "Pengajuan pinjaman tercatat di Aplikasi A dan dijadwalkan dikirim ke Inventaris Lab.",
                timestamp,
            ),
        )

        conn.execute(
            """
            INSERT INTO outbox_commands (
                message_id, transaction_id, command_type, exchange, routing_key,
                correlation_id, payload_json, status, attempts, created_at
            ) VALUES (?, ?, 'ProcessLoan', ?, ?, ?, ?, 'PENDING', 0, ?);
            """,
            (
                message_id,
                transaction_id,
                settings.rabbitmq_exchange,
                settings.rabbitmq_routing_key,
                corr_id,
                json.dumps(command_payload, ensure_ascii=False),
                timestamp,
            ),
        )

    return CreateLoanAcceptedResponse(
        transaction_id=transaction_id,
        loan_id=loan_id,
        correlation_id=corr_id,
        message_id=message_id,
        status="PENDING",
        asset_id=req.asset_id,
        asset_name=asset_name,
        quantity=req.quantity,
        available_stock_snapshot=available_stock_snapshot,
        occurred_at=timestamp,
        message="Pengajuan peminjaman diterima dan sedang diproses ke Inventaris Lab.",
    )


def _rows_to_loan_details(conn, loan_rows: list) -> list[LoanDetailResponse]:
    if not loan_rows:
        return []
    tx_ids = [r["transaction_id"] for r in loan_rows]
    placeholders = ",".join(["?"] * len(tx_ids))
    tl_rows = conn.execute(
        f"""
        SELECT * FROM loan_timeline
        WHERE transaction_id IN ({placeholders})
        ORDER BY aggregate_version ASC, id ASC;
        """,
        tx_ids,
    ).fetchall()

    timeline_map: dict[str, list[TimelineEntry]] = {tx_id: [] for tx_id in tx_ids}
    for tl in tl_rows:
        timeline_map[tl["transaction_id"]].append(
            TimelineEntry(
                id=int(tl["id"]),
                event_id=tl["event_id"],
                status=tl["status"],
                aggregate_version=int(tl["aggregate_version"]),
                occurred_at=tl["occurred_at"],
                actor_name=tl["actor_name"],
                note=tl["note"],
                created_at=tl["created_at"],
            )
        )

    items: list[LoanDetailResponse] = []
    for row in loan_rows:
        items.append(
            LoanDetailResponse(
                transaction_id=row["transaction_id"],
                loan_id=row["loan_id"],
                correlation_id=row["correlation_id"],
                borrower_id=row["borrower_id"],
                borrower_nim=row["borrower_nim"],
                borrower_name=row["borrower_name"],
                borrower_email=row["borrower_email"],
                study_program=row["study_program"],
                asset_id=row["asset_id"],
                asset_code=row["asset_code"],
                asset_name=row["asset_name"],
                quantity=int(row["quantity"]),
                unit=row["unit"],
                loan_purpose=row["loan_purpose"],
                lab_location=row["lab_location"],
                planned_pickup_at=row["planned_pickup_at"],
                due_at=row["due_at"],
                notes=row["notes"],
                status=row["status"],
                last_aggregate_version=int(row["last_aggregate_version"]),
                created_at=row["created_at"],
                updated_at=row["updated_at"],
                timeline=timeline_map.get(row["transaction_id"], []),
            )
        )
    return items


def list_loans(
    db_path: str,
    *,
    status_filter: Optional[str] = None,
    search: Optional[str] = None,
    limit: int = 50,
    offset: int = 0,
) -> LoanListResponse:
    """Mengambil daftar pengajuan pinjaman beserta timeline statusnya."""
    clauses: list[str] = []
    params: list[object] = []

    if status_filter:
        clauses.append("status = ?")
        params.append(status_filter.strip())
    if search:
        term = f"%{search.strip()}%"
        clauses.append(
            "(LOWER(transaction_id) LIKE LOWER(?) OR LOWER(asset_name) LIKE LOWER(?) "
            "OR LOWER(borrower_name) LIKE LOWER(?) OR LOWER(borrower_nim) LIKE LOWER(?))"
        )
        params.extend([term, term, term, term])

    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""

    with read_connection(db_path) as conn:
        total = conn.execute(
            f"SELECT COUNT(*) AS cnt FROM loan_requests {where_sql};", params
        ).fetchone()["cnt"]
        loan_rows = conn.execute(
            f"""
            SELECT * FROM loan_requests
            {where_sql}
            ORDER BY created_at DESC
            LIMIT ? OFFSET ?;
            """,
            [*params, limit, offset],
        ).fetchall()
        items = _rows_to_loan_details(conn, loan_rows)

    return LoanListResponse(
        total=int(total),
        limit=limit,
        offset=offset,
        items=items,
    )


def get_loan_detail(db_path: str, transaction_id: str) -> LoanDetailResponse:
    """Mengambil detail satu pengajuan pinjaman beserta timeline statusnya."""
    with read_connection(db_path) as conn:
        row = conn.execute(
            "SELECT * FROM loan_requests WHERE transaction_id = ?;",
            (transaction_id,),
        ).fetchone()
        if row is None:
            raise DomainError(
                404,
                "LOAN_NOT_FOUND",
                f"Pengajuan pinjaman '{transaction_id}' tidak ditemukan.",
            )
        return _rows_to_loan_details(conn, [row])[0]


def apply_kafka_status_event(db_path: str, event: dict) -> str:
    """
    Memproses event `loan.status.changed` secara idempoten dengan version guard:
    - Jika `event_id` sudah ada di `processed_events`: return "DUPLICATE"
    - Jika `aggregate_version <= last_aggregate_version`: simpan ke `processed_events` sebagai stale & return "STALE_IGNORED"
    - Jika `aggregate_version > last_aggregate_version`: update `loan_requests`, tambah `loan_timeline`, catat `processed_events`, return "APPLIED"
    """
    event_id = str(event["event_id"])
    event_type = str(event.get("event_type") or "loan.status.changed")
    transaction_id = str(event["transaction_id"])
    incoming_version = int(event["aggregate_version"])
    occurred_at = str(event["occurred_at"])
    data = event.get("data") or {}
    new_status = str(data["new_status"])
    reason = data.get("reason")
    actor = data.get("actor") or {}
    actor_name = actor.get("actor_name") or actor.get("actor_id") or "Inventaris Lab"
    item = data.get("item") or {}
    processed_at = now_iso()

    with write_transaction(db_path) as conn:
        existing = conn.execute(
            "SELECT event_id FROM processed_events WHERE event_id = ?;",
            (event_id,),
        ).fetchone()
        if existing is not None:
            return "DUPLICATE"

        loan = conn.execute(
            "SELECT transaction_id, last_aggregate_version, asset_code, asset_name FROM loan_requests WHERE transaction_id = ?;",
            (transaction_id,),
        ).fetchone()
        if loan is None:
            conn.execute(
                """
                INSERT INTO processed_events (
                    event_id, transaction_id, aggregate_version, event_type,
                    status_applied, ignored_reason, processed_at
                ) VALUES (?, ?, ?, ?, ?, 'UNKNOWN_TRANSACTION', ?);
                """,
                (event_id, transaction_id, incoming_version, event_type, new_status, processed_at),
            )
            return "UNKNOWN_TX"

        current_version = int(loan["last_aggregate_version"])
        if incoming_version <= current_version:
            conn.execute(
                """
                INSERT INTO processed_events (
                    event_id, transaction_id, aggregate_version, event_type,
                    status_applied, ignored_reason, processed_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    event_id,
                    transaction_id,
                    incoming_version,
                    event_type,
                    new_status,
                    f"STALE_VERSION:{incoming_version}<={current_version}",
                    processed_at,
                ),
            )
            return "STALE_IGNORED"

        updated_asset_code = item.get("asset_code") or loan["asset_code"]
        updated_asset_name = item.get("asset_name") or loan["asset_name"]

        conn.execute(
            """
            UPDATE loan_requests
            SET status = ?, last_aggregate_version = ?, asset_code = ?, asset_name = ?, updated_at = ?
            WHERE transaction_id = ?;
            """,
            (
                new_status,
                incoming_version,
                updated_asset_code,
                updated_asset_name,
                processed_at,
                transaction_id,
            ),
        )

        conn.execute(
            """
            INSERT INTO loan_timeline (
                transaction_id, event_id, status, aggregate_version,
                occurred_at, actor_name, note, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?);
            """,
            (
                transaction_id,
                event_id,
                new_status,
                incoming_version,
                occurred_at,
                actor_name,
                reason,
                processed_at,
            ),
        )

        conn.execute(
            """
            INSERT INTO processed_events (
                event_id, transaction_id, aggregate_version, event_type,
                status_applied, ignored_reason, processed_at
            ) VALUES (?, ?, ?, ?, ?, NULL, ?);
            """,
            (event_id, transaction_id, incoming_version, event_type, new_status, processed_at),
        )

    return "APPLIED"
