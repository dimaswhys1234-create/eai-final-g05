"""Layanan domain Inventaris Lab: katalog alat, pengecekan stok, inbox/outbox, dan aksi operator."""

from __future__ import annotations

import json
import uuid
from typing import Optional

from .config import now_iso, settings
from .db import read_connection, write_transaction
from .schemas import (
    AssetCondition,
    AssetItem,
    AssetListResponse,
    LoanRecord,
    LoanStatus,
    OperatorApproveLoanRequest,
    OperatorHandoverLoanRequest,
    OperatorLoanActionResponse,
    OperatorLoansResponse,
    OperatorProfile,
    OperatorRejectLoanRequest,
    ProcessLoanCommand,
    StockSummary,
)


class DomainError(Exception):
    """Error terstruktur domain bisnis untuk dipetakan ke ErrorResponse HTTP."""

    def __init__(self, status_code: int, error_code: str, message: str) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.error_code = error_code
        self.message = message


def _row_to_asset(row) -> AssetItem:
    return AssetItem(
        asset_id=row["asset_id"],
        code=row["code"],
        name=row["name"],
        category=row["category"],
        total_stock=int(row["total_stock"]),
        available_stock=int(row["available_stock"]),
        unit=row["unit"],
        condition=AssetCondition(row["condition"]),
        location=row["location"],
        updated_at=row["updated_at"],
    )


def _row_to_loan(row) -> LoanRecord:
    return LoanRecord(
        transaction_id=row["transaction_id"],
        loan_id=row["loan_id"],
        asset_id=row["asset_id"],
        asset_code=row["asset_code"],
        asset_name=row["asset_name"],
        quantity=int(row["quantity"]),
        unit=row["unit"],
        borrower_id=row["borrower_id"],
        borrower_nim=row["borrower_nim"],
        borrower_name=row["borrower_name"],
        borrower_email=row["borrower_email"],
        study_program=row["study_program"],
        loan_purpose=row["loan_purpose"],
        lab_location=row["lab_location"],
        requested_at=row["requested_at"],
        planned_pickup_at=row["planned_pickup_at"],
        due_at=row["due_at"],
        status=LoanStatus(row["status"]),
        aggregate_version=int(row["aggregate_version"]),
        correlation_id=row["correlation_id"],
        operator_id=row["operator_id"],
        operator_name=row["operator_name"],
        notes=row["notes"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def build_loan_status_changed_event(
    *,
    correlation_id: str,
    transaction_id: str,
    occurred_at: str,
    aggregate_version: int,
    loan_id: str,
    previous_status: Optional[str],
    new_status: str,
    borrower_id: str,
    borrower_nim: str,
    borrower_name: str,
    asset_id: str,
    asset_code: str,
    asset_name: str,
    quantity: int,
    unit: str,
    available_stock_remaining: int,
    location: Optional[str],
    actor_type: str,
    actor_id: str,
    actor_name: str,
    due_at: Optional[str],
    reason: str,
) -> dict:
    """Membentuk envelope event `loan.status.changed` sesuai contracts/messaging-contracts.md."""
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": settings.kafka_topic_loan_status_changed,
        "schema_version": settings.schema_version,
        "correlation_id": correlation_id,
        "transaction_id": transaction_id,
        "occurred_at": occurred_at,
        "aggregate_version": aggregate_version,
        "data": {
            "loan_id": loan_id,
            "previous_status": previous_status,
            "new_status": new_status,
            "borrower": {
                "borrower_id": borrower_id,
                "nim": borrower_nim,
                "name": borrower_name,
            },
            "item": {
                "asset_id": asset_id,
                "asset_code": asset_code,
                "asset_name": asset_name,
                "quantity": quantity,
                "unit": unit,
                "available_stock_remaining": available_stock_remaining,
                "location": location or "Inventaris Lab",
            },
            "actor": {
                "actor_type": actor_type,
                "actor_id": actor_id,
                "actor_name": actor_name,
            },
            "due_at": due_at,
            "reason": reason,
        },
    }


def _insert_outbox_event(conn, event_payload: dict) -> None:
    conn.execute(
        """
        INSERT INTO outbox_events (
            event_id, topic, partition_key, event_type, schema_version,
            correlation_id, transaction_id, occurred_at, aggregate_version,
            payload_json, status, attempts, created_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'PENDING', 0, ?);
        """,
        (
            event_payload["event_id"],
            settings.kafka_topic_loan_status_changed,
            event_payload["transaction_id"],
            event_payload["event_type"],
            event_payload["schema_version"],
            event_payload["correlation_id"],
            event_payload["transaction_id"],
            event_payload["occurred_at"],
            event_payload["aggregate_version"],
            json.dumps(event_payload, ensure_ascii=False),
            now_iso(),
        ),
    )


def list_assets(
    db_path: str,
    *,
    search: Optional[str] = None,
    condition: Optional[AssetCondition] = None,
    location: Optional[str] = None,
    available_only: bool = False,
    limit: int = 20,
    offset: int = 0,
) -> AssetListResponse:
    """Mengambil daftar alat lab beserta filter dan paginasi."""
    clauses: list[str] = []
    params: list[object] = []

    if search:
        term = f"%{search.strip()}%"
        clauses.append("(LOWER(code) LIKE LOWER(?) OR LOWER(name) LIKE LOWER(?) OR LOWER(category) LIKE LOWER(?))")
        params.extend([term, term, term])
    if condition is not None:
        clauses.append("condition = ?")
        params.append(condition.value)
    if location:
        clauses.append("LOWER(location) LIKE LOWER(?)")
        params.append(f"%{location.strip()}%")
    if available_only:
        clauses.append("available_stock > 0")

    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""

    with read_connection(db_path) as conn:
        total = conn.execute(
            f"SELECT COUNT(*) AS cnt FROM assets {where_sql};", params
        ).fetchone()["cnt"]
        rows = conn.execute(
            f"""
            SELECT * FROM assets
            {where_sql}
            ORDER BY asset_id ASC
            LIMIT ? OFFSET ?;
            """,
            [*params, limit, offset],
        ).fetchall()

    return AssetListResponse(
        total=int(total),
        limit=limit,
        offset=offset,
        items=[_row_to_asset(row) for row in rows],
    )


def check_asset_availability(db_path: str, asset_id: str, quantity: int) -> tuple[bool, int, str]:
    """Memeriksa ketersediaan stok alat lab saat ini untuk gRPC InventoryService."""
    normalized_id = asset_id.strip()
    if not normalized_id:
        return False, 0, "asset_id tidak boleh kosong."
    if quantity < 1:
        return False, 0, "quantity minimal bernilai 1."

    with read_connection(db_path) as conn:
        row = conn.execute(
            "SELECT * FROM assets WHERE asset_id = ? OR code = ? LIMIT 1;",
            (normalized_id, normalized_id),
        ).fetchone()

    if row is None:
        return False, 0, f"Alat lab '{normalized_id}' tidak ditemukan di Inventaris Lab."

    available_stock = int(row["available_stock"])
    condition = str(row["condition"])
    if condition not in ("GOOD", "FAIR"):
        return (
            False,
            available_stock,
            f"Alat lab '{row['name']}' sedang berstatus {condition} dan belum dapat dipinjam.",
        )

    if available_stock < quantity:
        return (
            False,
            available_stock,
            f"Stok tersedia '{row['name']}' ({available_stock} {row['unit']}) tidak mencukupi permintaan ({quantity}).",
        )

    return (
        True,
        available_stock,
        f"Alat lab '{row['name']}' tersedia ({available_stock} {row['unit']} siap dipinjam).",
    )


def process_loan_command(
    db_path: str,
    command: ProcessLoanCommand,
    raw_payload: str,
) -> tuple[bool, Optional[str]]:
    """
    Memproses command `ProcessLoan` secara atomik:
    1. Deduplikasi terhadap `inbox_messages`.
    2. Validasi stok & kondisi alat di `assets`.
    3. Menyimpan record `loans` (`PENDING_APPROVAL` atau `REJECTED`).
    4. Mencatat `inbox_messages` dan `outbox_events` (`aggregate_version = 1`).
    Mengembalikan `(processed, new_status)`.
    """
    timestamp = now_iso()

    with write_transaction(db_path) as conn:
        existing_inbox = conn.execute(
            "SELECT message_id FROM inbox_messages WHERE message_id = ?;",
            (command.message_id,),
        ).fetchone()
        if existing_inbox is not None:
            return False, None

        existing_loan = conn.execute(
            "SELECT transaction_id FROM loans WHERE transaction_id = ?;",
            (command.transaction_id,),
        ).fetchone()
        if existing_loan is not None:
            conn.execute(
                """
                INSERT INTO inbox_messages (
                    message_id, transaction_id, command_type, correlation_id, payload_json, processed_at
                ) VALUES (?, ?, ?, ?, ?, ?);
                """,
                (
                    command.message_id,
                    command.transaction_id,
                    command.command_type,
                    command.correlation_id,
                    raw_payload,
                    timestamp,
                ),
            )
            return False, None

        item = command.data.item
        borrower = command.data.borrower
        asset_row = conn.execute(
            "SELECT * FROM assets WHERE asset_id = ?;",
            (item.asset_id,),
        ).fetchone()

        if asset_row is None:
            new_status = LoanStatus.REJECTED.value
            asset_code = item.asset_code or item.asset_id
            asset_name = item.asset_name or item.asset_id
            unit = item.unit or "unit"
            location = command.data.lab_location or "Tidak diketahui"
            available_stock_remaining = 0
            reason = f"Alat lab '{item.asset_id}' tidak ditemukan pada Inventaris Lab."
        else:
            asset_code = asset_row["code"]
            asset_name = asset_row["name"]
            unit = asset_row["unit"]
            location = asset_row["location"]
            available_stock_remaining = int(asset_row["available_stock"])
            condition = str(asset_row["condition"])

            if condition not in ("GOOD", "FAIR"):
                new_status = LoanStatus.REJECTED.value
                reason = (
                    f"Alat '{asset_name}' berstatus {condition} sehingga tidak dapat dipinjam."
                )
            elif available_stock_remaining < item.quantity:
                new_status = LoanStatus.REJECTED.value
                reason = (
                    f"Stok tersedia alat '{asset_name}' ({available_stock_remaining} {unit}) "
                    f"tidak mencukupi jumlah permintaan ({item.quantity} {unit})."
                )
            else:
                new_status = LoanStatus.PENDING_APPROVAL.value
                reason = "Permintaan peminjaman diterima Inventaris Lab dan menunggu persetujuan operator."

        conn.execute(
            """
            INSERT INTO loans (
                transaction_id, loan_id, asset_id, asset_code, asset_name,
                quantity, unit, borrower_id, borrower_nim, borrower_name,
                borrower_email, study_program, loan_purpose, lab_location,
                requested_at, planned_pickup_at, due_at, status,
                aggregate_version, correlation_id, notes, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?);
            """,
            (
                command.transaction_id,
                command.data.loan_id,
                item.asset_id,
                asset_code,
                asset_name,
                item.quantity,
                unit,
                borrower.borrower_id,
                borrower.nim,
                borrower.name,
                borrower.email,
                borrower.study_program,
                command.data.loan_purpose,
                command.data.lab_location or location,
                command.data.requested_at or command.occurred_at,
                command.data.planned_pickup_at,
                command.data.due_at,
                new_status,
                command.correlation_id,
                command.data.notes,
                timestamp,
                timestamp,
            ),
        )

        conn.execute(
            """
            INSERT INTO inbox_messages (
                message_id, transaction_id, command_type, correlation_id, payload_json, processed_at
            ) VALUES (?, ?, ?, ?, ?, ?);
            """,
            (
                command.message_id,
                command.transaction_id,
                command.command_type,
                command.correlation_id,
                raw_payload,
                timestamp,
            ),
        )

        event_payload = build_loan_status_changed_event(
            correlation_id=command.correlation_id,
            transaction_id=command.transaction_id,
            occurred_at=timestamp,
            aggregate_version=1,
            loan_id=command.data.loan_id,
            previous_status=None,
            new_status=new_status,
            borrower_id=borrower.borrower_id,
            borrower_nim=borrower.nim,
            borrower_name=borrower.name,
            asset_id=item.asset_id,
            asset_code=asset_code,
            asset_name=asset_name,
            quantity=item.quantity,
            unit=unit,
            available_stock_remaining=available_stock_remaining,
            location=location,
            actor_type="SYSTEM",
            actor_id="APP-B-WORKER",
            actor_name="Inventory Command Worker",
            due_at=command.data.due_at,
            reason=reason,
        )
        _insert_outbox_event(conn, event_payload)

    return True, new_status


def list_operator_loans(
    db_path: str,
    *,
    status_filter: Optional[LoanStatus] = None,
    search: Optional[str] = None,
    limit: int = 50,
    offset: int = 0,
    worker_paused: bool = False,
) -> OperatorLoansResponse:
    """Mengambil antrean peminjaman dan ringkasan stok untuk operator Aplikasi B."""
    clauses: list[str] = []
    params: list[object] = []

    if status_filter is not None:
        clauses.append("status = ?")
        params.append(status_filter.value)
    if search:
        term = f"%{search.strip()}%"
        clauses.append(
            "(LOWER(transaction_id) LIKE LOWER(?) OR LOWER(borrower_name) LIKE LOWER(?) "
            "OR LOWER(borrower_nim) LIKE LOWER(?) OR LOWER(asset_name) LIKE LOWER(?))"
        )
        params.extend([term, term, term, term])

    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""

    with read_connection(db_path) as conn:
        total = conn.execute(
            f"SELECT COUNT(*) AS cnt FROM loans {where_sql};", params
        ).fetchone()["cnt"]
        rows = conn.execute(
            f"""
            SELECT * FROM loans
            {where_sql}
            ORDER BY created_at DESC
            LIMIT ? OFFSET ?;
            """,
            [*params, limit, offset],
        ).fetchall()

        asset_agg = conn.execute(
            """
            SELECT
                COUNT(*) AS total_asset_types,
                COALESCE(SUM(total_stock), 0) AS total_stock_units,
                COALESCE(SUM(available_stock), 0) AS total_available_units,
                COALESCE(SUM(CASE WHEN available_stock <= 2 THEN 1 ELSE 0 END), 0) AS low_stock_assets
            FROM assets;
            """
        ).fetchone()

        status_rows = conn.execute(
            "SELECT status, COUNT(*) AS cnt FROM loans GROUP BY status;"
        ).fetchall()
        loans_by_status = {st.value: 0 for st in LoanStatus}
        for sr in status_rows:
            loans_by_status[sr["status"]] = int(sr["cnt"])

        pending_outbox = conn.execute(
            "SELECT COUNT(*) AS cnt FROM outbox_events WHERE status = 'PENDING';"
        ).fetchone()["cnt"]

    summary = StockSummary(
        total_asset_types=int(asset_agg["total_asset_types"]),
        total_stock_units=int(asset_agg["total_stock_units"]),
        total_available_units=int(asset_agg["total_available_units"]),
        low_stock_assets=int(asset_agg["low_stock_assets"]),
        loans_by_status=loans_by_status,
        pending_outbox_events=int(pending_outbox),
        worker_paused=worker_paused,
    )
    return OperatorLoansResponse(
        total=int(total),
        summary=summary,
        items=[_row_to_loan(r) for r in rows],
    )


def _check_idempotency(conn, composite_key: Optional[str]) -> Optional[OperatorLoanActionResponse]:
    if not composite_key:
        return None
    row = conn.execute(
        "SELECT response_json FROM idempotency_records WHERE idempotency_key = ?;",
        (composite_key,),
    ).fetchone()
    if row is None:
        return None
    return OperatorLoanActionResponse.model_validate_json(row["response_json"])


def _save_idempotency(
    conn, composite_key: Optional[str], endpoint: str, resp: OperatorLoanActionResponse
) -> None:
    if not composite_key:
        return
    conn.execute(
        """
        INSERT OR IGNORE INTO idempotency_records (idempotency_key, endpoint, response_json, created_at)
        VALUES (?, ?, ?, ?);
        """,
        (composite_key, endpoint, resp.model_dump_json(), now_iso()),
    )


def approve_loan_by_operator(
    db_path: str,
    *,
    transaction_id: str,
    req: OperatorApproveLoanRequest,
    operator: OperatorProfile,
    correlation_id: Optional[str] = None,
    idempotency_key: Optional[str] = None,
) -> OperatorLoanActionResponse:
    """Menyetujui (atau menolak jika decision=REJECTED) permohonan pinjaman dan mengurangi stok."""
    if req.decision == "REJECTED":
        return reject_loan_by_operator(
            db_path,
            transaction_id=transaction_id,
            req=OperatorRejectLoanRequest(
                operator_id=req.operator_id,
                operator_name=req.operator_name,
                reason=req.notes or "Ditolak oleh operator saat tinjauan persetujuan.",
                notes=req.notes,
            ),
            operator=operator,
            correlation_id=correlation_id,
            idempotency_key=idempotency_key,
        )

    endpoint_name = f"approve:{transaction_id}"
    composite_key = f"{endpoint_name}:{idempotency_key}" if idempotency_key else None
    actor_id = req.operator_id or operator.operator_id
    actor_name = req.operator_name or operator.name

    with write_transaction(db_path) as conn:
        cached = _check_idempotency(conn, composite_key)
        if cached is not None:
            return cached

        loan = conn.execute(
            "SELECT * FROM loans WHERE transaction_id = ?;",
            (transaction_id,),
        ).fetchone()
        if loan is None:
            raise DomainError(404, "LOAN_NOT_FOUND", f"Transaksi '{transaction_id}' tidak ditemukan.")

        if loan["status"] != LoanStatus.PENDING_APPROVAL.value:
            raise DomainError(
                409,
                "INVALID_STATE_TRANSITION",
                f"Transaksi '{transaction_id}' berstatus {loan['status']} dan tidak dapat disetujui.",
            )

        asset = conn.execute(
            "SELECT * FROM assets WHERE asset_id = ?;",
            (loan["asset_id"],),
        ).fetchone()
        if asset is None:
            raise DomainError(404, "ASSET_NOT_FOUND", f"Alat '{loan['asset_id']}' tidak ditemukan.")

        qty = int(loan["quantity"])
        available_stock = int(asset["available_stock"])
        if str(asset["condition"]) not in ("GOOD", "FAIR"):
            raise DomainError(
                409,
                "ASSET_UNAVAILABLE",
                f"Alat '{asset['name']}' sedang berstatus {asset['condition']}.",
            )
        if available_stock < qty:
            raise DomainError(
                409,
                "INSUFFICIENT_STOCK",
                f"Stok tersedia alat {asset['asset_id']} ({available_stock}) tidak mencukupi jumlah pinjam ({qty}).",
            )

        remaining_stock = available_stock - qty
        ts_approve = now_iso()
        corr_id = correlation_id or loan["correlation_id"]
        next_version = int(loan["aggregate_version"]) + 1

        conn.execute(
            "UPDATE assets SET available_stock = ?, updated_at = ? WHERE asset_id = ?;",
            (remaining_stock, ts_approve, asset["asset_id"]),
        )

        conn.execute(
            """
            UPDATE loans
            SET status = ?, aggregate_version = ?, operator_id = ?, operator_name = ?, notes = ?, updated_at = ?
            WHERE transaction_id = ?;
            """,
            (
                LoanStatus.APPROVED.value,
                next_version,
                actor_id,
                actor_name,
                req.notes or loan["notes"],
                ts_approve,
                transaction_id,
            ),
        )

        approve_reason = req.notes or "Peminjaman disetujui operator dan stok alat telah direservasi."
        approve_event = build_loan_status_changed_event(
            correlation_id=corr_id,
            transaction_id=transaction_id,
            occurred_at=ts_approve,
            aggregate_version=next_version,
            loan_id=loan["loan_id"],
            previous_status=LoanStatus.PENDING_APPROVAL.value,
            new_status=LoanStatus.APPROVED.value,
            borrower_id=loan["borrower_id"],
            borrower_nim=loan["borrower_nim"],
            borrower_name=loan["borrower_name"],
            asset_id=asset["asset_id"],
            asset_code=asset["code"],
            asset_name=asset["name"],
            quantity=qty,
            unit=asset["unit"],
            available_stock_remaining=remaining_stock,
            location=asset["location"],
            actor_type="OPERATOR",
            actor_id=actor_id,
            actor_name=actor_name,
            due_at=loan["due_at"],
            reason=approve_reason,
        )
        _insert_outbox_event(conn, approve_event)

        final_status = LoanStatus.APPROVED
        final_version = next_version
        final_ts = ts_approve
        response_message = "Peminjaman disetujui dan stok berhasil dikurangi."

        if req.handover_immediately:
            ts_handover = now_iso()
            final_version = next_version + 1
            final_status = LoanStatus.HANDED_OVER
            final_ts = ts_handover
            conn.execute(
                """
                UPDATE loans
                SET status = ?, aggregate_version = ?, updated_at = ?
                WHERE transaction_id = ?;
                """,
                (LoanStatus.HANDED_OVER.value, final_version, ts_handover, transaction_id),
            )
            handover_event = build_loan_status_changed_event(
                correlation_id=corr_id,
                transaction_id=transaction_id,
                occurred_at=ts_handover,
                aggregate_version=final_version,
                loan_id=loan["loan_id"],
                previous_status=LoanStatus.APPROVED.value,
                new_status=LoanStatus.HANDED_OVER.value,
                borrower_id=loan["borrower_id"],
                borrower_nim=loan["borrower_nim"],
                borrower_name=loan["borrower_name"],
                asset_id=asset["asset_id"],
                asset_code=asset["code"],
                asset_name=asset["name"],
                quantity=qty,
                unit=asset["unit"],
                available_stock_remaining=remaining_stock,
                location=asset["location"],
                actor_type="OPERATOR",
                actor_id=actor_id,
                actor_name=actor_name,
                due_at=loan["due_at"],
                reason="Peminjaman disetujui dan alat langsung diserahkan kepada peminjam.",
            )
            _insert_outbox_event(conn, handover_event)
            response_message = "Peminjaman disetujui, stok dikurangi, dan alat langsung diserahkan."

        response = OperatorLoanActionResponse(
            transaction_id=transaction_id,
            asset_id=asset["asset_id"],
            quantity=qty,
            status=final_status,
            aggregate_version=final_version,
            available_stock_remaining=remaining_stock,
            operator_id=actor_id,
            correlation_id=corr_id,
            occurred_at=final_ts,
            message=response_message,
        )
        _save_idempotency(conn, composite_key, endpoint_name, response)
        return response


def handover_loan_by_operator(
    db_path: str,
    *,
    transaction_id: str,
    req: OperatorHandoverLoanRequest,
    operator: OperatorProfile,
    correlation_id: Optional[str] = None,
    idempotency_key: Optional[str] = None,
) -> OperatorLoanActionResponse:
    """Mencatat penyerahan fisik alat oleh operator untuk pinjaman berstatus APPROVED."""
    if not req.borrower_identity_verified:
        raise DomainError(
            400,
            "IDENTITY_NOT_VERIFIED",
            "Identitas peminjam wajib diverifikasi (borrower_identity_verified=true) sebelum penyerahan alat.",
        )

    endpoint_name = f"handover:{transaction_id}"
    composite_key = f"{endpoint_name}:{idempotency_key}" if idempotency_key else None
    actor_id = req.operator_id or operator.operator_id
    actor_name = req.operator_name or operator.name

    with write_transaction(db_path) as conn:
        cached = _check_idempotency(conn, composite_key)
        if cached is not None:
            return cached

        loan = conn.execute(
            "SELECT * FROM loans WHERE transaction_id = ?;",
            (transaction_id,),
        ).fetchone()
        if loan is None:
            raise DomainError(404, "LOAN_NOT_FOUND", f"Transaksi '{transaction_id}' tidak ditemukan.")

        if loan["status"] != LoanStatus.APPROVED.value:
            raise DomainError(
                409,
                "INVALID_STATE_TRANSITION",
                f"Transaksi '{transaction_id}' berstatus {loan['status']}; hanya pinjaman APPROVED yang dapat diserahkan.",
            )

        asset = conn.execute(
            "SELECT * FROM assets WHERE asset_id = ?;",
            (loan["asset_id"],),
        ).fetchone()
        remaining_stock = int(asset["available_stock"]) if asset is not None else 0
        location = asset["location"] if asset is not None else loan["lab_location"]

        ts = now_iso()
        corr_id = correlation_id or loan["correlation_id"]
        next_version = int(loan["aggregate_version"]) + 1

        conn.execute(
            """
            UPDATE loans
            SET status = ?, aggregate_version = ?, operator_id = ?, operator_name = ?, notes = ?, updated_at = ?
            WHERE transaction_id = ?;
            """,
            (
                LoanStatus.HANDED_OVER.value,
                next_version,
                actor_id,
                actor_name,
                req.notes or loan["notes"],
                ts,
                transaction_id,
            ),
        )

        event_payload = build_loan_status_changed_event(
            correlation_id=corr_id,
            transaction_id=transaction_id,
            occurred_at=ts,
            aggregate_version=next_version,
            loan_id=loan["loan_id"],
            previous_status=LoanStatus.APPROVED.value,
            new_status=LoanStatus.HANDED_OVER.value,
            borrower_id=loan["borrower_id"],
            borrower_nim=loan["borrower_nim"],
            borrower_name=loan["borrower_name"],
            asset_id=loan["asset_id"],
            asset_code=loan["asset_code"],
            asset_name=loan["asset_name"],
            quantity=int(loan["quantity"]),
            unit=loan["unit"],
            available_stock_remaining=remaining_stock,
            location=location,
            actor_type="OPERATOR",
            actor_id=actor_id,
            actor_name=actor_name,
            due_at=loan["due_at"],
            reason=req.notes or "Alat lab telah diserahkan secara fisik kepada peminjam.",
        )
        _insert_outbox_event(conn, event_payload)

        response = OperatorLoanActionResponse(
            transaction_id=transaction_id,
            asset_id=loan["asset_id"],
            quantity=int(loan["quantity"]),
            status=LoanStatus.HANDED_OVER,
            aggregate_version=next_version,
            available_stock_remaining=remaining_stock,
            operator_id=actor_id,
            correlation_id=corr_id,
            occurred_at=ts,
            message="Alat lab telah diserahkan kepada peminjam.",
        )
        _save_idempotency(conn, composite_key, endpoint_name, response)
        return response


def reject_loan_by_operator(
    db_path: str,
    *,
    transaction_id: str,
    req: OperatorRejectLoanRequest,
    operator: OperatorProfile,
    correlation_id: Optional[str] = None,
    idempotency_key: Optional[str] = None,
) -> OperatorLoanActionResponse:
    """Menolak permohonan pinjaman (dan memulihkan stok jika sebelumnya sudah APPROVED)."""
    endpoint_name = f"reject:{transaction_id}"
    composite_key = f"{endpoint_name}:{idempotency_key}" if idempotency_key else None
    actor_id = req.operator_id or operator.operator_id
    actor_name = req.operator_name or operator.name
    reject_reason = req.reason or req.notes or "Permohonan peminjaman ditolak oleh operator lab."

    with write_transaction(db_path) as conn:
        cached = _check_idempotency(conn, composite_key)
        if cached is not None:
            return cached

        loan = conn.execute(
            "SELECT * FROM loans WHERE transaction_id = ?;",
            (transaction_id,),
        ).fetchone()
        if loan is None:
            raise DomainError(404, "LOAN_NOT_FOUND", f"Transaksi '{transaction_id}' tidak ditemukan.")

        previous_status = str(loan["status"])
        if previous_status not in (
            LoanStatus.PENDING_APPROVAL.value,
            LoanStatus.APPROVED.value,
        ):
            raise DomainError(
                409,
                "INVALID_STATE_TRANSITION",
                f"Transaksi '{transaction_id}' berstatus {previous_status} dan tidak dapat ditolak.",
            )

        asset = conn.execute(
            "SELECT * FROM assets WHERE asset_id = ?;",
            (loan["asset_id"],),
        ).fetchone()
        ts = now_iso()
        qty = int(loan["quantity"])

        if asset is not None:
            remaining_stock = int(asset["available_stock"])
            if previous_status == LoanStatus.APPROVED.value:
                remaining_stock = min(int(asset["total_stock"]), remaining_stock + qty)
                conn.execute(
                    "UPDATE assets SET available_stock = ?, updated_at = ? WHERE asset_id = ?;",
                    (remaining_stock, ts, asset["asset_id"]),
                )
            location = asset["location"]
        else:
            remaining_stock = 0
            location = loan["lab_location"]

        corr_id = correlation_id or loan["correlation_id"]
        next_version = int(loan["aggregate_version"]) + 1

        conn.execute(
            """
            UPDATE loans
            SET status = ?, aggregate_version = ?, operator_id = ?, operator_name = ?, notes = ?, updated_at = ?
            WHERE transaction_id = ?;
            """,
            (
                LoanStatus.REJECTED.value,
                next_version,
                actor_id,
                actor_name,
                reject_reason,
                ts,
                transaction_id,
            ),
        )

        event_payload = build_loan_status_changed_event(
            correlation_id=corr_id,
            transaction_id=transaction_id,
            occurred_at=ts,
            aggregate_version=next_version,
            loan_id=loan["loan_id"],
            previous_status=previous_status,
            new_status=LoanStatus.REJECTED.value,
            borrower_id=loan["borrower_id"],
            borrower_nim=loan["borrower_nim"],
            borrower_name=loan["borrower_name"],
            asset_id=loan["asset_id"],
            asset_code=loan["asset_code"],
            asset_name=loan["asset_name"],
            quantity=qty,
            unit=loan["unit"],
            available_stock_remaining=remaining_stock,
            location=location,
            actor_type="OPERATOR",
            actor_id=actor_id,
            actor_name=actor_name,
            due_at=loan["due_at"],
            reason=reject_reason,
        )
        _insert_outbox_event(conn, event_payload)

        response = OperatorLoanActionResponse(
            transaction_id=transaction_id,
            asset_id=loan["asset_id"],
            quantity=qty,
            status=LoanStatus.REJECTED,
            aggregate_version=next_version,
            available_stock_remaining=remaining_stock,
            operator_id=actor_id,
            correlation_id=corr_id,
            occurred_at=ts,
            message="Permohonan peminjaman ditolak oleh operator.",
        )
        _save_idempotency(conn, composite_key, endpoint_name, response)
        return response
