"""Entrypoint FastAPI Aplikasi B (Inventaris Lab) — REST API, gRPC, RabbitMQ Worker, dan Kafka Outbox."""

from __future__ import annotations

import asyncio
import logging
import os
from contextlib import asynccontextmanager
from typing import Optional

from fastapi import Body, Depends, FastAPI, Header, HTTPException, Query, Request, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from .auth import authenticate_operator, require_operator
from .config import now_iso, settings
from .db import check_db_health, init_db
from .grpc_server import GrpcServerRunner
from .kafka_dispatcher import KafkaOutboxDispatcher
from .rabbit_worker import RabbitCommandWorker
from .schemas import (
    AssetCondition,
    AssetListResponse,
    LoanStatus,
    LoginRequest,
    LoginResponse,
    OperatorApproveLoanRequest,
    OperatorHandoverLoanRequest,
    OperatorLoanActionResponse,
    OperatorLoansResponse,
    OperatorProfile,
    OperatorRejectLoanRequest,
    WorkerControlResponse,
)
from .services import (
    DomainError,
    approve_loan_by_operator,
    handover_loan_by_operator,
    list_assets,
    list_operator_loans,
    reject_loan_by_operator,
)

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("app_b.main")


class AppRuntime:
    def __init__(self) -> None:
        self.kafka_dispatcher = KafkaOutboxDispatcher(settings.db_path)
        self.rabbit_worker = RabbitCommandWorker(
            settings.db_path,
            on_outbox_created=self.kafka_dispatcher.notify,
        )
        self.grpc_server = GrpcServerRunner(settings.db_path, settings.grpc_port)


runtime = AppRuntime()


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Menginisialisasi database SQLite di %s", settings.db_path)
    init_db(settings.db_path)
    await runtime.grpc_server.start()
    await runtime.kafka_dispatcher.start()
    await runtime.rabbit_worker.start()
    try:
        yield
    finally:
        logger.info("Mematikan layanan Aplikasi B...")
        await runtime.rabbit_worker.stop()
        await runtime.kafka_dispatcher.stop()
        await runtime.grpc_server.stop()


app = FastAPI(
    title="Aplikasi B — Inventaris Lab API",
    version="1.0.0",
    description="REST API, gRPC InventoryService, RabbitMQ Command Worker, dan Kafka Outbox Dispatcher.",
    lifespan=lifespan,
)

_cors_origins_env = os.getenv(
    "CORS_ORIGINS",
    "http://localhost:3000,http://localhost:3001,http://127.0.0.1:3000,http://127.0.0.1:3001",
)
app.add_middleware(
    CORSMiddleware,
    allow_origins=[o.strip() for o in _cors_origins_env.split(",") if o.strip()],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.exception_handler(DomainError)
async def domain_error_handler(request: Request, exc: DomainError):
    return JSONResponse(
        status_code=exc.status_code,
        content={
            "error_code": exc.error_code,
            "message": exc.message,
            "correlation_id": request.headers.get("X-Correlation-Id"),
            "occurred_at": now_iso(),
        },
    )


@app.exception_handler(HTTPException)
async def http_exception_handler(request: Request, exc: HTTPException):
    if isinstance(exc.detail, dict) and "error_code" in exc.detail:
        return JSONResponse(status_code=exc.status_code, content=exc.detail)
    return JSONResponse(
        status_code=exc.status_code,
        content={
            "error_code": "HTTP_ERROR",
            "message": str(exc.detail),
            "correlation_id": request.headers.get("X-Correlation-Id"),
            "occurred_at": now_iso(),
        },
    )


@app.get("/health", tags=["Health"])
async def health_check():
    """Memeriksa kesiapan REST API, SQLite DB, gRPC server, RabbitMQ worker, dan Kafka dispatcher."""
    try:
        db_info = await asyncio.to_thread(check_db_health, settings.db_path)
    except Exception as exc:
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={
                "status": "unhealthy",
                "service": settings.service_name,
                "database": {"ok": False, "error": str(exc)},
                "grpc": runtime.grpc_server.status_dict(),
                "rabbitmq_worker": runtime.rabbit_worker.status_dict(),
                "kafka_dispatcher": runtime.kafka_dispatcher.status_dict(),
                "timestamp": now_iso(),
            },
        )

    rabbit_status = runtime.rabbit_worker.status_dict()
    kafka_status = runtime.kafka_dispatcher.status_dict()
    grpc_status = runtime.grpc_server.status_dict()

    all_ready = (
        db_info["ok"]
        and grpc_status["serving"]
        and rabbit_status["connected"]
        and kafka_status["connected"]
    )
    overall = "healthy" if all_ready else "degraded"
    return {
        "status": overall,
        "service": settings.service_name,
        "database": db_info,
        "grpc": grpc_status,
        "rabbitmq_worker": rabbit_status,
        "kafka_dispatcher": kafka_status,
        "timestamp": now_iso(),
    }


@app.get("/v1/assets", response_model=AssetListResponse, tags=["Assets"])
async def get_assets(
    search: Optional[str] = Query(default=None),
    condition: Optional[AssetCondition] = Query(default=None),
    location: Optional[str] = Query(default=None),
    available_only: bool = Query(default=False),
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
):
    """Mengembalikan daftar alat lab beserta stok tersedia, kondisi, dan lokasi."""
    return await asyncio.to_thread(
        list_assets,
        settings.db_path,
        search=search,
        condition=condition,
        location=location,
        available_only=available_only,
        limit=limit,
        offset=offset,
    )


@app.post("/v1/auth/login", response_model=LoginResponse, tags=["Auth"])
@app.post("/v1/operator/login", response_model=LoginResponse, tags=["Auth"])
async def operator_login(payload: LoginRequest):
    """Login sederhana peran Operator B untuk memperoleh bearer token demo."""
    result = authenticate_operator(payload.username, payload.password)
    if result is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail={
                "error_code": "INVALID_CREDENTIALS",
                "message": "Username atau password operator tidak valid.",
                "correlation_id": None,
                "occurred_at": now_iso(),
            },
        )
    return result


@app.get("/v1/operator/loans", response_model=OperatorLoansResponse, tags=["Operator Loans"])
async def get_operator_loans(
    status_filter: Optional[LoanStatus] = Query(default=None, alias="status"),
    search: Optional[str] = Query(default=None),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    operator: OperatorProfile = Depends(require_operator),
):
    """Antrean permintaan peminjaman dan ringkasan stok untuk Operator B."""
    return await asyncio.to_thread(
        list_operator_loans,
        settings.db_path,
        status_filter=status_filter,
        search=search,
        limit=limit,
        offset=offset,
        worker_paused=runtime.rabbit_worker.paused,
    )


@app.post(
    "/v1/operator/loans/{transaction_id}/approve",
    response_model=OperatorLoanActionResponse,
    tags=["Operator Loans"],
)
async def operator_approve_loan(
    transaction_id: str,
    payload: OperatorApproveLoanRequest,
    x_correlation_id: Optional[str] = Header(default=None),
    idempotency_key: Optional[str] = Header(default=None),
    operator: OperatorProfile = Depends(require_operator),
):
    """Menyetujui peminjaman alat lab, mengurangi stok dalam transaksi, dan membuat outbox event."""
    result = await asyncio.to_thread(
        approve_loan_by_operator,
        settings.db_path,
        transaction_id=transaction_id,
        req=payload,
        operator=operator,
        correlation_id=x_correlation_id,
        idempotency_key=idempotency_key,
    )
    runtime.kafka_dispatcher.notify()
    return result


@app.post(
    "/v1/operator/loans/{transaction_id}/handover",
    response_model=OperatorLoanActionResponse,
    tags=["Operator Loans"],
)
async def operator_handover_loan(
    transaction_id: str,
    payload: OperatorHandoverLoanRequest,
    x_correlation_id: Optional[str] = Header(default=None),
    idempotency_key: Optional[str] = Header(default=None),
    operator: OperatorProfile = Depends(require_operator),
):
    """Menyerahkan fisik alat lab kepada peminjam dan membuat outbox event."""
    result = await asyncio.to_thread(
        handover_loan_by_operator,
        settings.db_path,
        transaction_id=transaction_id,
        req=payload,
        operator=operator,
        correlation_id=x_correlation_id,
        idempotency_key=idempotency_key,
    )
    runtime.kafka_dispatcher.notify()
    return result


@app.post(
    "/v1/operator/loans/{transaction_id}/reject",
    response_model=OperatorLoanActionResponse,
    tags=["Operator Loans"],
)
async def operator_reject_loan(
    transaction_id: str,
    payload: Optional[OperatorRejectLoanRequest] = Body(default=None),
    x_correlation_id: Optional[str] = Header(default=None),
    idempotency_key: Optional[str] = Header(default=None),
    operator: OperatorProfile = Depends(require_operator),
):
    """Menolak peminjaman alat lab dan membuat outbox event."""
    req = payload or OperatorRejectLoanRequest()
    result = await asyncio.to_thread(
        reject_loan_by_operator,
        settings.db_path,
        transaction_id=transaction_id,
        req=req,
        operator=operator,
        correlation_id=x_correlation_id,
        idempotency_key=idempotency_key,
    )
    runtime.kafka_dispatcher.notify()
    return result


@app.post(
    "/v1/operator/worker/pause",
    response_model=WorkerControlResponse,
    tags=["Operator Worker"],
)
async def pause_rabbit_worker(operator: OperatorProfile = Depends(require_operator)):
    """Menjeda consumer RabbitMQ tanpa menghentikan REST API ataupun gRPC server."""
    return await runtime.rabbit_worker.pause()


@app.post(
    "/v1/operator/worker/resume",
    response_model=WorkerControlResponse,
    tags=["Operator Worker"],
)
async def resume_rabbit_worker(operator: OperatorProfile = Depends(require_operator)):
    """Melanjutkan consumer RabbitMQ agar kembali memproses pesan di loan.commands.queue."""
    return await runtime.rabbit_worker.resume()
