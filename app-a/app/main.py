"""Entrypoint FastAPI Aplikasi A (Peminjaman Alat Lab) — REST API, gRPC Client, RabbitMQ Outbox, dan Kafka Consumer."""

from __future__ import annotations

import asyncio
import logging
import os
from contextlib import asynccontextmanager
from typing import Optional

import httpx
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from .auth import authenticate_student, require_student
from .config import now_iso, settings
from .db import check_db_health, init_db
from .grpc_client import GrpcIntegrationError, check_asset_availability_grpc
from .kafka_consumer import KafkaStatusConsumer
from .rabbit_outbox import RabbitOutboxDispatcher
from .schemas import (
    CreateLoanAcceptedResponse,
    CreateLoanRequest,
    LoanDetailResponse,
    LoanListResponse,
    LoginRequest,
    LoginResponse,
    StudentProfile,
)
from .services import (
    DomainError,
    create_loan_request,
    get_loan_detail,
    list_loans,
)

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("app_a.main")


class AppRuntime:
    def __init__(self) -> None:
        self.rabbit_outbox = RabbitOutboxDispatcher(settings.db_path)
        self.kafka_consumer = KafkaStatusConsumer(settings.db_path)


runtime = AppRuntime()


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Menginisialisasi database SQLite di %s", settings.db_path)
    init_db(settings.db_path)
    await runtime.rabbit_outbox.start()
    await runtime.kafka_consumer.start()
    try:
        yield
    finally:
        logger.info("Mematikan layanan Aplikasi A...")
        await runtime.kafka_consumer.stop()
        await runtime.rabbit_outbox.stop()


app = FastAPI(
    title="Aplikasi A — Peminjaman Alat Lab API",
    version="1.0.0",
    description="REST API Peminjaman Alat Lab, gRPC Inventory Client, RabbitMQ Outbox Dispatcher, dan Kafka Status Consumer.",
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
    payload = {
        "error_code": exc.error_code,
        "message": exc.message,
        "correlation_id": request.headers.get("X-Correlation-Id"),
        "occurred_at": now_iso(),
        **exc.extra,
    }
    return JSONResponse(status_code=exc.status_code, content=payload)


@app.exception_handler(GrpcIntegrationError)
async def grpc_error_handler(request: Request, exc: GrpcIntegrationError):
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
    """Memeriksa kesiapan API, DB, RabbitMQ outbox dispatcher, dan Kafka consumer."""
    try:
        db_info = await asyncio.to_thread(check_db_health, settings.db_path)
    except Exception as exc:
        return JSONResponse(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            content={
                "status": "unhealthy",
                "service": settings.service_name,
                "database": {"ok": False, "error": str(exc)},
                "rabbit_outbox": runtime.rabbit_outbox.status_dict(),
                "kafka_consumer": runtime.kafka_consumer.status_dict(),
                "timestamp": now_iso(),
            },
        )

    rabbit_status = runtime.rabbit_outbox.status_dict()
    kafka_status = runtime.kafka_consumer.status_dict()
    all_ready = db_info["ok"] and rabbit_status["connected"] and kafka_status["connected"]

    return {
        "status": "healthy" if all_ready else "degraded",
        "service": settings.service_name,
        "database": db_info,
        "rabbit_outbox": rabbit_status,
        "kafka_consumer": kafka_status,
        "dependencies": {
            "app_b_rest": settings.app_b_url,
            "app_b_grpc": settings.app_b_grpc_target,
        },
        "timestamp": now_iso(),
    }


@app.post("/v1/auth/login", response_model=LoginResponse, tags=["Auth"])
@app.post("/v1/student/login", response_model=LoginResponse, tags=["Auth"])
async def student_login(payload: LoginRequest):
    """Login demo sederhana peran Mahasiswa A untuk mendapatkan bearer token."""
    result = authenticate_student(payload.username, payload.password)
    if result is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail={
                "error_code": "INVALID_CREDENTIALS",
                "message": "Username atau password mahasiswa tidak valid.",
                "correlation_id": None,
                "occurred_at": now_iso(),
            },
        )
    return result


@app.get("/v1/catalog", tags=["Catalog"])
async def get_catalog(
    search: Optional[str] = Query(default=None),
    condition: Optional[str] = Query(default=None),
    location: Optional[str] = Query(default=None),
    available_only: bool = Query(default=False),
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    x_correlation_id: Optional[str] = Header(default=None),
):
    """Mengambil katalog alat lab dari Aplikasi B (`GET /v1/assets`) dengan timeout ketat."""
    params: dict[str, object] = {
        "limit": limit,
        "offset": offset,
        "available_only": str(available_only).lower(),
    }
    if search:
        params["search"] = search
    if condition:
        params["condition"] = condition
    if location:
        params["location"] = location

    headers = {}
    if x_correlation_id:
        headers["X-Correlation-Id"] = x_correlation_id

    target_url = f"{settings.app_b_url}/v1/assets"
    try:
        async with httpx.AsyncClient(timeout=settings.app_b_http_timeout_seconds) as client:
            resp = await client.get(target_url, params=params, headers=headers)
    except httpx.TimeoutException as exc:
        logger.warning("Timeout memanggil katalog Aplikasi B (%s): %s", target_url, exc)
        raise DomainError(
            504,
            "APP_B_TIMEOUT",
            f"Permintaan katalog ke Aplikasi B melewati batas waktu ({settings.app_b_http_timeout_seconds}s).",
        ) from exc
    except httpx.RequestError as exc:
        logger.warning("Gagal terhubung ke Aplikasi B (%s): %s", target_url, exc)
        raise DomainError(
            502,
            "APP_B_UNAVAILABLE",
            f"Layanan Inventaris Lab ({settings.app_b_url}) tidak dapat dijangkau.",
        ) from exc

    if resp.status_code != 200:
        logger.warning(
            "Aplikasi B mengembalikan status HTTP %s pada GET /v1/assets",
            resp.status_code,
        )
        raise DomainError(
            502,
            "APP_B_BAD_RESPONSE",
            f"Aplikasi B mengembalikan status HTTP {resp.status_code} saat mengambil katalog alat.",
            extra={"upstream_status": resp.status_code},
        )

    try:
        return resp.json()
    except ValueError as exc:
        raise DomainError(
            502,
            "APP_B_INVALID_JSON",
            "Respons katalog dari Aplikasi B bukan JSON valid.",
        ) from exc


@app.post(
    "/v1/loans",
    response_model=CreateLoanAcceptedResponse,
    status_code=status.HTTP_202_ACCEPTED,
    tags=["Loans"],
)
async def submit_loan_request(
    payload: CreateLoanRequest,
    x_correlation_id: Optional[str] = Header(default=None),
    student: StudentProfile = Depends(require_student),
):
    """
    Mengajukan peminjaman alat lab:
    1. Validasi autentikasi mahasiswa & input permintaan.
    2. Cek stok sinkron via gRPC `CheckAssetAvailability` (deadline 2 detik).
    3. Simpan `loan_requests` (`PENDING`) + `outbox_commands` (`ProcessLoan`) atomik -> HTTP 202.
    """
    available, available_stock, grpc_msg = await check_asset_availability_grpc(
        payload.asset_id,
        payload.quantity,
        timeout_seconds=settings.app_b_grpc_timeout_seconds,
    )
    if not available:
        raise DomainError(
            409,
            "ASSET_NOT_AVAILABLE",
            grpc_msg,
            extra={
                "asset_id": payload.asset_id,
                "requested_quantity": payload.quantity,
                "available_stock": available_stock,
            },
        )

    accepted = await asyncio.to_thread(
        create_loan_request,
        settings.db_path,
        req=payload,
        student=student,
        available_stock_snapshot=available_stock,
        correlation_id=x_correlation_id,
    )
    runtime.rabbit_outbox.notify()
    return accepted


@app.get("/v1/loans", response_model=LoanListResponse, tags=["Loans"])
async def get_loans(
    status_filter: Optional[str] = Query(default=None, alias="status"),
    search: Optional[str] = Query(default=None),
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
):
    """Daftar pengajuan pinjaman beserta timeline statusnya untuk di-polling UI."""
    return await asyncio.to_thread(
        list_loans,
        settings.db_path,
        status_filter=status_filter,
        search=search,
        limit=limit,
        offset=offset,
    )


@app.get("/v1/loans/{transaction_id}", response_model=LoanDetailResponse, tags=["Loans"])
async def get_loan_by_transaction_id(transaction_id: str):
    """Detail satu pengajuan pinjaman beserta timeline statusnya."""
    return await asyncio.to_thread(get_loan_detail, settings.db_path, transaction_id)
