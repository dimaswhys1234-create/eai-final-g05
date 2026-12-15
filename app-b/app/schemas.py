"""Skema Pydantic untuk REST API, autentikasi operator, dan kontrak pesan."""

from __future__ import annotations

from enum import Enum
from typing import Any, Optional

from pydantic import BaseModel, Field


class AssetCondition(str, Enum):
    GOOD = "GOOD"
    FAIR = "FAIR"
    MAINTENANCE = "MAINTENANCE"
    DAMAGED = "DAMAGED"


class LoanStatus(str, Enum):
    PENDING_APPROVAL = "PENDING_APPROVAL"
    APPROVED = "APPROVED"
    HANDED_OVER = "HANDED_OVER"
    REJECTED = "REJECTED"
    RETURNED = "RETURNED"
    FAILED = "FAILED"


class AssetItem(BaseModel):
    asset_id: str
    code: str
    name: str
    category: str
    total_stock: int
    available_stock: int
    unit: str
    condition: AssetCondition
    location: str
    updated_at: str


class AssetListResponse(BaseModel):
    total: int
    limit: int
    offset: int
    items: list[AssetItem]


class LoginRequest(BaseModel):
    username: str = Field(..., min_length=1)
    password: str = Field(..., min_length=1)


class OperatorProfile(BaseModel):
    operator_id: str
    username: str
    name: str
    role: str = "OPERATOR_B"


class LoginResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"
    expires_at: str
    operator: OperatorProfile


class OperatorApproveLoanRequest(BaseModel):
    operator_id: Optional[str] = None
    operator_name: Optional[str] = None
    decision: str = Field(default="APPROVED", pattern="^(APPROVED|REJECTED)$")
    handover_immediately: bool = False
    notes: Optional[str] = Field(default=None, max_length=500)


class OperatorHandoverLoanRequest(BaseModel):
    operator_id: Optional[str] = None
    operator_name: Optional[str] = None
    condition_at_handover: Optional[AssetCondition] = AssetCondition.GOOD
    borrower_identity_verified: bool
    notes: Optional[str] = Field(default=None, max_length=500)


class OperatorRejectLoanRequest(BaseModel):
    operator_id: Optional[str] = None
    operator_name: Optional[str] = None
    reason: Optional[str] = Field(default=None, max_length=500)
    notes: Optional[str] = Field(default=None, max_length=500)


class OperatorLoanActionResponse(BaseModel):
    transaction_id: str
    asset_id: str
    quantity: int
    status: LoanStatus
    aggregate_version: int
    available_stock_remaining: int
    operator_id: str
    correlation_id: str
    occurred_at: str
    message: str


class LoanRecord(BaseModel):
    transaction_id: str
    loan_id: str
    asset_id: str
    asset_code: str
    asset_name: str
    quantity: int
    unit: str
    borrower_id: str
    borrower_nim: str
    borrower_name: str
    borrower_email: Optional[str] = None
    study_program: Optional[str] = None
    loan_purpose: Optional[str] = None
    lab_location: Optional[str] = None
    requested_at: Optional[str] = None
    planned_pickup_at: Optional[str] = None
    due_at: Optional[str] = None
    status: LoanStatus
    aggregate_version: int
    correlation_id: str
    operator_id: Optional[str] = None
    operator_name: Optional[str] = None
    notes: Optional[str] = None
    created_at: str
    updated_at: str


class StockSummary(BaseModel):
    total_asset_types: int
    total_stock_units: int
    total_available_units: int
    low_stock_assets: int
    loans_by_status: dict[str, int]
    pending_outbox_events: int
    worker_paused: bool


class OperatorLoansResponse(BaseModel):
    total: int
    summary: StockSummary
    items: list[LoanRecord]


class WorkerControlResponse(BaseModel):
    paused: bool
    status: str
    connected: bool
    message: str
    updated_at: str


class ErrorResponse(BaseModel):
    error_code: str
    message: str
    correlation_id: Optional[str] = None
    occurred_at: str


# --- Skema Validasi Command RabbitMQ `ProcessLoan` ---


class BorrowerPayload(BaseModel):
    borrower_id: str = Field(..., min_length=1)
    nim: str = Field(..., min_length=1)
    name: str = Field(..., min_length=1)
    email: Optional[str] = None
    study_program: Optional[str] = None


class LoanItemPayload(BaseModel):
    asset_id: str = Field(..., min_length=1)
    asset_code: Optional[str] = None
    asset_name: Optional[str] = None
    quantity: int = Field(..., ge=1)
    unit: Optional[str] = "unit"


class ProcessLoanData(BaseModel):
    loan_id: str = Field(..., min_length=1)
    borrower: BorrowerPayload
    item: LoanItemPayload
    loan_purpose: Optional[str] = None
    lab_location: Optional[str] = None
    requested_at: Optional[str] = None
    planned_pickup_at: Optional[str] = None
    due_at: Optional[str] = None
    requested_status: Optional[str] = "PENDING_APPROVAL"
    notes: Optional[str] = None


class ProcessLoanCommand(BaseModel):
    message_id: str = Field(..., min_length=1)
    command_type: str = Field(..., pattern="^ProcessLoan$")
    schema_version: str = Field(..., min_length=1)
    correlation_id: str = Field(..., min_length=1)
    transaction_id: str = Field(..., min_length=1)
    occurred_at: str = Field(..., min_length=1)
    aggregate_version: int = Field(..., ge=1)
    data: ProcessLoanData
    extra: Optional[dict[str, Any]] = None
