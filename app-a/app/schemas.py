"""Skema Pydantic untuk REST API Aplikasi A, Auth Mahasiswa, dan Timeline."""

from __future__ import annotations

from typing import Optional

from pydantic import BaseModel, Field


class LoginRequest(BaseModel):
    username: str = Field(..., min_length=1)
    password: str = Field(..., min_length=1)


class StudentProfile(BaseModel):
    borrower_id: str
    username: str
    nim: str
    name: str
    email: Optional[str] = None
    study_program: Optional[str] = None
    role: str = "MAHASISWA_A"


class LoginResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"
    expires_at: str
    student: StudentProfile


class CreateLoanRequest(BaseModel):
    asset_id: str = Field(..., min_length=1)
    asset_code: Optional[str] = None
    asset_name: Optional[str] = None
    quantity: int = Field(..., ge=1, le=100)
    unit: str = Field(default="unit", min_length=1, max_length=32)
    loan_purpose: str = Field(..., min_length=3, max_length=500)
    lab_location: Optional[str] = Field(default=None, max_length=200)
    planned_pickup_at: Optional[str] = None
    due_at: Optional[str] = None
    notes: Optional[str] = Field(default=None, max_length=500)


class CreateLoanAcceptedResponse(BaseModel):
    transaction_id: str
    loan_id: str
    correlation_id: str
    message_id: str
    status: str
    asset_id: str
    asset_name: str
    quantity: int
    available_stock_snapshot: int
    occurred_at: str
    message: str


class TimelineEntry(BaseModel):
    id: int
    event_id: Optional[str] = None
    status: str
    aggregate_version: int
    occurred_at: str
    actor_name: Optional[str] = None
    note: Optional[str] = None
    created_at: str


class LoanDetailResponse(BaseModel):
    transaction_id: str
    loan_id: str
    correlation_id: str
    borrower_id: str
    borrower_nim: str
    borrower_name: str
    borrower_email: Optional[str] = None
    study_program: Optional[str] = None
    asset_id: str
    asset_code: Optional[str] = None
    asset_name: str
    quantity: int
    unit: str
    loan_purpose: str
    lab_location: Optional[str] = None
    planned_pickup_at: Optional[str] = None
    due_at: Optional[str] = None
    notes: Optional[str] = None
    status: str
    last_aggregate_version: int
    created_at: str
    updated_at: str
    timeline: list[TimelineEntry]


class LoanListResponse(BaseModel):
    total: int
    limit: int
    offset: int
    items: list[LoanDetailResponse]


class ErrorResponse(BaseModel):
    error_code: str
    message: str
    correlation_id: Optional[str] = None
    occurred_at: str
