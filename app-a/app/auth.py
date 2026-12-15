"""Autentikasi demo sederhana untuk peran Mahasiswa Aplikasi A."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import time
from datetime import datetime
from typing import Optional

from fastapi import Header, HTTPException, status

from .config import WIB, now_iso, settings
from .schemas import LoginResponse, StudentProfile


def _b64encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _b64decode(text: str) -> bytes:
    padding = "=" * (-len(text) % 4)
    return base64.urlsafe_b64decode(text + padding)


def _sign(payload_b64: str) -> str:
    digest = hmac.new(
        settings.student_token_secret.encode("utf-8"),
        payload_b64.encode("ascii"),
        hashlib.sha256,
    ).digest()
    return _b64encode(digest)


def authenticate_student(username: str, password: str) -> Optional[LoginResponse]:
    """Memvalidasi kredensial mahasiswa demo dan menghasilkan bearer token HMAC."""
    user_ok = hmac.compare_digest(username, settings.student_username)
    pass_ok = hmac.compare_digest(password, settings.student_password)
    if not (user_ok and pass_ok):
        return None

    exp_ts = int(time.time()) + settings.student_token_ttl_seconds
    expires_at = datetime.fromtimestamp(exp_ts, tz=WIB).isoformat(timespec="seconds")
    payload = {
        "sub": settings.student_username,
        "borrower_id": settings.student_borrower_id,
        "nim": settings.student_nim,
        "name": settings.student_name,
        "email": settings.student_email,
        "study_program": settings.student_study_program,
        "role": "MAHASISWA_A",
        "exp": exp_ts,
    }
    payload_b64 = _b64encode(json.dumps(payload, separators=(",", ":")).encode("utf-8"))
    token = f"{payload_b64}.{_sign(payload_b64)}"

    return LoginResponse(
        access_token=token,
        token_type="bearer",
        expires_at=expires_at,
        student=StudentProfile(
            borrower_id=settings.student_borrower_id,
            username=settings.student_username,
            nim=settings.student_nim,
            name=settings.student_name,
            email=settings.student_email,
            study_program=settings.student_study_program,
            role="MAHASISWA_A",
        ),
    )


def verify_student_token(token: str) -> StudentProfile:
    """Memverifikasi tanda tangan dan masa berlaku token mahasiswa."""
    try:
        payload_b64, signature = token.split(".", 1)
    except ValueError as exc:
        raise ValueError("Format token mahasiswa tidak valid.") from exc

    if not hmac.compare_digest(signature, _sign(payload_b64)):
        raise ValueError("Signature token mahasiswa tidak valid.")

    try:
        payload = json.loads(_b64decode(payload_b64).decode("utf-8"))
    except Exception as exc:
        raise ValueError("Payload token mahasiswa tidak dapat dibaca.") from exc

    if int(payload.get("exp", 0)) < int(time.time()):
        raise ValueError("Token mahasiswa telah kedaluwarsa.")

    return StudentProfile(
        borrower_id=str(payload.get("borrower_id") or settings.student_borrower_id),
        username=str(payload.get("sub") or settings.student_username),
        nim=str(payload.get("nim") or settings.student_nim),
        name=str(payload.get("name") or settings.student_name),
        email=payload.get("email"),
        study_program=payload.get("study_program"),
        role=str(payload.get("role") or "MAHASISWA_A"),
    )


def require_student(
    authorization: Optional[str] = Header(default=None),
    x_student_token: Optional[str] = Header(default=None),
    x_correlation_id: Optional[str] = Header(default=None),
) -> StudentProfile:
    """FastAPI dependency agar pengguna tanpa login tidak bisa mengajukan pinjaman."""
    raw_token: Optional[str] = None
    if authorization:
        parts = authorization.strip().split(" ", 1)
        if len(parts) == 2 and parts[0].lower() == "bearer":
            raw_token = parts[1].strip()
    if not raw_token and x_student_token:
        raw_token = x_student_token.strip()

    if not raw_token:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail={
                "error_code": "UNAUTHORIZED",
                "message": "Login mahasiswa diperlukan untuk mengajukan peminjaman (header Authorization Bearer atau X-Student-Token).",
                "correlation_id": x_correlation_id,
                "occurred_at": now_iso(),
            },
        )

    try:
        return verify_student_token(raw_token)
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail={
                "error_code": "INVALID_TOKEN",
                "message": str(exc),
                "correlation_id": x_correlation_id,
                "occurred_at": now_iso(),
            },
        ) from exc
