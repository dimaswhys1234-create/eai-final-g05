"""Autentikasi demo sederhana untuk peran Operator Aplikasi B."""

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
from .schemas import LoginResponse, OperatorProfile


def _b64encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _b64decode(text: str) -> bytes:
    padding = "=" * (-len(text) % 4)
    return base64.urlsafe_b64decode(text + padding)


def _sign(payload_b64: str) -> str:
    digest = hmac.new(
        settings.operator_token_secret.encode("utf-8"),
        payload_b64.encode("ascii"),
        hashlib.sha256,
    ).digest()
    return _b64encode(digest)


def authenticate_operator(username: str, password: str) -> Optional[LoginResponse]:
    """Memvalidasi kredensial operator demo dan menghasilkan bearer token HMAC."""
    user_ok = hmac.compare_digest(username, settings.operator_username)
    pass_ok = hmac.compare_digest(password, settings.operator_password)
    if not (user_ok and pass_ok):
        return None

    exp_ts = int(time.time()) + settings.operator_token_ttl_seconds
    expires_at = datetime.fromtimestamp(exp_ts, tz=WIB).isoformat(timespec="seconds")
    payload = {
        "sub": settings.operator_username,
        "operator_id": settings.operator_id,
        "name": settings.operator_name,
        "role": "OPERATOR_B",
        "exp": exp_ts,
    }
    payload_b64 = _b64encode(json.dumps(payload, separators=(",", ":")).encode("utf-8"))
    signature = _sign(payload_b64)
    token = f"{payload_b64}.{signature}"
    return LoginResponse(
        access_token=token,
        token_type="bearer",
        expires_at=expires_at,
        operator=OperatorProfile(
            operator_id=settings.operator_id,
            username=settings.operator_username,
            name=settings.operator_name,
            role="OPERATOR_B",
        ),
    )


def verify_operator_token(token: str) -> OperatorProfile:
    """Memverifikasi tanda tangan dan masa berlaku token operator."""
    try:
        payload_b64, signature = token.split(".", 1)
    except ValueError as exc:
        raise ValueError("Format token operator tidak valid.") from exc

    expected_sig = _sign(payload_b64)
    if not hmac.compare_digest(signature, expected_sig):
        raise ValueError("Signature token operator tidak valid.")

    try:
        payload = json.loads(_b64decode(payload_b64).decode("utf-8"))
    except Exception as exc:
        raise ValueError("Payload token operator tidak dapat dibaca.") from exc

    if int(payload.get("exp", 0)) < int(time.time()):
        raise ValueError("Token operator telah kedaluwarsa.")

    return OperatorProfile(
        operator_id=str(payload.get("operator_id") or settings.operator_id),
        username=str(payload.get("sub") or settings.operator_username),
        name=str(payload.get("name") or settings.operator_name),
        role=str(payload.get("role") or "OPERATOR_B"),
    )


def require_operator(
    authorization: Optional[str] = Header(default=None),
    x_operator_token: Optional[str] = Header(default=None),
    x_correlation_id: Optional[str] = Header(default=None),
) -> OperatorProfile:
    """FastAPI dependency yang melindungi endpoint operator Aplikasi B."""
    raw_token: Optional[str] = None
    if authorization:
        parts = authorization.strip().split(" ", 1)
        if len(parts) == 2 and parts[0].lower() == "bearer":
            raw_token = parts[1].strip()
    if not raw_token and x_operator_token:
        raw_token = x_operator_token.strip()

    if not raw_token:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail={
                "error_code": "UNAUTHORIZED",
                "message": "Token operator diperlukan pada header Authorization Bearer atau X-Operator-Token.",
                "correlation_id": x_correlation_id,
                "occurred_at": now_iso(),
            },
        )

    try:
        return verify_operator_token(raw_token)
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
