"""Klien gRPC async untuk memanggil InventoryService.CheckAssetAvailability di Aplikasi B."""

from __future__ import annotations

import logging
import sys
from pathlib import Path

import grpc

from .config import settings

logger = logging.getLogger("app_a.grpc_client")

_GENERATED_DIR = Path(__file__).resolve().parent / "generated"


def _ensure_proto_compiled() -> tuple[object, object]:
    """Memastikan stub protobuf tersedia; mengompilasi contracts/inventory.proto jika dijalankan lokal."""
    if str(_GENERATED_DIR) not in sys.path:
        sys.path.insert(0, str(_GENERATED_DIR))

    pb2_path = _GENERATED_DIR / "inventory_pb2.py"
    grpc_path = _GENERATED_DIR / "inventory_pb2_grpc.py"
    if not (pb2_path.exists() and grpc_path.exists()):
        _GENERATED_DIR.mkdir(parents=True, exist_ok=True)
        candidates = [
            Path(__file__).resolve().parents[1] / "proto" / "inventory.proto",
            Path(__file__).resolve().parents[2] / "contracts" / "inventory.proto",
        ]
        proto_file = next((p for p in candidates if p.exists()), None)
        if proto_file is None:
            raise FileNotFoundError("File inventory.proto tidak ditemukan untuk kompilasi gRPC.")
        from grpc_tools import protoc

        rc = protoc.main(
            [
                "grpc_tools.protoc",
                f"-I{proto_file.parent}",
                f"--python_out={_GENERATED_DIR}",
                f"--grpc_python_out={_GENERATED_DIR}",
                str(proto_file),
            ]
        )
        if rc != 0:
            raise RuntimeError(f"Gagal mengompilasi inventory.proto (exit code {rc}).")

    import inventory_pb2  # type: ignore
    import inventory_pb2_grpc  # type: ignore

    return inventory_pb2, inventory_pb2_grpc


inventory_pb2, inventory_pb2_grpc = _ensure_proto_compiled()


class GrpcIntegrationError(Exception):
    """Error integrasi gRPC dengan HTTP status mapping yang jujur."""

    def __init__(self, status_code: int, error_code: str, message: str) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.error_code = error_code
        self.message = message


async def check_asset_availability_grpc(
    asset_id: str,
    quantity: int,
    *,
    timeout_seconds: float = settings.app_b_grpc_timeout_seconds,
) -> tuple[bool, int, str]:
    """Memanggil CheckAssetAvailability ke app-b:50051 dengan deadline ketat."""
    try:
        async with grpc.aio.insecure_channel(settings.app_b_grpc_target) as channel:
            stub = inventory_pb2_grpc.InventoryServiceStub(channel)
            response = await stub.CheckAssetAvailability(
                inventory_pb2.CheckAssetAvailabilityRequest(
                    asset_id=asset_id,
                    quantity=quantity,
                ),
                timeout=timeout_seconds,
            )
            return (
                bool(response.available),
                int(response.available_stock),
                str(response.message),
            )
    except grpc.aio.AioRpcError as exc:
        code = exc.code()
        details = exc.details() or str(exc)
        logger.warning(
            "gRPC CheckAssetAvailability gagal target=%s code=%s details=%s",
            settings.app_b_grpc_target,
            code,
            details,
        )
        if code == grpc.StatusCode.DEADLINE_EXCEEDED:
            raise GrpcIntegrationError(
                504,
                "APP_B_GRPC_TIMEOUT",
                f"Pengecekan stok gRPC ke Aplikasi B melewati batas waktu ({timeout_seconds}s).",
            ) from exc
        raise GrpcIntegrationError(
            502,
            "APP_B_GRPC_UNAVAILABLE",
            f"Layanan gRPC Inventaris Lab ({settings.app_b_grpc_target}) tidak dapat dijangkau: {details}",
        ) from exc
    except Exception as exc:
        logger.exception("Kesalahan tak terduga saat memanggil gRPC Aplikasi B: %s", exc)
        raise GrpcIntegrationError(
            502,
            "APP_B_GRPC_ERROR",
            f"Gagal berkomunikasi melalui gRPC ke Inventaris Lab: {exc}",
        ) from exc
