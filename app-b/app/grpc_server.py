"""Server gRPC async untuk InventoryService (CheckAssetAvailability) di port 50051."""

from __future__ import annotations

import asyncio
import logging
import os
import sys
from pathlib import Path
from typing import Optional

import grpc

from .config import settings
from .services import check_asset_availability

logger = logging.getLogger("app_b.grpc")

_GENERATED_DIR = Path(__file__).resolve().parent / "generated"


def _ensure_proto_compiled() -> tuple[object, object]:
    """Memastikan stub protobuf tersedia; mengompilasi proto jika dijalankan di luar Docker."""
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


class InventoryServicer(inventory_pb2_grpc.InventoryServiceServicer):
    """Implementasi RPC InventoryService."""

    def __init__(self, db_path: str) -> None:
        self.db_path = db_path

    async def CheckAssetAvailability(self, request, context):
        available, available_stock, message = await asyncio.to_thread(
            check_asset_availability,
            self.db_path,
            request.asset_id,
            int(request.quantity),
        )
        return inventory_pb2.CheckAssetAvailabilityResponse(
            available=available,
            available_stock=available_stock,
            message=message,
        )


class GrpcServerRunner:
    """Lifecycle manager untuk server gRPC async."""

    def __init__(self, db_path: str, port: int = settings.grpc_port) -> None:
        self.db_path = db_path
        self.port = port
        self._server: Optional[grpc.aio.Server] = None
        self.serving: bool = False
        self.last_error: Optional[str] = None

    async def start(self) -> None:
        try:
            server = grpc.aio.server()
            inventory_pb2_grpc.add_InventoryServiceServicer_to_server(
                InventoryServicer(self.db_path), server
            )
            listen_addr = f"0.0.0.0:{self.port}"
            bound_port = server.add_insecure_port(listen_addr)
            if bound_port == 0:
                raise RuntimeError(f"Gagal binding port gRPC {listen_addr}")
            await server.start()
            self._server = server
            self.serving = True
            self.last_error = None
            logger.info("gRPC InventoryService aktif di %s", listen_addr)
        except Exception as exc:
            self.serving = False
            self.last_error = str(exc)
            logger.exception("Gagal menjalankan gRPC server: %s", exc)
            raise

    async def stop(self) -> None:
        if self._server is not None:
            await self._server.stop(grace=3)
            self._server = None
        self.serving = False
        logger.info("gRPC InventoryService dihentikan.")

    def status_dict(self) -> dict:
        return {
            "serving": self.serving,
            "port": self.port,
            "last_error": self.last_error,
        }
