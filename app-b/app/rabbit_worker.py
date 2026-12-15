"""Consumer RabbitMQ untuk `loan.commands.queue` dengan pause/resume, inbox deduplication, retry, dan DLQ."""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime
from typing import Callable, Optional

import aio_pika
from aio_pika import DeliveryMode, ExchangeType, Message
from aio_pika.abc import AbstractIncomingMessage
from pydantic import ValidationError

from .config import now_iso, settings
from .schemas import ProcessLoanCommand
from .services import process_loan_command

logger = logging.getLogger("app_b.rabbitmq")


class PermanentMessageError(Exception):
    """Kesalahan format/skema permanen yang langsung diarahkan ke DLQ tanpa retry."""


def _validate_iso8601_tz(value: str) -> None:
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        raise ValueError("occurred_at harus menyertakan zona waktu ISO-8601 (mis. +07:00).")


def _parse_and_validate_command(body_bytes: bytes) -> tuple[ProcessLoanCommand, str]:
    try:
        raw_text = body_bytes.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise PermanentMessageError(f"Payload bukan UTF-8 valid: {exc}") from exc

    try:
        payload = json.loads(raw_text)
    except json.JSONDecodeError as exc:
        raise PermanentMessageError(f"Payload bukan JSON valid: {exc}") from exc

    if not isinstance(payload, dict):
        raise PermanentMessageError("Payload JSON harus berupa object.")

    try:
        command = ProcessLoanCommand.model_validate(payload)
        _validate_iso8601_tz(command.occurred_at)
    except (ValidationError, ValueError) as exc:
        raise PermanentMessageError(f"Validasi skema ProcessLoan gagal: {exc}") from exc

    return command, raw_text


class RabbitCommandWorker:
    """Worker asinkron RabbitMQ untuk memproses command `ProcessLoan`."""

    def __init__(
        self,
        db_path: str,
        on_outbox_created: Optional[Callable[[], None]] = None,
    ) -> None:
        self.db_path = db_path
        self.on_outbox_created = on_outbox_created
        self._stop_event = asyncio.Event()
        self._state_lock = asyncio.Lock()
        self._task: Optional[asyncio.Task] = None

        self._connection: Optional[aio_pika.abc.AbstractRobustConnection] = None
        self._channel: Optional[aio_pika.abc.AbstractChannel] = None
        self._queue: Optional[aio_pika.abc.AbstractQueue] = None
        self._dlx_exchange: Optional[aio_pika.abc.AbstractExchange] = None
        self._consumer_tag: Optional[str] = None

        self.running: bool = False
        self.connected: bool = False
        self.paused: bool = False
        self.last_error: Optional[str] = None
        self.processed_count: int = 0
        self.duplicate_count: int = 0
        self.failed_count: int = 0

    async def start(self) -> None:
        if self._task is not None and not self._task.done():
            return
        self._stop_event.clear()
        self.running = True
        self._task = asyncio.create_task(self._run_loop(), name="rabbitmq-command-worker")

    async def stop(self) -> None:
        self._stop_event.set()
        self.running = False
        async with self._state_lock:
            await self._cancel_consumer_locked()
            await self._close_connection_locked()
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    async def pause(self) -> dict:
        async with self._state_lock:
            self.paused = True
            await self._cancel_consumer_locked()
        logger.info("RabbitMQ worker dijeda (paused=True).")
        return {
            "paused": self.paused,
            "status": "PAUSED",
            "connected": self.connected,
            "message": "Consumer RabbitMQ dijeda; pesan tetap aman di antrean loan.commands.queue.",
            "updated_at": now_iso(),
        }

    async def resume(self) -> dict:
        async with self._state_lock:
            self.paused = False
            if self.connected and self._queue is not None and self._consumer_tag is None:
                self._consumer_tag = await self._queue.consume(self._on_message, no_ack=False)
        logger.info("RabbitMQ worker dilanjutkan (paused=False).")
        return {
            "paused": self.paused,
            "status": "RUNNING" if self.connected else "CONNECTING",
            "connected": self.connected,
            "message": "Consumer RabbitMQ dilanjutkan dan kembali memproses antrean.",
            "updated_at": now_iso(),
        }

    async def _cancel_consumer_locked(self) -> None:
        if self._queue is not None and self._consumer_tag is not None:
            try:
                await self._queue.cancel(self._consumer_tag)
            except Exception as exc:
                logger.warning("Gagal membatalkan consumer RabbitMQ: %s", exc)
            finally:
                self._consumer_tag = None

    async def _close_connection_locked(self) -> None:
        if self._channel is not None:
            try:
                await self._channel.close()
            except Exception:
                pass
            self._channel = None
        if self._connection is not None:
            try:
                await self._connection.close()
            except Exception:
                pass
            self._connection = None
        self._queue = None
        self._dlx_exchange = None
        self._consumer_tag = None
        self.connected = False

    async def _setup_topology_locked(self) -> None:
        connection = await aio_pika.connect_robust(settings.rabbitmq_url, timeout=10)
        channel = await connection.channel()
        await channel.set_qos(prefetch_count=1)

        dlx_exchange = await channel.declare_exchange(
            settings.rabbitmq_dlx,
            ExchangeType.DIRECT,
            durable=True,
        )
        failed_queue = await channel.declare_queue(
            settings.rabbitmq_failed_queue,
            durable=True,
        )
        await failed_queue.bind(dlx_exchange, routing_key=settings.rabbitmq_failed_queue)

        main_exchange = await channel.declare_exchange(
            settings.rabbitmq_exchange,
            ExchangeType.DIRECT,
            durable=True,
        )
        main_queue = await channel.declare_queue(
            settings.rabbitmq_queue,
            durable=True,
            arguments={
                "x-dead-letter-exchange": settings.rabbitmq_dlx,
                "x-dead-letter-routing-key": settings.rabbitmq_failed_queue,
            },
        )
        await main_queue.bind(main_exchange, routing_key="loan.process")
        await main_queue.bind(main_exchange, routing_key="ProcessLoan")

        self._connection = connection
        self._channel = channel
        self._queue = main_queue
        self._dlx_exchange = dlx_exchange
        self.connected = True
        self.last_error = None

        if not self.paused and self._consumer_tag is None:
            self._consumer_tag = await main_queue.consume(self._on_message, no_ack=False)

    async def _run_loop(self) -> None:
        while not self._stop_event.is_set():
            if not self.connected or self._connection is None or self._connection.is_closed:
                async with self._state_lock:
                    await self._close_connection_locked()
                    try:
                        await self._setup_topology_locked()
                        logger.info(
                            "Terhubung ke RabbitMQ (%s, paused=%s).",
                            settings.rabbitmq_queue,
                            self.paused,
                        )
                    except Exception as exc:
                        self.connected = False
                        self.last_error = str(exc)
                        logger.warning("Menunggu koneksi RabbitMQ: %s", exc)

            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=3.0)
            except asyncio.TimeoutError:
                continue

    async def _send_to_failed_queue(
        self,
        original_message: AbstractIncomingMessage,
        *,
        reason: str,
        error_type: str,
        retry_count: int,
        transaction_id: Optional[str] = None,
        original_message_id: Optional[str] = None,
    ) -> None:
        headers = dict(original_message.headers or {})
        headers.update(
            {
                "x-error-reason": reason[:500],
                "x-error-type": error_type,
                "x-retry-count": retry_count,
                "x-failed-at": now_iso(),
                "x-original-queue": settings.rabbitmq_queue,
            }
        )
        if transaction_id:
            headers["x-transaction-id"] = transaction_id
        if original_message_id or original_message.message_id:
            headers["x-original-message-id"] = (
                original_message_id or str(original_message.message_id)
            )

        failed_msg = Message(
            body=original_message.body,
            content_type=original_message.content_type or "application/json",
            delivery_mode=DeliveryMode.PERSISTENT,
            message_id=original_message.message_id,
            correlation_id=original_message.correlation_id,
            headers=headers,
        )

        if self._dlx_exchange is not None:
            await self._dlx_exchange.publish(
                failed_msg,
                routing_key=settings.rabbitmq_failed_queue,
            )
        elif self._channel is not None:
            await self._channel.default_exchange.publish(
                failed_msg,
                routing_key=settings.rabbitmq_failed_queue,
            )
        else:
            raise RuntimeError("Channel RabbitMQ tidak tersedia untuk mengirim ke DLQ.")

        self.failed_count += 1

    async def _on_message(self, message: AbstractIncomingMessage) -> None:
        if self.paused or self._stop_event.is_set():
            await message.nack(requeue=True)
            return

        extracted_tx_id: Optional[str] = None
        extracted_msg_id: Optional[str] = None
        try:
            maybe_json = json.loads(message.body.decode("utf-8"))
            if isinstance(maybe_json, dict):
                extracted_tx_id = (
                    str(maybe_json.get("transaction_id"))
                    if maybe_json.get("transaction_id") is not None
                    else None
                )
                extracted_msg_id = (
                    str(maybe_json.get("message_id"))
                    if maybe_json.get("message_id") is not None
                    else None
                )
        except Exception:
            pass

        try:
            command, raw_text = _parse_and_validate_command(message.body)
        except PermanentMessageError as exc:
            logger.error("Pesan invalid di %s -> DLQ: %s", settings.rabbitmq_queue, exc)
            try:
                await self._send_to_failed_queue(
                    message,
                    reason=str(exc),
                    error_type="INVALID_MESSAGE",
                    retry_count=0,
                    transaction_id=extracted_tx_id,
                    original_message_id=extracted_msg_id,
                )
                await message.ack()
            except Exception as dlq_exc:
                logger.exception("Gagal memindahkan pesan invalid ke DLQ: %s", dlq_exc)
                await message.nack(requeue=True)
            return

        max_retries = max(1, settings.rabbitmq_max_retries)
        last_exc: Optional[Exception] = None

        for attempt in range(1, max_retries + 1):
            try:
                processed, new_status = await asyncio.to_thread(
                    process_loan_command,
                    self.db_path,
                    command,
                    raw_text,
                )
                if processed:
                    self.processed_count += 1
                    logger.info(
                        "Command ProcessLoan diproses: transaction_id=%s message_id=%s status=%s",
                        command.transaction_id,
                        command.message_id,
                        new_status,
                    )
                    if self.on_outbox_created is not None:
                        self.on_outbox_created()
                else:
                    self.duplicate_count += 1
                    logger.info(
                        "Pesan duplikat diabaikan (idempoten): message_id=%s transaction_id=%s",
                        command.message_id,
                        command.transaction_id,
                    )
                await message.ack()
                return
            except Exception as exc:
                last_exc = exc
                logger.warning(
                    "Gagal memproses ProcessLoan (percobaan %s/%s) transaction_id=%s: %s",
                    attempt,
                    max_retries,
                    command.transaction_id,
                    exc,
                )
                if attempt < max_retries:
                    await asyncio.sleep(settings.rabbitmq_retry_delay_seconds * attempt)

        reason = f"Gagal setelah {max_retries} percobaan: {last_exc}"
        logger.error("Memindahkan pesan gagal ke %s: %s", settings.rabbitmq_failed_queue, reason)
        try:
            await self._send_to_failed_queue(
                message,
                reason=reason,
                error_type="PROCESSING_ERROR",
                retry_count=max_retries,
                transaction_id=command.transaction_id,
                original_message_id=command.message_id,
            )
            await message.ack()
        except Exception as dlq_exc:
            logger.exception("Gagal mengirim pesan error ke DLQ: %s", dlq_exc)
            await message.nack(requeue=True)

    def status_dict(self) -> dict:
        return {
            "running": self.running,
            "connected": self.connected,
            "paused": self.paused,
            "status": "PAUSED" if self.paused else ("RUNNING" if self.connected else "CONNECTING"),
            "queue": settings.rabbitmq_queue,
            "failed_queue": settings.rabbitmq_failed_queue,
            "processed_count": self.processed_count,
            "duplicate_count": self.duplicate_count,
            "failed_count": self.failed_count,
            "last_error": self.last_error,
        }
