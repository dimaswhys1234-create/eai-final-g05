"""Dispatcher Outbox RabbitMQ untuk mengirim command `ProcessLoan` dengan publisher confirm."""

from __future__ import annotations

import asyncio
import logging
from typing import Optional

import aio_pika
from aio_pika import DeliveryMode, ExchangeType, Message

from .config import now_iso, settings
from .db import read_connection, write_transaction

logger = logging.getLogger("app_a.rabbit_outbox")


class RabbitOutboxDispatcher:
    """Membaca `outbox_commands` yang pending dan mengirim ke RabbitMQ setelah publisher confirm."""

    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        self._stop_event = asyncio.Event()
        self._wake_event = asyncio.Event()
        self._task: Optional[asyncio.Task] = None

        self._connection: Optional[aio_pika.abc.AbstractRobustConnection] = None
        self._channel: Optional[aio_pika.abc.AbstractChannel] = None
        self._exchange: Optional[aio_pika.abc.AbstractExchange] = None

        self.running: bool = False
        self.connected: bool = False
        self.sent_count: int = 0
        self.last_error: Optional[str] = None

    def notify(self) -> None:
        """Membangunkan dispatcher segera setelah command baru ditulis ke outbox."""
        self._wake_event.set()

    async def start(self) -> None:
        if self._task is not None and not self._task.done():
            return
        self._stop_event.clear()
        self.running = True
        self._task = asyncio.create_task(self._run_loop(), name="rabbit-outbox-dispatcher")

    async def stop(self) -> None:
        self._stop_event.set()
        self._wake_event.set()
        self.running = False
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
        await self._close_connection()

    async def _close_connection(self) -> None:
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
        self._exchange = None
        self.connected = False

    async def _ensure_exchange(self) -> aio_pika.abc.AbstractExchange:
        if (
            self._exchange is not None
            and self.connected
            and self._connection is not None
            and not self._connection.is_closed
        ):
            return self._exchange

        await self._close_connection()
        connection = await aio_pika.connect_robust(settings.rabbitmq_url, timeout=10)
        # Aktifkan publisher confirms eksplisit agar publish menunggu konfirmasi broker
        channel = await connection.channel(publisher_confirms=True)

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
        await main_queue.bind(main_exchange, routing_key=settings.rabbitmq_routing_key)

        self._connection = connection
        self._channel = channel
        self._exchange = main_exchange
        self.connected = True
        self.last_error = None
        logger.info("RabbitMQ Outbox Producer terhubung (publisher confirms aktif).")
        return main_exchange

    def _fetch_pending_commands(self, limit: int = 50) -> list[dict]:
        with read_connection(self.db_path) as conn:
            rows = conn.execute(
                """
                SELECT message_id, transaction_id, command_type, exchange, routing_key,
                       correlation_id, payload_json
                FROM outbox_commands
                WHERE status = 'PENDING'
                ORDER BY created_at ASC
                LIMIT ?;
                """,
                (limit,),
            ).fetchall()
            return [dict(row) for row in rows]

    def _mark_command_sent(self, message_id: str) -> None:
        with write_transaction(self.db_path) as conn:
            conn.execute(
                """
                UPDATE outbox_commands
                SET status = 'SENT', attempts = attempts + 1, last_error = NULL, sent_at = ?
                WHERE message_id = ?;
                """,
                (now_iso(), message_id),
            )

    def _mark_command_failed(self, message_id: str, error_msg: str) -> None:
        with write_transaction(self.db_path) as conn:
            conn.execute(
                """
                UPDATE outbox_commands
                SET attempts = attempts + 1, last_error = ?
                WHERE message_id = ?;
                """,
                (error_msg[:500], message_id),
            )

    async def _dispatch_batch(self) -> bool:
        pending = await asyncio.to_thread(self._fetch_pending_commands, 50)
        if not pending:
            return False

        exchange = await self._ensure_exchange()
        for row in pending:
            if self._stop_event.is_set():
                break
            message_id = row["message_id"]
            try:
                msg = Message(
                    body=str(row["payload_json"]).encode("utf-8"),
                    content_type="application/json",
                    delivery_mode=DeliveryMode.PERSISTENT,
                    message_id=message_id,
                    correlation_id=str(row["correlation_id"]),
                    headers={
                        "x-transaction-id": str(row["transaction_id"]),
                        "x-command-type": str(row["command_type"]),
                    },
                )
                # Menunggu publisher confirm dari RabbitMQ sebelum menandai SENT
                await exchange.publish(
                    msg,
                    routing_key=str(row["routing_key"]),
                    mandatory=True,
                )
                await asyncio.to_thread(self._mark_command_sent, message_id)
                self.sent_count += 1
                self.last_error = None
                logger.info(
                    "Command ProcessLoan terkirim & terkonfirmasi: transaction_id=%s message_id=%s",
                    row["transaction_id"],
                    message_id,
                )
            except Exception as exc:
                self.last_error = str(exc)
                await asyncio.to_thread(self._mark_command_failed, message_id, str(exc))
                logger.warning(
                    "Gagal mengirim command %s ke RabbitMQ (tetap PENDING): %s",
                    message_id,
                    exc,
                )
                await self._close_connection()
                raise

        return len(pending) == 50

    async def _run_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                if not self.connected:
                    await self._ensure_exchange()
                has_more = await self._dispatch_batch()
                if has_more:
                    continue
            except Exception as exc:
                self.connected = False
                self.last_error = str(exc)
                logger.warning("RabbitMQ Outbox retry dalam 2 detik: %s", exc)
                try:
                    await asyncio.wait_for(self._stop_event.wait(), timeout=2.0)
                except asyncio.TimeoutError:
                    pass
                continue

            self._wake_event.clear()
            try:
                await asyncio.wait_for(
                    self._wake_event.wait(),
                    timeout=settings.outbox_poll_interval_seconds,
                )
            except asyncio.TimeoutError:
                pass

    def status_dict(self) -> dict:
        return {
            "running": self.running,
            "connected": self.connected,
            "exchange": settings.rabbitmq_exchange,
            "queue": settings.rabbitmq_queue,
            "sent_count": self.sent_count,
            "last_error": self.last_error,
        }
