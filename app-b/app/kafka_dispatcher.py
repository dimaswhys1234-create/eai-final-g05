"""Dispatcher Outbox Kafka untuk mempublikasikan event `loan.status.changed`."""

from __future__ import annotations

import asyncio
import logging
from typing import Optional

from aiokafka import AIOKafkaProducer

from .config import now_iso, settings
from .db import read_connection, write_transaction

logger = logging.getLogger("app_b.kafka")


class KafkaOutboxDispatcher:
    """Membaca tabel `outbox_events` dan mempublikasikan event ke Kafka berurut per `transaction_id`."""

    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        self._stop_event = asyncio.Event()
        self._wake_event = asyncio.Event()
        self._task: Optional[asyncio.Task] = None
        self._producer: Optional[AIOKafkaProducer] = None

        self.running: bool = False
        self.connected: bool = False
        self.sent_count: int = 0
        self.last_error: Optional[str] = None

    def notify(self) -> None:
        """Membangunkan dispatcher segera setelah ada outbox event baru."""
        self._wake_event.set()

    async def start(self) -> None:
        if self._task is not None and not self._task.done():
            return
        self._stop_event.clear()
        self.running = True
        self._task = asyncio.create_task(self._run_loop(), name="kafka-outbox-dispatcher")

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
        await self._close_producer()

    async def _ensure_producer(self) -> AIOKafkaProducer:
        if self._producer is not None and self.connected:
            return self._producer
        await self._close_producer()
        producer = AIOKafkaProducer(
            bootstrap_servers=settings.kafka_bootstrap_servers,
            acks="all",
            enable_idempotence=True,
        )
        await producer.start()
        self._producer = producer
        self.connected = True
        self.last_error = None
        logger.info("Kafka Outbox Producer terhubung ke %s", settings.kafka_bootstrap_servers)
        return producer

    async def _close_producer(self) -> None:
        if self._producer is not None:
            try:
                await self._producer.stop()
            except Exception:
                pass
            self._producer = None
        self.connected = False

    def _fetch_pending_events(self, limit: int = 50) -> list[dict]:
        with read_connection(self.db_path) as conn:
            rows = conn.execute(
                """
                SELECT event_id, topic, partition_key, event_type, schema_version,
                       correlation_id, transaction_id, aggregate_version, payload_json
                FROM outbox_events
                WHERE status = 'PENDING'
                ORDER BY created_at ASC, aggregate_version ASC
                LIMIT ?;
                """,
                (limit,),
            ).fetchall()
            return [dict(row) for row in rows]

    def _mark_event_sent(self, event_id: str) -> None:
        with write_transaction(self.db_path) as conn:
            conn.execute(
                """
                UPDATE outbox_events
                SET status = 'SENT', attempts = attempts + 1, last_error = NULL, sent_at = ?
                WHERE event_id = ?;
                """,
                (now_iso(), event_id),
            )

    def _mark_event_failed(self, event_id: str, error_msg: str) -> None:
        with write_transaction(self.db_path) as conn:
            conn.execute(
                """
                UPDATE outbox_events
                SET attempts = attempts + 1, last_error = ?
                WHERE event_id = ?;
                """,
                (error_msg[:500], event_id),
            )

    async def _dispatch_batch(self) -> bool:
        pending = await asyncio.to_thread(self._fetch_pending_events, 50)
        if not pending:
            return False

        producer = await self._ensure_producer()
        for row in pending:
            if self._stop_event.is_set():
                break
            event_id = row["event_id"]
            try:
                headers = [
                    ("event_type", str(row["event_type"]).encode("utf-8")),
                    ("schema_version", str(row["schema_version"]).encode("utf-8")),
                    ("correlation_id", str(row["correlation_id"]).encode("utf-8")),
                ]
                await producer.send_and_wait(
                    topic=row["topic"],
                    key=str(row["partition_key"]).encode("utf-8"),
                    value=str(row["payload_json"]).encode("utf-8"),
                    headers=headers,
                )
                await asyncio.to_thread(self._mark_event_sent, event_id)
                self.sent_count += 1
                self.last_error = None
                logger.info(
                    "Outbox event terkirim ke Kafka: topic=%s key=%s event_id=%s v=%s",
                    row["topic"],
                    row["partition_key"],
                    event_id,
                    row["aggregate_version"],
                )
            except Exception as exc:
                self.last_error = str(exc)
                await asyncio.to_thread(self._mark_event_failed, event_id, str(exc))
                logger.warning("Gagal mengirim outbox event %s ke Kafka: %s", event_id, exc)
                await self._close_producer()
                raise

        return len(pending) == 50

    async def _run_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                if not self.connected:
                    await self._ensure_producer()
                has_more = await self._dispatch_batch()
                if has_more:
                    continue
            except Exception as exc:
                self.connected = False
                self.last_error = str(exc)
                logger.warning("Kafka dispatcher retry dalam 2 detik: %s", exc)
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
            "topic": settings.kafka_topic_loan_status_changed,
            "bootstrap_servers": settings.kafka_bootstrap_servers,
            "sent_count": self.sent_count,
            "last_error": self.last_error,
        }
