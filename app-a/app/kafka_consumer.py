"""Kafka Consumer untuk topic `loan.status.changed` dengan manual offset commit, deduplikasi, dan version guard."""

from __future__ import annotations

import asyncio
import json
import logging
from typing import Optional

from aiokafka import AIOKafkaConsumer, TopicPartition

from .config import settings
from .services import apply_kafka_status_event

logger = logging.getLogger("app_a.kafka_consumer")


class KafkaStatusConsumer:
    """Mengonsumsi event `loan.status.changed`, memperbarui `app_a.db`, lalu commit offset manual."""

    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        self._stop_event = asyncio.Event()
        self._task: Optional[asyncio.Task] = None
        self._consumer: Optional[AIOKafkaConsumer] = None

        self.running: bool = False
        self.connected: bool = False
        self.applied_count: int = 0
        self.duplicate_count: int = 0
        self.stale_ignored_count: int = 0
        self.last_error: Optional[str] = None

    async def start(self) -> None:
        if self._task is not None and not self._task.done():
            return
        self._stop_event.clear()
        self.running = True
        self._task = asyncio.create_task(self._run_loop(), name="kafka-loan-status-consumer")

    async def stop(self) -> None:
        self._stop_event.set()
        self.running = False
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
        await self._close_consumer()

    async def _close_consumer(self) -> None:
        if self._consumer is not None:
            try:
                await self._consumer.stop()
            except Exception:
                pass
            self._consumer = None
        self.connected = False

    async def _ensure_consumer(self) -> AIOKafkaConsumer:
        if self._consumer is not None and self.connected:
            return self._consumer
        await self._close_consumer()
        consumer = AIOKafkaConsumer(
            settings.kafka_topic_loan_status_changed,
            bootstrap_servers=settings.kafka_bootstrap_servers,
            group_id=settings.kafka_consumer_group,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
        )
        await consumer.start()
        self._consumer = consumer
        self.connected = True
        self.last_error = None
        logger.info(
            "Kafka Consumer terhubung ke %s (topic=%s, group=%s, auto_commit=False)",
            settings.kafka_bootstrap_servers,
            settings.kafka_topic_loan_status_changed,
            settings.kafka_consumer_group,
        )
        return consumer

    async def _process_record(self, consumer: AIOKafkaConsumer, msg) -> None:
        tp = TopicPartition(msg.topic, msg.partition)
        try:
            payload = json.loads(msg.value.decode("utf-8"))
            if not isinstance(payload, dict):
                raise ValueError("Payload Kafka bukan JSON object.")
            for req_key in ("event_id", "transaction_id", "aggregate_version", "occurred_at"):
                if req_key not in payload:
                    raise ValueError(f"Field wajib '{req_key}' tidak ditemukan.")
            data = payload.get("data")
            if not isinstance(data, dict) or "new_status" not in data:
                raise ValueError("Field wajib 'data.new_status' tidak ditemukan.")
        except Exception as exc:
            logger.error(
                "Event Kafka tidak valid pada offset %s (commit skip): %s",
                msg.offset,
                exc,
            )
            await consumer.commit({tp: msg.offset + 1})
            return

        outcome = await asyncio.to_thread(apply_kafka_status_event, self.db_path, payload)
        await consumer.commit({tp: msg.offset + 1})

        if outcome == "APPLIED":
            self.applied_count += 1
            logger.info(
                "Event Kafka diterapkan: tx=%s v=%s status=%s event_id=%s",
                payload["transaction_id"],
                payload["aggregate_version"],
                payload["data"]["new_status"],
                payload["event_id"],
            )
        elif outcome == "DUPLICATE":
            self.duplicate_count += 1
            logger.info("Event Kafka duplikat diabaikan: event_id=%s", payload["event_id"])
        elif outcome == "STALE_IGNORED":
            self.stale_ignored_count += 1
            logger.info(
                "Event Kafka versi lama diabaikan (version guard): tx=%s v=%s event_id=%s",
                payload["transaction_id"],
                payload["aggregate_version"],
                payload["event_id"],
            )
        else:
            logger.info(
                "Event Kafka untuk transaksi tak dikenal diabaikan: tx=%s event_id=%s",
                payload["transaction_id"],
                payload["event_id"],
            )

    async def _run_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                consumer = await self._ensure_consumer()
                batch = await consumer.getmany(timeout_ms=1000, max_records=20)
                for _tp, records in batch.items():
                    for msg in records:
                        if self._stop_event.is_set():
                            break
                        await self._process_record(consumer, msg)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.connected = False
                self.last_error = str(exc)
                logger.warning("Kafka Consumer retry dalam 2 detik: %s", exc)
                await self._close_consumer()
                try:
                    await asyncio.wait_for(self._stop_event.wait(), timeout=2.0)
                except asyncio.TimeoutError:
                    pass

    def status_dict(self) -> dict:
        return {
            "running": self.running,
            "connected": self.connected,
            "topic": settings.kafka_topic_loan_status_changed,
            "consumer_group": settings.kafka_consumer_group,
            "auto_commit": False,
            "applied_count": self.applied_count,
            "duplicate_count": self.duplicate_count,
            "stale_ignored_count": self.stale_ignored_count,
            "last_error": self.last_error,
        }
