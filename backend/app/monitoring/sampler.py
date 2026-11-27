"""Bounded ring-buffer telemetry history and retention-capped coarse SQL sampler."""

from collections import deque
from datetime import datetime, timedelta, timezone
import threading
import time
from typing import Any, Deque, Dict, List, Optional
from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from backend.app.core.config import settings
from backend.app.models.observability import TelemetrySample


class TelemetrySampler:
    """Maintains an O(1)-memory ring buffer of resource/streaming samples and coarse SQL downsampling."""

    def __init__(self, maxlen: Optional[int] = None):
        cap = maxlen or settings.observability.ring_buffer_size
        self._lock = threading.Lock()
        self._ring: Deque[Dict[str, Any]] = deque(maxlen=cap)
        self._last_ring_ts: float = 0.0
        self._last_sql_ts: float = 0.0
        self._prev_received: Optional[int] = None
        self._prev_mono: Optional[float] = None
        self._latest_eps: Optional[float] = None

    def clear(self) -> None:
        with self._lock:
            self._ring.clear()
            self._last_ring_ts = 0.0
            self._last_sql_ts = 0.0
            self._prev_received = None
            self._prev_mono = None
            self._latest_eps = None

    def latest_throughput_eps(self) -> Optional[float]:
        with self._lock:
            return self._latest_eps

    def record_tick(
        self,
        *,
        health_status: str,
        resources: Dict[str, Any],
        streaming: Dict[str, Any],
        storage: Dict[str, Any],
        active_alerts: int,
        force: bool = False,
    ) -> Optional[Dict[str, Any]]:
        """Record a snapshot in the bounded in-memory ring buffer if sampling interval has elapsed."""
        now_mono = time.monotonic()
        interval = float(settings.observability.telemetry_sample_interval_sec)

        with self._lock:
            if not force and self._last_ring_ts > 0.0 and (now_mono - self._last_ring_ts) < interval:
                return None

            curr_received = int(streaming.get("events_received", 0))
            if self._prev_received is not None and self._prev_mono is not None and now_mono > self._prev_mono:
                dt = now_mono - self._prev_mono
                delta = max(0, curr_received - self._prev_received)
                self._latest_eps = round(delta / dt, 2)
            self._prev_received = curr_received
            self._prev_mono = now_mono
            self._last_ring_ts = now_mono

            measured = resources.get("measured", {})
            st_mb = storage.get("storage_mb", {})
            broker = streaming.get("broker", {})
            queue = streaming.get("queue", {})
            sample = {
                "sampled_at": datetime.now(timezone.utc).isoformat(),
                "profile": str(resources.get("profile", settings.profile.value)),
                "health_status": health_status,
                "process_rss_mb": float(measured.get("process_rss_mb", 0.0)),
                "budget_utilization_pct": float(measured.get("budget_utilization_pct", 0.0)),
                "process_cpu_percent": float(measured.get("process_cpu_percent", 0.0)),
                "host_cpu_percent": float(measured.get("host_cpu_percent", 0.0)),
                "host_ram_used_pct": float(measured.get("host_ram_used_pct", 0.0)),
                "host_ram_available_mb": float(measured.get("host_ram_available_mb", 0.0)),
                "disk_used_pct": float(measured.get("disk_used_pct", 0.0)),
                "disk_free_gb": float(measured.get("disk_free_gb", 0.0)),
                "bronze_mb": float(st_mb.get("bronze", 0.0)),
                "silver_mb": float(st_mb.get("silver", 0.0)),
                "gold_mb": float(st_mb.get("gold", 0.0)),
                "nats_mb": float(st_mb.get("nats", 0.0)),
                "metadata_db_mb": float(st_mb.get("metadata_db", 0.0)),
                "metadata_wal_mb": float(st_mb.get("metadata_wal", 0.0)),
                "warehouse_mb": float(st_mb.get("warehouse", 0.0)),
                "dlq_mb": float(st_mb.get("dlq", 0.0)),
                "tmp_mb": float(st_mb.get("tmp", 0.0)),
                "queue_depth": int(queue.get("queue_depth", 0)),
                "broker_messages": int(broker.get("messages", 0)),
                "consumer_lag": int(broker.get("total_consumer_lag", 0)),
                "events_received": curr_received,
                "events_consumed": int(streaming.get("events_consumed", 0)),
                "throughput_eps": float(self._latest_eps or 0.0),
                "dlq_count": int(streaming.get("consumer", {}).get("dlq_count", 0)),
                "active_alerts": int(active_alerts),
            }
            self._ring.append(sample)
            return sample

    def ring_samples(self, minutes: Optional[int] = None, limit: int = 180) -> List[Dict[str, Any]]:
        with self._lock:
            items = list(self._ring)
        if minutes is not None and minutes > 0:
            cutoff = datetime.now(timezone.utc) - timedelta(minutes=minutes)
            filtered = []
            for s in items:
                try:
                    dt = datetime.fromisoformat(str(s["sampled_at"]).replace("Z", "+00:00"))
                    if dt >= cutoff:
                        filtered.append(s)
                except ValueError:
                    filtered.append(s)
            items = filtered
        return items[-limit:]

    async def persist_sample_if_due(
        self,
        db: AsyncSession,
        sample: Dict[str, Any],
        force: bool = False,
    ) -> bool:
        """Persist coarse sample to SQLite/PG at telemetry_sql_interval_sec with strict row/age retention."""
        now_mono = time.monotonic()
        sql_interval = float(settings.observability.telemetry_sql_interval_sec)
        with self._lock:
            if not force and self._last_sql_ts > 0.0 and (now_mono - self._last_sql_ts) < sql_interval:
                return False
            self._last_sql_ts = now_mono

        now_naive = datetime.now(timezone.utc).replace(tzinfo=None)
        row = TelemetrySample(
            sampled_at=now_naive,
            profile=str(sample["profile"]),
            health_status=str(sample["health_status"]),
            process_rss_mb=float(sample["process_rss_mb"]),
            budget_utilization_pct=float(sample["budget_utilization_pct"]),
            process_cpu_percent=float(sample["process_cpu_percent"]),
            host_cpu_percent=float(sample["host_cpu_percent"]),
            host_ram_used_pct=float(sample["host_ram_used_pct"]),
            host_ram_available_mb=float(sample["host_ram_available_mb"]),
            disk_used_pct=float(sample["disk_used_pct"]),
            disk_free_gb=float(sample["disk_free_gb"]),
            bronze_mb=float(sample["bronze_mb"]),
            silver_mb=float(sample["silver_mb"]),
            gold_mb=float(sample["gold_mb"]),
            nats_mb=float(sample["nats_mb"]),
            metadata_db_mb=float(sample["metadata_db_mb"]),
            metadata_wal_mb=float(sample["metadata_wal_mb"]),
            warehouse_mb=float(sample["warehouse_mb"]),
            dlq_mb=float(sample["dlq_mb"]),
            tmp_mb=float(sample["tmp_mb"]),
            queue_depth=int(sample["queue_depth"]),
            broker_messages=int(sample["broker_messages"]),
            consumer_lag=int(sample["consumer_lag"]),
            events_received=int(sample["events_received"]),
            events_consumed=int(sample["events_consumed"]),
            throughput_eps=float(sample["throughput_eps"]),
            dlq_count=int(sample["dlq_count"]),
            active_alerts=int(sample["active_alerts"]),
        )
        db.add(row)
        await db.flush()
        await self.enforce_retention(db)
        await db.commit()
        return True

    @staticmethod
    async def enforce_retention(db: AsyncSession) -> int:
        """Delete aged rows and trim oldest rows above telemetry_sql_max_rows ceiling."""
        deleted = 0
        cutoff = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(
            hours=int(settings.observability.telemetry_sql_retention_hours)
        )
        res_age = await db.execute(delete(TelemetrySample).where(TelemetrySample.sampled_at < cutoff))
        deleted += int(res_age.rowcount or 0)

        max_rows = int(settings.observability.telemetry_sql_max_rows)
        total = int((await db.scalar(select(func.count(TelemetrySample.id)))) or 0)
        if total > max_rows:
            excess = total - max_rows
            oldest_ids = list(
                (await db.execute(select(TelemetrySample.id).order_by(TelemetrySample.id.asc()).limit(excess)))
                .scalars()
                .all()
            )
            if oldest_ids:
                res_trim = await db.execute(delete(TelemetrySample).where(TelemetrySample.id.in_(oldest_ids)))
                deleted += int(res_trim.rowcount or 0)
        return deleted

    @staticmethod
    async def query_sql_history(
        db: AsyncSession,
        minutes: int = 60,
        limit: int = 180,
    ) -> List[Dict[str, Any]]:
        cutoff = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(minutes=max(1, minutes))
        stmt = (
            select(TelemetrySample)
            .where(TelemetrySample.sampled_at >= cutoff)
            .order_by(TelemetrySample.sampled_at.desc())
            .limit(limit)
        )
        rows = list((await db.execute(stmt)).scalars().all())
        rows.reverse()
        return [
            {
                "sampled_at": r.sampled_at.replace(tzinfo=timezone.utc).isoformat(),
                "profile": r.profile,
                "health_status": r.health_status,
                "process_rss_mb": r.process_rss_mb,
                "budget_utilization_pct": r.budget_utilization_pct,
                "process_cpu_percent": r.process_cpu_percent,
                "host_cpu_percent": r.host_cpu_percent,
                "host_ram_used_pct": r.host_ram_used_pct,
                "host_ram_available_mb": r.host_ram_available_mb,
                "disk_used_pct": r.disk_used_pct,
                "disk_free_gb": r.disk_free_gb,
                "bronze_mb": r.bronze_mb,
                "silver_mb": r.silver_mb,
                "gold_mb": r.gold_mb,
                "nats_mb": r.nats_mb,
                "metadata_db_mb": r.metadata_db_mb,
                "metadata_wal_mb": r.metadata_wal_mb,
                "warehouse_mb": r.warehouse_mb,
                "dlq_mb": r.dlq_mb,
                "tmp_mb": r.tmp_mb,
                "queue_depth": r.queue_depth,
                "broker_messages": r.broker_messages,
                "consumer_lag": r.consumer_lag,
                "events_received": r.events_received,
                "events_consumed": r.events_consumed,
                "throughput_eps": r.throughput_eps,
                "dlq_count": r.dlq_count,
                "active_alerts": r.active_alerts,
            }
            for r in rows
        ]


telemetry_sampler = TelemetrySampler()
