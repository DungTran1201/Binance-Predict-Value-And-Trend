"""Modular collectors for Host/Process Resources, Multi-Venue Streaming, and Pipeline Reliability."""

from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Any, Dict, List, Optional
from sqlalchemy import and_, desc, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from backend.app.core.config import settings
from backend.app.core.metrics import (
    REGISTRY,
    collect_resource_snapshot_cached_only,
    get_venue_freshness_ages,
)
from backend.app.models.governance import (
    DeadLetterEvent,
    ProcessedEvent,
    StreamCheckpoint,
)
from backend.app.models.lake import BatchLedger, LakeSnapshot, WarehouseSnapshot
from backend.app.models.market import SyncCheckpoint
from backend.app.storage import get_data_root
from backend.app.storage.duckdb_engine import get_duckdb_stats
from backend.app.streaming.runtime import stream_runtime
from backend.app.streaming.telemetry import merge_worker_snapshots


def _sample_sum(metric_name: str, filter_labels: Optional[Dict[str, str]] = None) -> float:
    total = 0.0
    try:
        for metric in REGISTRY.collect():
            if metric.name != metric_name:
                continue
            for s in metric.samples:
                if s.name.endswith("_created"):
                    continue
                if filter_labels and any(s.labels.get(k) != v for k, v in filter_labels.items()):
                    continue
                total += float(s.value)
    except Exception:
        return 0.0
    return total


class ResourceCollector:
    """Collects process RSS/CPU, host RAM/CPU, disk, DuckDB, and worker utilization without heavy lake scans."""

    @staticmethod
    async def collect(hb_summary: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        data_root = get_data_root()
        snap = collect_resource_snapshot_cached_only(
            data_dir=str(data_root),
            memory_budget_mb=settings.resources.total_memory_mb,
        )
        duck = get_duckdb_stats(data_root=data_root)
        workers = hb_summary
        if workers is None:
            hb_getter = getattr(stream_runtime, "get_worker_heartbeats", None)
            if callable(hb_getter):
                try:
                    workers = merge_worker_snapshots(await hb_getter())
                except Exception:
                    workers = merge_worker_snapshots(None)
            else:
                workers = merge_worker_snapshots(None)

        return {
            "measured_at": datetime.now(timezone.utc).isoformat(),
            "profile": settings.profile.value,
            "embedded_in_api": settings.streaming.embedded_in_api,
            "limits": {
                "total_memory_mb": settings.resources.total_memory_mb,
                "worker_concurrency": settings.resources.worker_concurrency,
                "stream_queue_maxsize": settings.resources.stream_queue_maxsize,
                "consumer_batch_size": settings.resources.consumer_batch_size,
                "bronze_flush_max_records": settings.resources.bronze_flush_max_records,
                "microbatch_flush_max_age_sec": settings.resources.microbatch_flush_max_age_sec,
                "duckdb_memory_limit": settings.resources.duckdb_memory_limit,
                "duckdb_threads": settings.resources.duckdb_threads,
                "nats_max_mem_mb": settings.streaming.nats_max_mem_mb,
                "nats_max_file_mb": settings.streaming.nats_max_file_mb,
                "retention_bronze_max_mb": settings.resources.retention_bronze_max_mb,
                "retention_silver_max_mb": settings.resources.retention_silver_max_mb,
                "retention_gold_max_mb": settings.resources.retention_gold_max_mb,
                "ws_coalesce_interval_ms": settings.resources.ws_coalesce_interval_ms,
            },
            "measured": snap,
            "duckdb": duck,
            "workers": workers,
        }


class StreamingMetricsCollector:
    """Collects per-venue/market sources, queue occupancy, NATS broker telemetry, ACK/NAK, and freshness."""

    @staticmethod
    async def collect(
        *,
        broker_info: Optional[Dict[str, Any]] = None,
        throughput_eps: Optional[float] = None,
        hb_summary: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        b_info = broker_info if broker_info is not None else await stream_runtime.broker.get_stream_info()
        p_stats = stream_runtime.producer.stats()
        c_stats = stream_runtime.consumer.stats()
        hot_sources = stream_runtime.all_hot_sources_stats()

        freshness_map = get_venue_freshness_ages()
        now_utc = datetime.now(timezone.utc).replace(tzinfo=None)

        sources_out: List[Dict[str, Any]] = []
        total_rate_limits = int(_sample_sum("platform_rate_limits_total"))
        total_reconnects = 0
        total_received = 0

        for src in hot_sources:
            venue = str(src.get("venue") or ("coinbase" if "coinbase" in str(src.get("source_id", "")) else "binance")).lower()
            market_type = str(
                src.get("market_type")
                or ("perpetual_futures" if "futures" in str(src.get("source_id", "")) else "spot")
            ).lower()
            rec = int(src.get("received_count", 0))
            reconn = int(src.get("reconnect_count", 0))
            rl_cnt = int(src.get("rate_limit_count", 0))
            total_received += rec
            total_reconnects += reconn

            last_ev_iso = src.get("last_event_time")
            src_age_sec: Optional[float] = None
            if last_ev_iso:
                try:
                    dt = datetime.fromisoformat(str(last_ev_iso).replace("Z", "+00:00")).replace(tzinfo=None)
                    src_age_sec = round(max(0.0, (now_utc - dt).total_seconds()), 1)
                except ValueError:
                    src_age_sec = None

            if not settings.streaming.enabled or settings.app_env == "testing":
                conn_state = "UNAVAILABLE"
            elif src.get("connected"):
                if src_age_sec is not None and src_age_sec > settings.observability.freshness_warn_sec:
                    conn_state = "STALE"
                else:
                    conn_state = "HEALTHY"
            elif reconn > 0:
                conn_state = "RECOVERING"
            else:
                conn_state = "DEGRADED"

            sources_out.append({
                "source_id": src.get("source_id"),
                "name": src.get("name"),
                "station_code": src.get("station_code"),
                "venue": venue,
                "market_type": market_type,
                "stream_type": src.get("stream_type"),
                "endpoint": src.get("endpoint"),
                "instruments": src.get("symbols", []),
                "connected": bool(src.get("connected", False)),
                "status": conn_state,
                "received_count": rec,
                "malformed_count": int(src.get("malformed_count", 0)),
                "reconnect_count": reconn,
                "rate_limit_count": rl_cnt,
                "last_event_time": last_ev_iso,
                "freshness_age_sec": src_age_sec,
                "last_error": src.get("last_error"),
            })

        total_persisted = int(_sample_sum("platform_events_persisted_total"))
        total_ack = int(c_stats.get("ack_count", 0) or _sample_sum("platform_broker_acks_total", {"status": "ack"}))
        total_nak = int(c_stats.get("nak_count", 0) or _sample_sum("platform_broker_acks_total", {"status": "nak"}))
        total_failures = int(_sample_sum("platform_processing_failures_total"))

        if not settings.streaming.enabled or settings.app_env == "testing":
            streaming_status = "DISABLED"
        elif not settings.streaming.embedded_in_api:
            workers = hb_summary or merge_worker_snapshots(None)
            streaming_status = "AVAILABLE" if workers.get("status") == "ALIVE" else str(workers.get("status", "UNAVAILABLE"))
        else:
            streaming_status = "AVAILABLE"

        freshness_entries = [
            {
                "venue": k[0],
                "market_type": k[1],
                "symbol": k[2],
                "stream": k[3],
                "age_sec": age,
                "status": (
                    "CRITICAL" if age > settings.observability.freshness_crit_sec
                    else ("STALE" if age > settings.observability.freshness_warn_sec else "HEALTHY")
                ),
            }
            for k, age in sorted(freshness_map.items())
        ]

        return {
            "status": streaming_status,
            "streaming_enabled": settings.streaming.enabled,
            "broker": {
                "connected": bool(b_info.get("connected", False)),
                "backend": b_info.get("backend"),
                "url": b_info.get("url"),
                "stream": b_info.get("stream"),
                "messages": int(b_info.get("messages", 0)),
                "bytes": int(b_info.get("bytes", 0)),
                "first_seq": int(b_info.get("first_seq", 0)),
                "last_seq": int(b_info.get("last_seq", 0)),
                "dlq_messages": int(b_info.get("dlq_messages", 0)),
                "total_consumer_lag": int(b_info.get("total_consumer_lag", 0)),
                "consumers": b_info.get("consumers", []),
            },
            "queue": p_stats,
            "consumer": {
                **c_stats,
                "ack_count": total_ack,
                "nak_count": total_nak,
                "processing_failures": total_failures,
            },
            "ws_clients": int(stream_runtime.ws_hub.client_count),
            "events_received": total_received,
            "events_published": int(p_stats.get("published_count", 0)),
            "events_consumed": int(c_stats.get("consumed_count", 0)),
            "events_persisted": total_persisted,
            "reconnect_count": total_reconnects,
            "rate_limit_count": total_rate_limits,
            "throughput_eps": throughput_eps,
            "sources": sources_out,
            "freshness": freshness_entries,
        }


class ReliabilityMonitor:
    """Inspects checkpoints, persistent dedup, batch manifests/ledger, DLQ, gaps, and bounded staging files."""

    @staticmethod
    def _scan_staging_and_orphans(data_root: Path) -> Dict[str, Any]:
        """Inspect only bounded known staging/temp locations (never scanning bronze/silver partitions)."""
        orphans: List[Dict[str, Any]] = []
        candidates = [
            data_root / "tmp",
            data_root / "dlq",
            data_root / "warehouse" / "staging",
        ]
        for folder in candidates:
            if not folder.exists():
                continue
            try:
                for p in list(folder.iterdir())[:100]:
                    if p.is_file() and (
                        p.name.endswith(".tmp")
                        or p.name.startswith("dw_staging")
                        or p.name == "producer_spool.jsonl"
                    ):
                        st = p.stat()
                        orphans.append({
                            "name": p.name,
                            "scope": folder.name,
                            "size_bytes": int(st.st_size),
                            "modified_at": datetime.fromtimestamp(st.st_mtime, tz=timezone.utc).isoformat(),
                        })
            except OSError:
                pass
        return {
            "count": len(orphans),
            "items": orphans[:25],
        }

    @staticmethod
    async def collect(db: AsyncSession) -> Dict[str, Any]:
        c_stats = stream_runtime.consumer.stats()

        # 1. Stream Checkpoints (multi-venue)
        ckpt_rows = (
            await db.execute(select(StreamCheckpoint).order_by(StreamCheckpoint.updated_at.desc()).limit(100))
        ).scalars().all()
        stream_checkpoints = []
        for r in ckpt_rows:
            parsed_state = None
            if r.state_json:
                try:
                    parsed_state = json.loads(r.state_json)
                except ValueError:
                    parsed_state = {"raw": r.state_json}
            stream_checkpoints.append({
                "id": r.id,
                "consumer_name": r.consumer_name,
                "venue": getattr(r, "venue", "binance"),
                "market_type": getattr(r, "market_type", "spot"),
                "instrument_id": getattr(r, "instrument_id", "") or r.symbol,
                "subject": r.subject,
                "symbol": r.symbol,
                "stream_type": r.stream_type,
                "last_event_time": r.last_event_time.isoformat() if r.last_event_time else None,
                "last_stream_seq": int(r.last_stream_seq or 0),
                "processed_count": int(r.processed_count or 0),
                "error_count": int(r.error_count or 0),
                "status": r.status,
                "state": parsed_state,
                "updated_at": r.updated_at.isoformat(),
            })

        # 2. Sync Checkpoints & Gaps
        sync_rows = (
            await db.execute(select(SyncCheckpoint).order_by(SyncCheckpoint.updated_at.desc()).limit(100))
        ).scalars().all()
        sync_checkpoints = [
            {
                "venue": getattr(r, "venue", "binance"),
                "market_type": getattr(r, "market_type", "spot"),
                "instrument_id": getattr(r, "instrument_id", "") or r.symbol,
                "symbol": r.symbol,
                "timeframe": r.timeframe,
                "total_candles": int(r.total_candles or 0),
                "last_close_time": r.last_close_time.isoformat() if r.last_close_time else None,
                "last_sync_status": r.last_sync_status,
                "completeness_status": r.completeness_status,
                "detected_gaps_count": int(r.detected_gaps_count or 0),
                "last_error": r.last_error,
                "updated_at": r.updated_at.isoformat(),
            }
            for r in sync_rows
        ]
        total_gaps = sum(int(r.detected_gaps_count or 0) for r in sync_rows)
        active_backfills = [
            r for r in sync_checkpoints
            if r["last_sync_status"] in {"RUNNING", "SYNCING", "HEALING", "RECOVERING"}
        ]

        # 3. Persistent Deduplication Ledger Summary
        dedup_total = int((await db.scalar(select(func.count(ProcessedEvent.event_id)))) or 0)
        dedup_by_scope_rows = (
            await db.execute(
                select(
                    ProcessedEvent.venue,
                    ProcessedEvent.market_type,
                    ProcessedEvent.instrument_id,
                    ProcessedEvent.event_type,
                    func.count(ProcessedEvent.event_id),
                    func.max(ProcessedEvent.created_at),
                ).group_by(
                    ProcessedEvent.venue,
                    ProcessedEvent.market_type,
                    ProcessedEvent.instrument_id,
                    ProcessedEvent.event_type,
                )
            )
        ).all()
        dedup_scopes = [
            {
                "venue": row[0],
                "market_type": row[1],
                "instrument_id": row[2],
                "event_type": row[3],
                "dedup_count": int(row[4] or 0),
                "last_seen_at": row[5].isoformat() if row[5] else None,
            }
            for row in dedup_by_scope_rows
        ]

        # 4. Batch Ledger & Lake/Warehouse Manifest Statuses
        batch_counts_rows = (
            await db.execute(select(BatchLedger.status, func.count(BatchLedger.batch_id)).group_by(BatchLedger.status))
        ).all()
        batch_status_counts = {str(r[0]): int(r[1] or 0) for r in batch_counts_rows}
        recent_batches_rows = (
            await db.execute(select(BatchLedger).order_by(BatchLedger.created_at.desc()).limit(20))
        ).scalars().all()
        recent_batches = [
            {
                "batch_id": b.batch_id,
                "batch_type": b.batch_type,
                "producer_name": b.producer_name,
                "symbol": b.symbol,
                "timeframe": b.timeframe,
                "status": b.status,
                "records_received": int(b.records_received or 0),
                "records_written": int(b.records_written or 0),
                "records_rejected": int(b.records_rejected or 0),
                "error_code": b.error_code,
                "created_at": b.created_at.isoformat(),
                "committed_at": b.committed_at.isoformat() if b.committed_at else None,
            }
            for b in recent_batches_rows
        ]
        last_committed_batch = next((b["committed_at"] for b in recent_batches if b["status"] == "COMMITTED" and b["committed_at"]), None)

        active_snaps_rows = (
            await db.execute(
                select(LakeSnapshot)
                .where(LakeSnapshot.status == "ACTIVE")
                .order_by(desc(LakeSnapshot.created_at))
                .limit(20)
            )
        ).scalars().all()
        active_manifests = [
            {
                "snapshot_id": s.snapshot_id,
                "dataset_id": s.dataset_id,
                "version_seq": int(s.version_seq),
                "schema_version": s.schema_version,
                "total_files": int(s.total_files),
                "total_rows": int(s.total_rows),
                "total_bytes": int(s.total_bytes),
                "published_at": s.published_at.isoformat() if s.published_at else None,
            }
            for s in active_snaps_rows
        ]

        # 5. Dead-Letter Queue Breakdown & Recovery Activity
        dlq_counts_rows = (
            await db.execute(select(DeadLetterEvent.status, func.count(DeadLetterEvent.id)).group_by(DeadLetterEvent.status))
        ).all()
        dlq_status_counts = {str(r[0]): int(r[1] or 0) for r in dlq_counts_rows}
        last_replay_at = await db.scalar(select(func.max(DeadLetterEvent.replayed_at)))

        # 6. Staging / Orphan audit (fast bounded check)
        staging_orphans = ReliabilityMonitor._scan_staging_and_orphans(get_data_root())

        failed_batches = int(batch_status_counts.get("FAILED", 0))
        incomplete_batches = int(batch_status_counts.get("PREPARED", 0) + batch_status_counts.get("INCOMPLETE", 0))
        commit_failures = int(
            c_stats.get("commit_failure_count", 0) or _sample_sum("platform_sql_commit_failures_total")
        )
        replay_ops = int(_sample_sum("platform_recovery_events_total", {"operation": "dlq_replay"}))

        recovery_timestamps = [
            ts for ts in [
                c_stats.get("last_recovery_at"),
                last_replay_at.isoformat() if last_replay_at else None,
            ]
            if ts is not None
        ]
        last_recovery_at = max(recovery_timestamps) if recovery_timestamps else None

        return {
            "stream_checkpoints": stream_checkpoints,
            "sync_checkpoints": sync_checkpoints,
            "deduplication": {
                "persistent_total": dedup_total,
                "in_memory_skipped": int(c_stats.get("dedup_skipped_count", 0)),
                "scopes": dedup_scopes,
            },
            "batches": {
                "status_counts": batch_status_counts,
                "failed_count": failed_batches,
                "incomplete_count": incomplete_batches,
                "commit_failure_count": commit_failures,
                "last_commit_at": c_stats.get("last_commit_at") or last_committed_batch,
                "recent": recent_batches,
            },
            "manifests": active_manifests,
            "dlq": {
                "quarantined": int(dlq_status_counts.get("QUARANTINED", 0)),
                "replayed": int(dlq_status_counts.get("REPLAYED", 0)),
                "ignored": int(dlq_status_counts.get("IGNORED", 0)),
                "total": sum(dlq_status_counts.values()),
                "last_replay_at": last_replay_at.isoformat() if last_replay_at else None,
            },
            "gaps": {
                "total_detected_gaps": total_gaps,
                "active_backfills": active_backfills,
                "reconciled_or_clean": total_gaps == 0 and not active_backfills,
            },
            "staging_orphans": staging_orphans,
            "recovery": {
                "replay_operations": replay_ops,
                "last_recovery_at": last_recovery_at,
                "last_batch_state": c_stats.get("last_batch_state", "IDLE"),
            },
        }
