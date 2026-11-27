"""Unified Monitoring Snapshot & History coordinator (shared by Monitoring API, System API, and Runtime)."""

from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from backend.app.core.config import settings
from backend.app.core.metrics import clear_observability_caches as _clear_metrics_caches
from backend.app.core.metrics import update_active_freshness_from_db
from backend.app.monitoring.collectors import (
    ReliabilityMonitor,
    ResourceCollector,
    StreamingMetricsCollector,
)
from backend.app.monitoring.health_and_alerts import AlertEvaluator, HealthAggregator
from backend.app.monitoring.sampler import TelemetrySampler, telemetry_sampler
from backend.app.monitoring.storage_monitor import StorageMonitor
from backend.app.services.data_quality_service import DataQualityService

alert_evaluator = AlertEvaluator()


def reset_monitoring_state() -> None:
    """Clear ring buffer, alert history, and metric caches cleanly (used in tests)."""
    _clear_metrics_caches()
    telemetry_sampler.clear()
    alert_evaluator.clear()


class MonitoringService:
    """Orchestrates non-blocking snapshots across Resources, Streaming, Storage, Reliability, DQ & Alerts."""

    @staticmethod
    async def build_overview(
        db: AsyncSession,
        *,
        venue: Optional[str] = None,
        market_type: Optional[str] = None,
        instrument_id: Optional[str] = None,
        record_history: bool = False,
        sampler: TelemetrySampler = telemetry_sampler,
    ) -> Dict[str, Any]:
        db_ok = False
        try:
            await db.execute(text("SELECT 1"))
            db_ok = True
        except Exception:
            db_ok = False

        if db_ok:
            try:
                await update_active_freshness_from_db(db)
            except Exception:
                pass

        resources = await ResourceCollector.collect()
        streaming = await StreamingMetricsCollector.collect(
            throughput_eps=sampler.latest_throughput_eps(),
            hb_summary=resources.get("workers"),
        )

        ring_hist = sampler.ring_samples(minutes=120, limit=180)
        storage = StorageMonitor.snapshot(history_samples=ring_hist)

        reliability: Dict[str, Any]
        dq_overview: Optional[Dict[str, Any]] = None
        if db_ok:
            reliability = await ReliabilityMonitor.collect(db)
            try:
                dq_overview = await DataQualityService.get_overview_metrics(db)
            except Exception:
                dq_overview = None
        else:
            reliability = {
                "stream_checkpoints": [],
                "sync_checkpoints": [],
                "deduplication": {"persistent_total": 0, "in_memory_skipped": 0, "scopes": []},
                "batches": {
                    "status_counts": {},
                    "failed_count": 0,
                    "incomplete_count": 0,
                    "commit_failure_count": int(streaming["consumer"].get("commit_failure_count", 0)),
                    "last_commit_at": None,
                    "recent": [],
                },
                "manifests": [],
                "dlq": {"quarantined": 0, "replayed": 0, "ignored": 0, "total": 0, "last_replay_at": None},
                "gaps": {"total_detected_gaps": 0, "active_backfills": [], "reconciled_or_clean": False},
                "staging_orphans": {"count": 0, "items": []},
                "recovery": {"replay_operations": 0, "last_recovery_at": None, "last_batch_state": "UNAVAILABLE"},
            }

        # Apply optional scoped filters for dashboard drilldown
        v_f = venue.strip().lower() if venue else None
        m_f = market_type.strip().lower() if market_type else None
        i_f = instrument_id.strip().upper() if instrument_id else None

        if v_f or m_f or i_f:
            streaming_filtered = dict(streaming)
            streaming_filtered["sources"] = [
                s for s in streaming["sources"]
                if (not v_f or s.get("venue") == v_f)
                and (not m_f or s.get("market_type") == m_f)
                and (not i_f or any(str(inst).upper() == i_f for inst in s.get("instruments", [])))
            ]
            streaming_filtered["freshness"] = [
                f for f in streaming["freshness"]
                if (not v_f or f.get("venue") == v_f)
                and (not m_f or f.get("market_type") == m_f)
                and (not i_f or str(f.get("symbol", "")).upper() == i_f)
            ]
            rel_filtered = dict(reliability)
            rel_filtered["stream_checkpoints"] = [
                c for c in reliability["stream_checkpoints"]
                if (not v_f or str(c.get("venue", "")).lower() == v_f)
                and (not m_f or str(c.get("market_type", "")).lower() == m_f)
                and (not i_f or str(c.get("instrument_id", "")).upper() == i_f or str(c.get("symbol", "")).upper() == i_f)
            ]
            rel_filtered["sync_checkpoints"] = [
                c for c in reliability["sync_checkpoints"]
                if (not v_f or str(c.get("venue", "")).lower() == v_f)
                and (not m_f or str(c.get("market_type", "")).lower() == m_f)
                and (not i_f or str(c.get("instrument_id", "")).upper() == i_f or str(c.get("symbol", "")).upper() == i_f)
            ]
        else:
            streaming_filtered = streaming
            rel_filtered = reliability

        # Evaluate alerts & overall health on full (unfiltered) platform telemetry
        alerts = alert_evaluator.evaluate(
            db_connected=db_ok,
            resources=resources,
            streaming=streaming,
            storage=storage,
            reliability=reliability,
            dq_overview=dq_overview,
        )
        health = HealthAggregator.aggregate(
            db_connected=db_ok,
            resources=resources,
            streaming=streaming,
            reliability=reliability,
            alerts=alerts,
        )

        if record_history:
            sample = sampler.record_tick(
                health_status=health["overall_status"],
                resources=resources,
                streaming=streaming,
                storage=storage,
                active_alerts=len(alerts),
            )
            if sample is not None and db_ok:
                try:
                    await sampler.persist_sample_if_due(db, sample)
                except Exception:
                    pass

        filtered_alerts = [
            a for a in alerts
            if (not v_f or str(a.get("venue") or "").lower() == v_f or a.get("venue") is None)
            and (not m_f or str(a.get("market_type") or "").lower() == m_f or a.get("market_type") is None)
            and (not i_f or str(a.get("instrument_id") or "").upper() == i_f or a.get("instrument_id") is None)
        ]

        return {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "telemetry_freshness": {
                "last_sample_at": ring_hist[-1]["sampled_at"] if ring_hist else resources["measured_at"],
                "storage_reconciled_at": storage["reconciled_at"],
                "storage_reconcile_age_sec": storage["reconcile_age_sec"],
                "storage_cache_warm": storage["cache_warm"],
                "sample_interval_sec": settings.observability.telemetry_sample_interval_sec,
            },
            "filters_applied": {
                "venue": v_f,
                "market_type": m_f,
                "instrument_id": i_f,
            },
            "health": health,
            "resources": resources,
            "streaming": streaming_filtered,
            "storage": storage,
            "reliability": rel_filtered,
            "data_quality": dq_overview,
            "alerts": filtered_alerts,
            "alert_history": alert_evaluator.recent_history(limit=40),
        }
