"""Monitoring Overview, Bounded History, Multi-Venue Reliability, and Alert Center APIs."""

from typing import Any, Dict, Optional
from fastapi import APIRouter, Depends, Query
from sqlalchemy.ext.asyncio import AsyncSession

from backend.app.core.database import get_db
from backend.app.monitoring.collectors import ReliabilityMonitor
from backend.app.monitoring.sampler import TelemetrySampler, telemetry_sampler
from backend.app.monitoring.service import MonitoringService, alert_evaluator

router = APIRouter(prefix="/monitoring", tags=["System Observability"])


@router.get("/overview", summary="Unified monitoring snapshot across resources, streaming, storage, reliability & alerts")
async def get_monitoring_overview(
    venue: Optional[str] = Query(None, description="Filter by exchange venue (e.g. binance, coinbase)"),
    market_type: Optional[str] = Query(None, description="Filter by market type (spot, perpetual_futures)"),
    instrument_id: Optional[str] = Query(None, description="Filter by instrument identifier (e.g. BTCUSDT, BTC-USD)"),
    db: AsyncSession = Depends(get_db),
) -> Dict[str, Any]:
    """Return complete Operations Center telemetry using cached/incremental metrics (zero synchronous lake scans)."""
    return await MonitoringService.build_overview(
        db,
        venue=venue,
        market_type=market_type,
        instrument_id=instrument_id,
        record_history=False,
    )


@router.get("/history", summary="Bounded telemetry history from in-memory ring buffer or downsampled SQL store")
async def get_telemetry_history(
    minutes: int = Query(60, ge=5, le=1440),
    limit: int = Query(180, ge=10, le=1440),
    source: str = Query("auto", pattern="^(auto|memory|sql)$"),
    db: AsyncSession = Depends(get_db),
) -> Dict[str, Any]:
    """Return bounded historical resource & streaming samples."""
    mem_points = telemetry_sampler.ring_samples(minutes=minutes, limit=limit)
    sql_points = []
    if source == "sql" or (source == "auto" and len(mem_points) < 3):
        sql_points = await TelemetrySampler.query_sql_history(db, minutes=minutes, limit=limit)

    if source == "sql":
        points = sql_points
        resolved_source = "sql"
    elif source == "memory":
        points = mem_points
        resolved_source = "memory"
    elif len(mem_points) >= len(sql_points):
        points = mem_points
        resolved_source = "memory"
    else:
        points = sql_points
        resolved_source = "sql"

    return {
        "source": resolved_source,
        "window_minutes": minutes,
        "count": len(points),
        "points": points,
    }


@router.get("/reliability", summary="Multi-venue checkpoints, deduplication, batch ledger, DLQ, gaps & orphan staging audit")
async def get_reliability_telemetry(
    venue: Optional[str] = Query(None),
    market_type: Optional[str] = Query(None),
    instrument_id: Optional[str] = Query(None),
    db: AsyncSession = Depends(get_db),
) -> Dict[str, Any]:
    """Return detailed pipeline reliability and recovery state per venue, market_type, and instrument."""
    rel = await ReliabilityMonitor.collect(db)
    v_f = venue.strip().lower() if venue else None
    m_f = market_type.strip().lower() if market_type else None
    i_f = instrument_id.strip().upper() if instrument_id else None
    if v_f or m_f or i_f:
        rel["stream_checkpoints"] = [
            c for c in rel["stream_checkpoints"]
            if (not v_f or c["venue"] == v_f)
            and (not m_f or c["market_type"] == m_f)
            and (not i_f or c["instrument_id"] == i_f or c["symbol"] == i_f)
        ]
        rel["sync_checkpoints"] = [
            c for c in rel["sync_checkpoints"]
            if (not v_f or c["venue"] == v_f)
            and (not m_f or c["market_type"] == m_f)
            and (not i_f or c["instrument_id"] == i_f or c["symbol"] == i_f)
        ]
        rel["deduplication"]["scopes"] = [
            s for s in rel["deduplication"]["scopes"]
            if (not v_f or s["venue"] == v_f)
            and (not m_f or s["market_type"] == m_f)
            and (not i_f or s["instrument_id"] == i_f)
        ]
    return rel


@router.get("/alerts", summary="Active alerts and recent alert state transitions classified by severity")
async def get_monitoring_alerts(
    severity: Optional[str] = Query(None, pattern="^(INFO|WARNING|CRITICAL)$"),
    category: Optional[str] = Query(None),
    limit: int = Query(100, ge=1, le=200),
    db: AsyncSession = Depends(get_db),
) -> Dict[str, Any]:
    """Evaluate current system alerts and return severity counts and recent incident history."""
    overview = await MonitoringService.build_overview(db, record_history=False)
    alerts = overview["alerts"]
    history = alert_evaluator.recent_history(limit=limit)
    if severity:
        alerts = [a for a in alerts if a["severity"] == severity]
        history = [a for a in history if a["severity"] == severity]
    if category:
        cat_low = category.strip().lower()
        alerts = [a for a in alerts if a["category"] == cat_low]
        history = [a for a in history if a["category"] == cat_low]
    return {
        "overall_status": overview["health"]["overall_status"],
        "alert_counts": overview["health"]["alert_counts"],
        "active": alerts[:limit],
        "history": history,
    }
