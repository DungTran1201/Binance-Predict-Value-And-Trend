"""Data Catalog, Governance, Checkpoints, and Retention Management endpoints."""

import asyncio
import json
from typing import Any, Dict, List, Optional
from fastapi import APIRouter, Depends, Query
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from backend.app.core.database import get_db
from backend.app.core.security import require_admin_if_configured
from backend.app.models.governance import StreamCheckpoint
from backend.app.services.governance_service import GovernanceService

router = APIRouter(prefix="/governance", tags=["Data Governance & Catalog"])


@router.get("/catalog", summary="Query persistent Medallion Data Catalog")
async def get_data_catalog(
    layer: Optional[str] = Query(None, description="Filter by layer: SOURCE, BRONZE, SILVER, GOLD, FEATURES, SERVING"),
    db: AsyncSession = Depends(get_db),
) -> List[Dict[str, Any]]:
    """Return persistent catalog metadata with schemas, row counts, byte sizes, and retention policies."""
    return await GovernanceService.list_catalog(db, layer=layer)


@router.get("/checkpoints", summary="Inspect durable multi-venue stream consumer checkpoints")
async def get_stream_checkpoints(
    venue: Optional[str] = Query(None),
    market_type: Optional[str] = Query(None),
    instrument_id: Optional[str] = Query(None),
    db: AsyncSession = Depends(get_db),
) -> List[Dict[str, Any]]:
    """List durable consumer offsets, venue/market/instrument identity, processed counts, and error counts."""
    stmt = select(StreamCheckpoint).order_by(StreamCheckpoint.updated_at.desc())
    if venue:
        stmt = stmt.where(StreamCheckpoint.venue == venue.strip().lower())
    if market_type:
        stmt = stmt.where(StreamCheckpoint.market_type == market_type.strip().lower())
    if instrument_id:
        stmt = stmt.where(StreamCheckpoint.instrument_id == instrument_id.strip().upper())
    res = await db.execute(stmt)
    rows = res.scalars().all()
    out: List[Dict[str, Any]] = []
    for r in rows:
        parsed_state = None
        if r.state_json:
            try:
                parsed_state = json.loads(r.state_json)
            except ValueError:
                parsed_state = {"raw": r.state_json}
        out.append({
            "id": r.id,
            "consumer_name": r.consumer_name,
            "venue": getattr(r, "venue", "binance"),
            "market_type": getattr(r, "market_type", "spot"),
            "instrument_id": getattr(r, "instrument_id", "") or r.symbol,
            "subject": r.subject,
            "symbol": r.symbol,
            "stream_type": r.stream_type,
            "last_event_time": r.last_event_time.isoformat() if r.last_event_time else None,
            "last_stream_seq": r.last_stream_seq,
            "processed_count": r.processed_count,
            "error_count": r.error_count,
            "status": r.status,
            "state": parsed_state,
            "updated_at": r.updated_at.isoformat(),
        })
    return out


@router.post("/retention/run", summary="Enforce configured Bronze/Silver/Gold disk retention policies")
async def run_retention_cleanup(_auth: None = Depends(require_admin_if_configured)) -> Dict[str, Any]:
    """Prune expired or over-budget Medallion files according to profile retention policy."""
    return await asyncio.to_thread(GovernanceService.enforce_retention)

