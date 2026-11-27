"""Comprehensive tests for System Observability, Resource Monitoring, Bounded History & Alerts."""

from datetime import datetime, timedelta, timezone
from pathlib import Path
import time
import httpx
from httpx import ASGITransport
import pytest
import pytest_asyncio

from backend.app.core.config import settings
from backend.app.core.database import get_db
from backend.app.core.metrics import (
    REGISTRY,
    EVENTS_RECEIVED,
    record_venue_event_time,
)
import backend.app.core.metrics as metrics_mod
from backend.app.main import app
from backend.app.models.governance import DeadLetterEvent, ProcessedEvent, StreamCheckpoint
from backend.app.models.lake import BatchLedger
from backend.app.models.market import Kline, SyncCheckpoint
from backend.app.models.observability import TelemetrySample
from backend.app.monitoring.health_and_alerts import AlertEvaluator, HealthAggregator
from backend.app.monitoring.sampler import TelemetrySampler
from backend.app.monitoring.service import reset_monitoring_state
from backend.app.monitoring.storage_monitor import StorageMonitor
from backend.app.storage.duckdb_engine import get_duckdb_stats, open_bounded_duckdb


@pytest_asyncio.fixture(scope="function")
async def mon_client(test_db):
    async def override_get_db():
        yield test_db

    app.dependency_overrides[get_db] = override_get_db
    transport = ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac
    app.dependency_overrides.clear()


def test_health_aggregator_and_alert_evaluator_states():
    """HealthAggregator distinguishes CRITICAL, RECOVERING, STALE, DEGRADED, and HEALTHY without hardcoding."""
    ev = AlertEvaluator()
    base_res = {
        "profile": "lite",
        "measured": {
            "process_rss_mb": 120.0,
            "budget_utilization_pct": 26.7,
            "host_ram_available_mb": 2048.0,
            "host_ram_used_pct": 65.0,
            "host_cpu_percent": 12.0,
            "disk_free_gb": 50.0,
            "disk_used_pct": 40.0,
        },
        "workers": {"status": "UNAVAILABLE", "active_workers": 0, "workers": {}},
    }
    base_stream = {
        "streaming_enabled": False,
        "broker": {"connected": True, "messages": 10, "total_consumer_lag": 0},
        "queue": {"queue_depth": 0, "queue_maxsize": 1000, "occupancy_pct": 0.0, "backpressure_active": False},
        "sources": [],
        "freshness": [],
    }
    base_storage = {"layers": [{"layer": "bronze", "size_mb": 10.0, "cap_mb": 256.0, "utilization_pct": 3.9}]}
    base_rel = {
        "dlq": {"quarantined": 0},
        "batches": {"failed_count": 0, "commit_failure_count": 0},
        "gaps": {"total_detected_gaps": 0, "active_backfills": []},
        "staging_orphans": {"count": 0},
        "recovery": {"last_batch_state": "ACKED"},
    }

    # 1. Healthy baseline
    alerts_ok = ev.evaluate(db_connected=True, resources=base_res, streaming=base_stream, storage=base_storage, reliability=base_rel)
    agg_ok = HealthAggregator.aggregate(db_connected=True, resources=base_res, streaming=base_stream, reliability=base_rel, alerts=alerts_ok)
    assert agg_ok["overall_status"] == "HEALTHY"
    assert agg_ok["dependencies"]["database"]["status"] == "HEALTHY"

    # 2. Recovering state during active backfill even when DB is up
    rel_rec = dict(base_rel, gaps={"total_detected_gaps": 2, "active_backfills": [{"symbol": "BTCUSDT"}]})
    alerts_rec = ev.evaluate(db_connected=True, resources=base_res, streaming=base_stream, storage=base_storage, reliability=rel_rec)
    agg_rec = HealthAggregator.aggregate(db_connected=True, resources=base_res, streaming=base_stream, reliability=rel_rec, alerts=alerts_rec)
    assert agg_rec["overall_status"] == "RECOVERING"
    assert any(a["alert_id"] == "ALT-GAP-01" and a["severity"] == "WARNING" for a in alerts_rec)

    # 3. Stale stream freshness without crash -> STALE
    stream_stale = dict(base_stream, freshness=[{"venue": "coinbase", "market_type": "spot", "symbol": "BTCUSD", "stream": "exchangeTicker", "age_sec": 180.0, "status": "STALE"}])
    alerts_stale = ev.evaluate(db_connected=True, resources=base_res, streaming=stream_stale, storage=base_storage, reliability=base_rel)
    agg_stale = HealthAggregator.aggregate(db_connected=True, resources=base_res, streaming=stream_stale, reliability=base_rel, alerts=alerts_stale)
    assert agg_stale["overall_status"] == "STALE"

    # 4. Degraded on DLQ growth / warning budget
    res_warn = dict(base_res, measured=dict(base_res["measured"], budget_utilization_pct=84.0))
    alerts_deg = ev.evaluate(db_connected=True, resources=res_warn, streaming=base_stream, storage=base_storage, reliability=base_rel)
    agg_deg = HealthAggregator.aggregate(db_connected=True, resources=res_warn, streaming=base_stream, reliability=base_rel, alerts=alerts_deg)
    assert agg_deg["overall_status"] == "DEGRADED"
    assert any(a["alert_id"] == "ALT-MEM-01" and a["severity"] == "WARNING" for a in alerts_deg)

    # 5. Critical on DB failure
    alerts_crit = ev.evaluate(db_connected=False, resources=base_res, streaming=base_stream, storage=base_storage, reliability=base_rel)
    agg_crit = HealthAggregator.aggregate(db_connected=False, resources=base_res, streaming=base_stream, reliability=base_rel, alerts=alerts_crit)
    assert agg_crit["overall_status"] == "CRITICAL"


@pytest.mark.asyncio
async def test_monitoring_endpoints_multi_venue_reliability_and_no_lake_scans(
    mon_client, test_db, isolated_data_dir: Path, monkeypatch
):
    """Monitoring APIs isolate venues, surface dedup/DLQ/batches, and never run rglob on API requests."""
    reset_monitoring_state()
    now = datetime.now(timezone.utc).replace(tzinfo=None)

    test_db.add(StreamCheckpoint(
        consumer_name="medallion_lite_consumer",
        venue="coinbase",
        market_type="spot",
        instrument_id="BTC-USD",
        subject="market.ticker.coinbase.spot.BTC-USD",
        symbol="BTCUSD",
        stream_type="exchangeTicker",
        last_event_time=now - timedelta(seconds=2),
        last_stream_seq=410,
        processed_count=25,
        error_count=0,
        status="ACTIVE",
    ))
    test_db.add(ProcessedEvent(
        event_id="coinbase:spot:exchangeTicker:BTC-USD:9001",
        venue="coinbase",
        market_type="spot",
        instrument_id="BTC-USD",
        event_type="exchangeTicker",
        batch_id="batch-1",
    ))
    test_db.add(BatchLedger(
        batch_id="batch-1",
        batch_type="STREAM_MICROBATCH",
        producer_name="medallion_lite_consumer",
        symbol="MULTI",
        idempotency_key="idem-1",
        status="COMMITTED",
        records_received=25,
        records_written=25,
        records_rejected=0,
        committed_at=now,
    ))
    test_db.add(DeadLetterEvent(
        subject="market.ticker.coinbase.spot.BTC-USD",
        stream_type="exchangeTicker",
        symbol="BTCUSD",
        event_id="bad-1",
        payload_json="{}",
        error_reason="invalid price",
        delivery_count=1,
        status="QUARANTINED",
    ))
    test_db.add(SyncCheckpoint(
        venue="binance",
        market_type="spot",
        instrument_id="BTCUSDT",
        symbol="BTCUSDT",
        timeframe="1h",
        total_candles=100,
        last_close_time=now,
        last_sync_status="SUCCESS",
        completeness_status="COMPLETE",
        detected_gaps_count=0,
    ))
    await test_db.commit()

    scan_calls = 0

    def spy_scan(base: Path):
        nonlocal scan_calls
        scan_calls += 1
        return {k: 0 for k in ("bronze", "silver", "gold", "nats", "dlq", "models", "checkpoints", "warehouse", "tmp", "metadata_db", "metadata_wal")}

    monkeypatch.setattr(metrics_mod, "_scan_storage_layers", spy_scan)

    # Call /monitoring/overview multiple times; must NOT execute synchronous/heavy rglob scans!
    res1 = await mon_client.get("/api/v1/monitoring/overview?venue=coinbase&instrument_id=BTC-USD")
    assert res1.status_code == 200
    assert scan_calls == 0
    body = res1.json()
    assert body["filters_applied"]["venue"] == "coinbase"
    assert len(body["reliability"]["stream_checkpoints"]) == 1
    assert body["reliability"]["stream_checkpoints"][0]["instrument_id"] == "BTC-USD"
    assert body["reliability"]["deduplication"]["persistent_total"] == 1
    assert body["reliability"]["batches"]["status_counts"]["COMMITTED"] == 1
    assert body["reliability"]["dlq"]["quarantined"] == 1
    assert any(a["alert_id"] == "ALT-DLQ-01" for a in body["alerts"])

    # Verify /governance/checkpoints exposes multi-venue fields
    res_ckpt = await mon_client.get("/api/v1/governance/checkpoints?venue=coinbase")
    assert res_ckpt.status_code == 200
    ckpts = res_ckpt.json()
    assert len(ckpts) == 1
    assert ckpts[0]["venue"] == "coinbase"
    assert ckpts[0]["market_type"] == "spot"
    assert ckpts[0]["instrument_id"] == "BTC-USD"

    # Background reconciliation scans off-event-loop once when scheduled
    await StorageMonitor.reconcile_async(data_dir=isolated_data_dir, force=True)
    assert scan_calls == 1


@pytest.mark.asyncio
async def test_bounded_telemetry_history_and_retention(test_db, monkeypatch):
    """TelemetrySampler enforces both in-memory ring buffer cap and SQL max_rows retention."""
    monkeypatch.setattr(settings.observability, "telemetry_sample_interval_sec", 0.0)
    monkeypatch.setattr(settings.observability, "telemetry_sql_interval_sec", 0.0)
    monkeypatch.setattr(settings.observability, "telemetry_sql_max_rows", 5)

    sampler = TelemetrySampler(maxlen=4)
    dummy_res = {
        "profile": "lite",
        "measured": {
            "process_rss_mb": 100.0,
            "budget_utilization_pct": 22.2,
            "process_cpu_percent": 1.5,
            "host_cpu_percent": 10.0,
            "host_ram_used_pct": 55.0,
            "host_ram_available_mb": 3000.0,
            "disk_used_pct": 40.0,
            "disk_free_gb": 50.0,
        },
    }
    dummy_stream = {"events_received": 100, "events_consumed": 90, "broker": {"messages": 10, "total_consumer_lag": 0}, "queue": {"queue_depth": 1}, "consumer": {"dlq_count": 0}}
    dummy_storage = {"storage_mb": {"bronze": 1.0, "silver": 2.0, "gold": 0.5, "nats": 0.5, "metadata_db": 0.2, "metadata_wal": 0.0, "warehouse": 0.0, "dlq": 0.0, "tmp": 0.0}}

    for i in range(7):
        dummy_stream["events_received"] = 100 + i * 10
        s = sampler.record_tick(
            health_status="HEALTHY",
            resources=dummy_res,
            streaming=dummy_stream,
            storage=dummy_storage,
            active_alerts=0,
            force=True,
        )
        assert s is not None
        await sampler.persist_sample_if_due(test_db, s, force=True)

    # Ring buffer strictly bounded to maxlen=4
    assert len(sampler.ring_samples(minutes=60, limit=50)) == 4
    # SQL table strictly bounded to telemetry_sql_max_rows=5
    sql_rows = await TelemetrySampler.query_sql_history(test_db, minutes=60, limit=50)
    assert len(sql_rows) == 5


def test_prometheus_multi_venue_labels_and_duckdb_telemetry(isolated_data_dir: Path):
    """Prometheus exports multi-venue labels cleanly and DuckDB tracks query execution telemetry."""
    EVENTS_RECEIVED.labels(venue="coinbase", market_type="spot", stream="exchangeTicker", symbol="BTCUSD").inc()
    record_venue_event_time("coinbase", "spot", "BTCUSD", "exchangeTicker", datetime.now(timezone.utc) - timedelta(seconds=15))
    val = REGISTRY.get_sample_value(
        "platform_events_received_total",
        {"venue": "coinbase", "market_type": "spot", "stream": "exchangeTicker", "symbol": "BTCUSD"},
    )
    assert val is not None and val >= 1.0

    with open_bounded_duckdb() as conn:
        conn.execute("SELECT 42").fetchall()
    dstats = get_duckdb_stats(data_root=isolated_data_dir)
    assert dstats["query_count"] >= 1
    assert dstats["last_query_ms"] is not None


@pytest.mark.asyncio
async def test_monitoring_overhead_latency_budget(mon_client, test_db):
    """Cached monitoring overview & resource collection remain fast and zero-blocking."""
    t0 = time.perf_counter()
    for _ in range(5):
        r = await mon_client.get("/api/v1/monitoring/overview")
        assert r.status_code == 200
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    # 5 calls must finish comfortably under 1500ms total on SQLite
    assert elapsed_ms < 1500.0
