"""Phase 1 Data Reliability & Data Correctness Regression & Integration Tests.

Covers:
1. Canonical Data Contract (venue, market_type, instrument_id, base_asset, quote_asset, price_type, USD vs USDT isolation)
2. Event Identity & NATS Subject collision avoidance across venues/markets
3. Bronze raw vendor payload provenance & non-hardcoded venue partitioning
4. Silver Parquet & SQL Kline multi-venue isolation (no overwrite across venues/markets)
5. Processing state isolation (IncrementalAnalyticsEngine & StreamCheckpoint)
6. Persistent deduplication across restarts, SQL commit failure rollback, and DLQ replay
7. Data Quality checks for source identity, quote currency, duplicates, and financial validity
"""

from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from backend.app.core.database import Base
from backend.app.models.governance import DeadLetterEvent, ProcessedEvent, StreamCheckpoint
from backend.app.models.market import Kline, Symbol
from backend.app.services.data_quality_service import DataQualityService
from backend.app.storage.local import LocalStorageBackend
from backend.app.storage.medallion import MedallionStorageManager
from backend.app.streaming.broker import InMemoryBroker
from backend.app.streaming.consumers import MedallionStreamConsumer
from backend.app.streaming.normalizer import (
    normalize_binance_futures_mark_price,
    normalize_binance_ws_payload,
    normalize_coinbase_ticker,
    subject_for_event,
)
from ml.incremental_analytics import IncrementalAnalyticsEngine


def test_canonical_contract_usd_vs_usdt_and_event_identity():
    """USD and USDT must remain distinct; event_id and subject must include venue & market_type."""
    binance_spot = normalize_binance_ws_payload({
        "e": "aggTrade",
        "E": 1719792000000,
        "s": "BTCUSDT",
        "a": 5001,
        "p": "65000.0",
        "q": "0.1",
        "T": 1719792000000,
        "m": False,
    })
    coinbase_spot = normalize_coinbase_ticker({
        "type": "ticker",
        "sequence": 5001,
        "product_id": "BTC-USD",
        "price": "65050.0",
        "best_bid": "65045.0",
        "best_ask": "65055.0",
        "time": "2026-11-27T08:00:00Z",
    })
    futures_mark = normalize_binance_futures_mark_price({
        "e": "markPriceUpdate",
        "E": 1719792000000,
        "s": "BTCUSDT",
        "p": "65020.0",
        "i": "65005.0",
        "r": "0.0001",
    })

    assert coinbase_spot is not None
    assert binance_spot.quote_asset == "USDT"
    assert coinbase_spot.quote_asset == "USD"
    assert coinbase_spot.symbol == "BTCUSD"
    assert coinbase_spot.instrument_id == "BTC-USD"
    assert binance_spot.price_type == "last_trade"
    assert futures_mark.price_type == "mark"
    assert futures_mark.market_type == "perpetual_futures"

    # Raw payload provenance preserved
    assert binance_spot.raw_payload is not None
    assert coinbase_spot.raw_payload is not None
    assert futures_mark.raw_payload is not None

    # Collision-free IDs & subjects
    ids = {binance_spot.event_id, coinbase_spot.event_id, futures_mark.event_id}
    subjects = {
        subject_for_event(binance_spot),
        subject_for_event(coinbase_spot),
        subject_for_event(futures_mark),
    }
    assert len(ids) == 3
    assert len(subjects) == 3
    assert "binance.spot.BTCUSDT" in subject_for_event(binance_spot)
    assert "coinbase.spot.BTC-USD" in subject_for_event(coinbase_spot)
    assert "binance.perpetual_futures.BTCUSDT" in subject_for_event(futures_mark)


def test_bronze_and_silver_multi_venue_isolation(tmp_path: Path):
    """Bronze and Silver partitions must isolate venues/markets/instruments without hardcoded source=binance."""
    storage = LocalStorageBackend(tmp_path / "lake")
    medallion = MedallionStorageManager(storage)

    cb_evt = normalize_coinbase_ticker({
        "type": "ticker",
        "sequence": 77,
        "product_id": "BTC-USD",
        "price": "65100.0",
        "best_bid": "65099.0",
        "best_ask": "65101.0",
        "time": "2026-11-27T08:00:00Z",
    })
    assert cb_evt is not None
    b_res = medallion.write_bronze_batch(
        "exchangeTicker",
        cb_evt.symbol,
        [cb_evt.model_dump()],
        venue=cb_evt.venue,
        market_type=cb_evt.market_type,
        instrument_id=cb_evt.instrument_id,
    )
    assert "venue=coinbase/market=spot/" in b_res["key"]
    assert "instrument=BTC-USD/" in b_res["key"]
    assert "source=binance" not in b_res["key"]
    bronze_rows = medallion.read_bronze_records(prefix=b_res["key"])
    assert len(bronze_rows) == 1
    assert bronze_rows[0]["raw_payload"]["product_id"] == "BTC-USD"

    # Silver klines for two venues at the exact same timestamp must not overwrite
    ts_open = datetime(2026, 11, 27, 8, 0, 0)
    ts_close = datetime(2026, 11, 27, 8, 0, 59)
    medallion.write_silver_klines(
        "BTCUSDT",
        "1m",
        [{
            "venue": "binance",
            "market_type": "spot",
            "instrument_id": "BTCUSDT",
            "symbol": "BTCUSDT",
            "base_asset": "BTC",
            "quote_asset": "USDT",
            "price_type": "ohlcv_close",
            "timeframe": "1m",
            "open_time": ts_open,
            "close_time": ts_close,
            "open": 65000.0, "high": 65010.0, "low": 64990.0, "close": 65005.0, "volume": 10.0,
            "is_closed": True,
            "source": "binance_ws",
        }],
        venue="binance",
        market_type="spot",
        instrument_id="BTCUSDT",
    )
    medallion.write_silver_klines(
        "BTCUSD",
        "1m",
        [{
            "venue": "coinbase",
            "market_type": "spot",
            "instrument_id": "BTC-USD",
            "symbol": "BTCUSD",
            "base_asset": "BTC",
            "quote_asset": "USD",
            "price_type": "ohlcv_close",
            "timeframe": "1m",
            "open_time": ts_open,
            "close_time": ts_close,
            "open": 65200.0, "high": 65210.0, "low": 65190.0, "close": 65205.0, "volume": 5.0,
            "is_closed": True,
            "source": "coinbase_ws",
        }],
        venue="coinbase",
        market_type="spot",
        instrument_id="BTC-USD",
    )

    df_bin = medallion.read_silver_klines_df("BTCUSDT", "1m", venue="binance", market_type="spot", instrument_id="BTCUSDT")
    df_cb = medallion.read_silver_klines_df("BTCUSD", "1m", venue="coinbase", market_type="spot", instrument_id="BTC-USD")
    assert len(df_bin) == 1 and float(df_bin.iloc[0]["close"]) == 65005.0
    assert len(df_cb) == 1 and float(df_cb.iloc[0]["close"]) == 65205.0


def test_incremental_analytics_multi_venue_isolation(tmp_path: Path):
    """IncrementalAnalyticsEngine must isolate state by (venue, market_type, instrument_id, timeframe)."""
    eng = IncrementalAnalyticsEngine(checkpoint_dir=tmp_path / "ckpt", max_bars=50)
    st_spot = eng.get_or_create("BTCUSDT", "1m", venue="binance", market_type="spot", instrument_id="BTCUSDT")
    st_fut = eng.get_or_create("BTCUSDT", "1m", venue="binance", market_type="perpetual_futures", instrument_id="BTCUSDT")

    st_spot.update_closed_bar(datetime(2026, 11, 27, 8, 0), 65000, 65010, 64990, 65000, 1.0)
    st_fut.update_closed_bar(datetime(2026, 11, 27, 8, 0), 65100, 65110, 65090, 65100, 2.0)

    assert st_spot.last_close == 65000.0
    assert st_fut.last_close == 65100.0
    assert eng.save_checkpoints() == 2


@pytest.mark.asyncio
async def test_persistent_dedup_sql_failure_rollback_and_dlq_replay(tmp_path: Path):
    """Verify:
    1) SQL commit failure rolls back newly written files without deleting old Silver files.
    2) Retry commits atomically and persists ProcessedEvent.
    3) New consumer instance skips duplicate redelivery via persistent SQL ProcessedEvent.
    4) Quarantined DLQ records can be replayed cleanly.
    """
    engine = create_async_engine("sqlite+aiosqlite:///:memory:", echo=False)
    session_factory = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    async with session_factory() as db:
        db.add(Symbol(symbol="BTCUSDT", base_asset="BTC", quote_asset="USDT", is_active=True))
        await db.commit()

    broker = InMemoryBroker()
    await broker.connect()
    storage = LocalStorageBackend(tmp_path / "lake")
    medallion = MedallionStorageManager(storage)
    analytics = IncrementalAnalyticsEngine(checkpoint_dir=tmp_path / "ckpt", max_bars=50)

    consumer1 = MedallionStreamConsumer(
        broker=broker,
        durable_name="phase1_consumer",
        medallion=medallion,
        analytics_engine=analytics,
        session_factory=session_factory,
    )

    k1 = normalize_binance_ws_payload({
        "e": "kline",
        "E": 1719792060000,
        "s": "BTCUSDT",
        "k": {
            "t": 1719792000000, "T": 1719792059999, "s": "BTCUSDT", "i": "1m",
            "o": "65000", "c": "65100", "h": "65150", "l": "64950", "v": "10.0", "x": True,
        },
    })
    await broker.publish(subject_for_event(k1), k1.model_dump_json().encode("utf-8"))
    await consumer1.process_single_batch(batch_size=10, timeout=0.2)
    res1 = await consumer1.flush_microbatch()
    assert res1["state"] == "ACKED"

    existing_silver = storage.list_keys(prefix="silver", suffix=".parquet")
    assert len(existing_silver) == 1

    # Publish second closed bar & simulate SQL commit failure AFTER file write
    k2 = normalize_binance_ws_payload({
        "e": "kline",
        "E": 1719792120000,
        "s": "BTCUSDT",
        "k": {
            "t": 1719792060000, "T": 1719792119999, "s": "BTCUSDT", "i": "1m",
            "o": "65100", "c": "65200", "h": "65250", "l": "65050", "v": "12.0", "x": True,
        },
    })
    await broker.publish(subject_for_event(k2), k2.model_dump_json().encode("utf-8"))
    await consumer1.process_single_batch(batch_size=10, timeout=0.2)

    with patch.object(AsyncSession, "commit", side_effect=RuntimeError("simulated SQL outage")):
        with pytest.raises(RuntimeError, match="simulated SQL outage"):
            await consumer1.flush_microbatch()

    # Old Silver file MUST still exist and newly staged files MUST have been rolled back!
    after_fail_silver = storage.list_keys(prefix="silver", suffix=".parquet")
    assert after_fail_silver == existing_silver

    # Redelivery succeeds cleanly on next batch
    await consumer1.process_single_batch(batch_size=10, timeout=0.2)
    res2 = await consumer1.flush_microbatch()
    assert res2["state"] == "ACKED"

    async with session_factory() as db:
        pe_count = len((await db.execute(select(ProcessedEvent))).scalars().all())
        kline_count = len((await db.execute(select(Kline))).scalars().all())
        ckpt = (await db.execute(select(StreamCheckpoint))).scalar_one()
        assert pe_count == 2
        assert kline_count == 2
        assert ckpt.processed_count == 2

    # Simulate consumer restart with empty in-memory dedup cache & redelivery of k2
    consumer2 = MedallionStreamConsumer(
        broker=broker,
        durable_name="phase1_consumer",
        medallion=medallion,
        analytics_engine=analytics,
        session_factory=session_factory,
    )
    await broker.publish(subject_for_event(k2), k2.model_dump_json().encode("utf-8"))
    await consumer2.process_single_batch(batch_size=10, timeout=0.2)
    await consumer2.flush_microbatch()

    async with session_factory() as db:
        ckpt_after = (await db.execute(select(StreamCheckpoint))).scalar_one()
        # Persistent ProcessedEvent prevented double-counting!
        assert ckpt_after.processed_count == 2

        # Verify DLQ replay
        k3 = normalize_binance_ws_payload({
            "e": "kline",
            "E": 1719792180000,
            "s": "BTCUSDT",
            "k": {
                "t": 1719792120000, "T": 1719792179999, "s": "BTCUSDT", "i": "1m",
                "o": "65200", "c": "65300", "h": "65350", "l": "65150", "v": "8.0", "x": True,
            },
        })
        db.add(DeadLetterEvent(
            subject=subject_for_event(k3),
            stream_type="kline",
            symbol="BTCUSDT",
            event_id=k3.event_id,
            payload_json=k3.model_dump_json(),
            error_reason="transient_error",
            status="QUARANTINED",
        ))
        await db.commit()
        replayed = await consumer2.replay_dlq_events(db, limit=10)
        assert replayed == 1

    await consumer2.process_single_batch(batch_size=10, timeout=0.2)
    await consumer2.flush_microbatch()
    async with session_factory() as db:
        assert len((await db.execute(select(Kline))).scalars().all()) == 3

    await broker.close()
    await engine.dispose()


@pytest.mark.asyncio
async def test_phase1_data_quality_provenance_quote_and_ticker_rules():
    """Verify new DQ rules detect quote conflation, invalid bid/ask, and missing provenance."""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:", echo=False)
    session_factory = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    async with session_factory() as db:
        bad_run = await DataQualityService.evaluate_exchange_tickers(
            db,
            venue="coinbase",
            instrument_id="BTC-USD",
            tickers=[{
                "event_id": "dup-1",
                "venue": "coinbase",
                "instrument_id": "BTC-USD",
                "quote_asset": "USDT",  # Conflation!
                "price_type": "spot_ticker",
                "price": 65000.0,
                "best_bid": 65100.0,
                "best_ask": 65000.0,  # Inverted spread!
            }],
        )
        assert bad_run.status == "FAILED"
        assert bad_run.rules_failed >= 2

        good_run = await DataQualityService.evaluate_exchange_tickers(
            db,
            venue="coinbase",
            instrument_id="BTC-USD",
            tickers=[{
                "event_id": "ok-1",
                "venue": "coinbase",
                "instrument_id": "BTC-USD",
                "quote_asset": "USD",
                "price_type": "spot_ticker",
                "price": 65000.0,
                "best_bid": 64995.0,
                "best_ask": 65005.0,
            }],
        )
        assert good_run.status == "PASSED"

    await engine.dispose()
