"""Unit and integration tests for the 2 new live hot data sources (ST-01B & ST-01C)."""

from datetime import datetime, timezone
from pathlib import Path
import pytest
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from backend.app.core.database import Base
from backend.app.storage.local import LocalStorageBackend
from backend.app.storage.medallion import MedallionStorageManager
from backend.app.streaming.broker import InMemoryBroker
from backend.app.streaming.consumers import MedallionStreamConsumer
from backend.app.streaming.hot_sources import (
    BinanceFuturesMarkPriceSource,
    CoinbaseTickerHotSource,
    HotSourceRegistry,
)
from backend.app.streaming.normalizer import (
    NormalizationError,
    normalize_binance_futures_mark_price,
    normalize_coinbase_ticker,
    subject_for_event,
)
from backend.app.streaming.producer import BoundedEventProducer
from backend.app.streaming.runtime import StreamPlatformRuntime
from backend.app.streaming.ws_hub import WSBroadcastHub
from ml.incremental_analytics import IncrementalAnalyticsEngine


def test_normalize_binance_futures_mark_price_valid_and_invalid():
    """Verify Futures markPrice@1s normalization, basis bps calculation, and subject routing."""
    raw = {
        "stream": "btcusdt@markPrice@1s",
        "data": {
            "e": "markPriceUpdate",
            "E": 1719792000000,
            "s": "BTCUSDT",
            "p": "65100.00",
            "i": "65000.00",
            "P": "65050.00",
            "r": "0.00015000",
            "T": 1719820800000,
        },
    }
    evt = normalize_binance_futures_mark_price(raw)
    assert evt.event_type == "markPrice"
    assert evt.symbol == "BTCUSDT"
    assert evt.mark_price == 65100.0
    assert evt.index_price == 65000.0
    assert evt.funding_rate == pytest.approx(0.00015)
    assert evt.basis_bps == pytest.approx(15.3846, rel=1e-3)
    assert evt.venue == "binance"
    assert evt.market_type == "perpetual_futures"
    assert evt.price_type == "mark"
    assert evt.quote_asset == "USDT"
    assert subject_for_event(evt) == "market.markprice.binance.perpetual_futures.BTCUSDT"

    rest_evt = normalize_binance_futures_mark_price({
        "symbol": "ETHUSDT",
        "markPrice": "2502.50",
        "indexPrice": "2500.00",
        "estimatedSettlePrice": "2501.00",
        "lastFundingRate": "0.00012",
        "nextFundingTime": 1719820800000,
        "time": 1719792000000,
    })
    assert rest_evt.symbol == "ETHUSDT"
    assert rest_evt.basis_bps == pytest.approx(10.0, rel=1e-3)

    with pytest.raises(NormalizationError):
        normalize_binance_futures_mark_price({"e": "unknownEvent", "s": "BTCUSDT"})


def test_normalize_coinbase_ticker_valid_control_and_invalid():
    """Verify Coinbase ticker normalization, symbol mapping, spread bps, and control-frame skip."""
    assert normalize_coinbase_ticker({"type": "subscriptions", "channels": []}) is None

    raw = {
        "type": "ticker",
        "sequence": 99887766,
        "product_id": "BTC-USD",
        "price": "65000.00",
        "best_bid": "64993.50",
        "best_ask": "65006.50",
        "volume_24h": "12345.67",
        "last_size": "0.25",
        "time": "2026-11-27T08:00:00.000000Z",
    }
    evt = normalize_coinbase_ticker(raw)
    assert evt is not None
    assert evt.event_type == "exchangeTicker"
    assert evt.venue == "coinbase"
    assert evt.market_type == "spot"
    assert evt.instrument_id == "BTC-USD"
    assert evt.product_id == "BTC-USD"
    assert evt.symbol == "BTCUSD"
    assert evt.quote_asset == "USD"
    assert evt.price_type == "spot_ticker"
    assert evt.spread_bps == pytest.approx(2.0, rel=1e-3)
    assert subject_for_event(evt) == "market.ticker.coinbase.spot.BTC-USD"

    bad = dict(raw, best_bid="65100.00", best_ask="65000.00")
    with pytest.raises(NormalizationError):
        normalize_coinbase_ticker(bad)


@pytest.mark.asyncio
async def test_hot_sources_registry_and_consumer_pipeline(tmp_path: Path):
    """Verify HotSourceRegistry adapters flow through InMemoryBroker -> Consumer -> Bronze & WSBroadcastHub."""
    engine = create_async_engine("sqlite+aiosqlite:///:memory:", echo=False)
    session_factory = async_sessionmaker(engine, expire_on_commit=False, class_=AsyncSession)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    broker = InMemoryBroker()
    await broker.connect()
    producer = BoundedEventProducer(broker)
    ws_hub = WSBroadcastHub(coalesce_interval_ms=50)
    storage = LocalStorageBackend(tmp_path / "lake")
    medallion = MedallionStorageManager(storage)
    analytics = IncrementalAnalyticsEngine(checkpoint_dir=tmp_path / "ckpt", max_bars=100)

    registry = HotSourceRegistry([
        BinanceFuturesMarkPriceSource(producer=producer, symbols=["BTCUSDT"]),
        CoinbaseTickerHotSource(producer=producer, symbols=["BTCUSDT"]),
    ])
    stats = registry.stats_list()
    assert [s["station_code"] for s in stats] == ["ST-01B", "ST-01C"]

    consumer = MedallionStreamConsumer(
        broker=broker,
        durable_name="test_hot_sources",
        medallion=medallion,
        analytics_engine=analytics,
        ws_hub=ws_hub,
        session_factory=session_factory,
    )

    fut_evt = normalize_binance_futures_mark_price({
        "e": "markPriceUpdate",
        "E": int(datetime.now(timezone.utc).timestamp() * 1000),
        "s": "BTCUSDT",
        "p": "65120.0",
        "i": "65090.0",
        "r": "0.0001",
    })
    cb_evt = normalize_coinbase_ticker({
        "type": "ticker",
        "sequence": 123456,
        "product_id": "BTC-USD",
        "price": "65110.0",
        "best_bid": "65108.0",
        "best_ask": "65112.0",
        "time": datetime.now(timezone.utc).isoformat(),
    })
    assert cb_evt is not None

    await broker.publish(subject_for_event(fut_evt), fut_evt.model_dump_json().encode("utf-8"), msg_id=fut_evt.event_id)
    await broker.publish(subject_for_event(cb_evt), cb_evt.model_dump_json().encode("utf-8"), msg_id=cb_evt.event_id)

    processed = await consumer.process_single_batch(batch_size=10, timeout=0.2)
    assert processed == 2
    flush_res = await consumer.flush_microbatch()
    assert flush_res["bronze_records"] == 2
    assert "BTCUSDT" in ws_hub._pending_symbols
    assert "futures_mark" in ws_hub._pending_symbols["BTCUSDT"]
    assert "BTC-USD" in ws_hub._pending_symbols
    assert "coinbase_ticker" in ws_hub._pending_symbols["BTC-USD"]

    await broker.close()
    await engine.dispose()


@pytest.mark.asyncio
async def test_api_hot_sources_endpoint():
    """Verify /api/v1/streaming/hot-sources exposes all 3 configured hot sources."""
    import httpx
    from backend.app.main import app

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://testserver",
    ) as client:
        resp = await client.get("/api/v1/streaming/hot-sources")
    assert resp.status_code == 200
    body = resp.json()
    assert body["count"] == 3
    codes = {s["station_code"] for s in body["sources"]}
    assert codes == {"ST-01", "ST-01B", "ST-01C"}

    runtime = StreamPlatformRuntime(broker=InMemoryBroker())
    assert len(runtime.all_hot_sources_stats()) == 3
