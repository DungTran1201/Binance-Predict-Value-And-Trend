"""Multi-Source Hot Ingestion Adapters using Template Method & Registry Patterns.

Provides additional live public WebSocket hot data sources beyond Binance Spot:
1. BinanceFuturesMarkPriceSource (ST-01B): Perpetual Futures mark price, index price,
   basis (bps), and funding rate (`wss://fstream.binance.com`).
2. CoinbaseTickerHotSource (ST-01C): Cross-venue L1 ticker, best bid/ask & spread
   (`wss://ws-feed.exchange.coinbase.com`).
"""

from abc import ABC, abstractmethod
import asyncio
from datetime import datetime, timezone
import json
import random
import time
from typing import Any, Dict, List, Optional
import httpx
import websockets

from backend.app.core.config import settings
from backend.app.core.database import AsyncSessionLocal
from backend.app.core.logging import get_logger
from backend.app.core.security import build_tls_ssl_context
from backend.app.core.metrics import (
    DLQ_EVENTS,
    EVENTS_RECEIVED,
    PROCESSING_FAILURES,
    RATE_LIMIT_EVENTS_TOTAL,
    RECONNECTS_TOTAL,
    record_venue_event_time,
)
from backend.app.models.governance import DeadLetterEvent
from backend.app.schemas.events import CanonicalMarketEvent
from backend.app.streaming.normalizer import (
    NormalizationError,
    normalize_binance_futures_mark_price,
    normalize_coinbase_ticker,
    subject_for_event,
    symbol_to_coinbase_product,
)
from backend.app.streaming.producer import BoundedEventProducer
from backend.app.streaming.telemetry import PipelineTelemetryTracker

logger = get_logger("HotSources")


class BaseWebSocketHotSource(ABC):
    """Template-Method base class for resilient public WebSocket hot data sources."""

    source_id: str
    display_name: str
    station_code: str
    stream_label: str
    venue: str = "binance"
    market_type: str = "spot"

    def __init__(
        self,
        producer: BoundedEventProducer,
        symbols: Optional[List[str]] = None,
        telemetry: Optional[PipelineTelemetryTracker] = None,
    ):
        self.producer = producer
        self.symbols = [s.upper() for s in (symbols or settings.streaming.symbols)]
        self.telemetry = telemetry

        self._running = False
        self._task: Optional[asyncio.Task] = None
        self._ws: Any = None

        self.connected = False
        self.active_endpoint: Optional[str] = None
        self.received_count = 0
        self.malformed_count = 0
        self.reconnect_count = 0
        self.rate_limit_count = 0
        self.last_event_time: Optional[datetime] = None
        self.last_error: Optional[str] = None

    @abstractmethod
    def build_urls(self) -> List[str]:
        """Return candidate WebSocket URLs in priority order."""

    @abstractmethod
    def normalize_payload(
        self, raw_dict: Dict[str, Any], ingestion_time: datetime
    ) -> Optional[CanonicalMarketEvent]:
        """Normalize raw JSON message; return None to ignore non-data control frames."""

    async def on_connected(self, ws: Any) -> None:
        """Optional post-handshake hook (e.g. send subscription frame)."""
        return None

    async def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._task = asyncio.create_task(self._run_loop(), name=f"hot_source_{self.source_id}")

    async def stop(self) -> None:
        self._running = False
        if self._ws is not None:
            try:
                await self._ws.close()
            except Exception:
                pass
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
        self.connected = False

    async def _record_malformed(self, raw_text: str, reason: str) -> None:
        self.malformed_count += 1
        DLQ_EVENTS.labels(
            venue=self.venue,
            market_type=self.market_type,
            stream=self.source_id,
            symbol="UNKNOWN",
            reason="normalization",
        ).inc()
        try:
            async with AsyncSessionLocal() as db:
                db.add(DeadLetterEvent(
                    subject=f"market.dlq.{self.source_id}",
                    stream_type=self.source_id,
                    symbol="UNKNOWN",
                    event_id=None,
                    payload_json=raw_text[:4000],
                    error_reason=reason[:1000],
                    delivery_count=1,
                    status="QUARANTINED",
                ))
                await db.commit()
        except Exception as exc:
            logger.error("Failed persisting malformed DLQ record for %s: %s", self.source_id, exc)

    async def _run_loop(self) -> None:
        urls = self.build_urls()
        backoff = settings.streaming.reconnect_min_sec
        attempt = 0

        while self._running:
            url = urls[attempt % len(urls)]
            attempt += 1
            try:
                logger.info("Connecting hot source %s (%s)...", self.display_name, self.station_code)
                ssl_ctx = build_tls_ssl_context() if url.startswith("wss://") else None
                async with websockets.connect(
                    url,
                    ssl=ssl_ctx,
                    open_timeout=10,
                    ping_interval=20,
                    ping_timeout=20,
                    max_queue=64,
                ) as ws:
                    self._ws = ws
                    await self.on_connected(ws)
                    self.connected = True
                    self.active_endpoint = url.split("?")[0]
                    self.last_error = None
                    backoff = settings.streaming.reconnect_min_sec
                    logger.info("Connected hot source %s at %s", self.display_name, self.active_endpoint)

                    async for raw_frame in ws:
                        if not self._running:
                            break
                        t_rx0 = time.perf_counter()
                        ing_ts = datetime.now(timezone.utc).replace(tzinfo=None)
                        try:
                            raw_dict = json.loads(raw_frame)
                        except json.JSONDecodeError as json_exc:
                            if self.telemetry:
                                self.telemetry.record_stage_error("ws_ingest")
                            await self._record_malformed(str(raw_frame), str(json_exc))
                            continue
                        if self.telemetry:
                            self.telemetry.record_stage("ws_ingest", (time.perf_counter() - t_rx0) * 1000.0)

                        t_norm0 = time.perf_counter()
                        try:
                            event = self.normalize_payload(raw_dict, ing_ts)
                            if event is None:
                                continue
                            subject = subject_for_event(event)
                            payload_bytes = event.model_dump_json().encode("utf-8")
                        except NormalizationError as norm_exc:
                            if self.telemetry:
                                self.telemetry.record_stage_error("normalize")
                            await self._record_malformed(str(raw_frame), str(norm_exc))
                            continue
                        if self.telemetry:
                            self.telemetry.record_stage("normalize", (time.perf_counter() - t_norm0) * 1000.0)

                        self.received_count += 1
                        self.last_event_time = ing_ts
                        EVENTS_RECEIVED.labels(
                            venue=event.venue,
                            market_type=event.market_type,
                            stream=event.event_type,
                            symbol=event.symbol,
                        ).inc()
                        record_venue_event_time(event.venue, event.market_type, event.symbol, event.event_type, event.event_time)

                        await self.producer.enqueue(
                            subject=subject,
                            payload=payload_bytes,
                            msg_id=event.event_id,
                            symbol=event.symbol,
                            stream_label=event.event_type,
                            venue=event.venue,
                            market_type=event.market_type,
                        )

                if self._running:
                    self.connected = False
                    self._ws = None
                    self.reconnect_count += 1
                    RECONNECTS_TOTAL.labels(venue=self.venue, source=self.source_id).inc()
                    await asyncio.sleep(min(backoff, settings.streaming.reconnect_max_sec))
            except asyncio.CancelledError:
                break
            except Exception as exc:
                self.connected = False
                self._ws = None
                self.reconnect_count += 1
                RECONNECTS_TOTAL.labels(venue=self.venue, source=self.source_id).inc()
                self.last_error = f"{type(exc).__name__}"
                PROCESSING_FAILURES.labels(stage=self.source_id).inc()
                jitter = random.uniform(0.1, 0.7)
                sleep_sec = min(backoff + jitter, settings.streaming.reconnect_max_sec)
                logger.warning("Hot source %s disconnected (%s); retrying in %.1fs", self.source_id, exc, sleep_sec)
                await asyncio.sleep(sleep_sec)
                backoff = min(backoff * 2.0, settings.streaming.reconnect_max_sec)
            finally:
                self.connected = False
                self._ws = None

    def stats(self) -> Dict[str, Any]:
        return {
            "source_id": self.source_id,
            "name": self.display_name,
            "station_code": self.station_code,
            "stream_type": self.stream_label,
            "venue": self.venue,
            "market_type": self.market_type,
            "connected": self.connected,
            "endpoint": self.active_endpoint,
            "symbols": self.symbols,
            "received_count": self.received_count,
            "malformed_count": self.malformed_count,
            "reconnect_count": self.reconnect_count,
            "rate_limit_count": self.rate_limit_count,
            "last_event_time": self.last_event_time.isoformat() if self.last_event_time else None,
            "last_error": self.last_error,
        }


class BinanceFuturesMarkPriceSource(BaseWebSocketHotSource):
    """Hot Source 2: Binance USD-M Futures Perpetual Mark Price & Funding Rate (1s WS + REST fallback)."""

    source_id = "binance_futures_ws"
    display_name = "Binance Futures Mark & Funding"
    station_code = "ST-01B"
    stream_label = "markPrice@1s"
    venue = "binance"
    market_type = "perpetual_futures"
    _rest_url = "https://fapi.binance.com/fapi/v1/premiumIndex"

    def build_urls(self) -> List[str]:
        base = settings.streaming.binance_futures_ws_url.rstrip("/")
        streams = "/".join(f"{s.lower()}@markPrice@1s" for s in self.symbols)
        return [f"{base}/stream?streams={streams}"]

    def normalize_payload(
        self, raw_dict: Dict[str, Any], ingestion_time: datetime
    ) -> Optional[CanonicalMarketEvent]:
        return normalize_binance_futures_mark_price(raw_dict, ingestion_time=ingestion_time)

    async def _emit_normalized(self, raw_dict: Dict[str, Any], ing_ts: datetime) -> None:
        t_norm0 = time.perf_counter()
        event = self.normalize_payload(raw_dict, ing_ts)
        if event is None:
            return
        subject = subject_for_event(event)
        payload_bytes = event.model_dump_json().encode("utf-8")
        if self.telemetry:
            self.telemetry.record_stage("normalize", (time.perf_counter() - t_norm0) * 1000.0)
        self.received_count += 1
        self.last_event_time = ing_ts
        EVENTS_RECEIVED.labels(
            venue=event.venue,
            market_type=event.market_type,
            stream=event.event_type,
            symbol=event.symbol,
        ).inc()
        record_venue_event_time(event.venue, event.market_type, event.symbol, event.event_type, event.event_time)
        await self.producer.enqueue(
            subject=subject,
            payload=payload_bytes,
            msg_id=event.event_id,
            symbol=event.symbol,
            stream_label=event.event_type,
            venue=event.venue,
            market_type=event.market_type,
        )

    async def _poll_premium_index_loop(self) -> None:
        """Stream live Mark Price & Funding Rate via HTTPS /fapi/v1/premiumIndex when WS push stalls."""
        self.active_endpoint = self._rest_url
        logged_connected = False
        ssl_ctx = build_tls_ssl_context()
        async with httpx.AsyncClient(timeout=5.0, verify=ssl_ctx) as client:
            while self._running:
                try:
                    t_rx0 = time.perf_counter()
                    resp = await client.get(self._rest_url)
                    if resp.status_code == 429:
                        self.rate_limit_count += 1
                        RATE_LIMIT_EVENTS_TOTAL.labels(venue=self.venue, endpoint="fapi_premiumIndex").inc()
                        self.last_error = "HTTP 429 rate limited"
                    elif resp.status_code == 200:
                        if not logged_connected:
                            self.connected = True
                            self.last_error = None
                            logged_connected = True
                            logger.info(
                                "Connected hot source %s (%s) via live HTTPS feed at %s",
                                self.display_name,
                                self.station_code,
                                self._rest_url,
                            )
                        if self.telemetry:
                            self.telemetry.record_stage("ws_ingest", (time.perf_counter() - t_rx0) * 1000.0)
                        ing_ts = datetime.now(timezone.utc).replace(tzinfo=None)
                        items = resp.json()
                        target_syms = set(self.symbols)
                        if isinstance(items, list):
                            for item in items:
                                if str(item.get("symbol", "")).upper() in target_syms:
                                    await self._emit_normalized(item, ing_ts)
                        elif isinstance(items, dict):
                            await self._emit_normalized(items, ing_ts)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    self.last_error = f"{type(exc).__name__}"
                    PROCESSING_FAILURES.labels(stage=self.source_id).inc()
                await asyncio.sleep(2.0)

    async def _run_loop(self) -> None:
        url = self.build_urls()[0]
        logger.info("Connecting hot source %s (%s)...", self.display_name, self.station_code)
        try:
            ssl_ctx = build_tls_ssl_context() if url.startswith("wss://") else None
            async with websockets.connect(
                url,
                ssl=ssl_ctx,
                open_timeout=3.0,
                close_timeout=1.0,
                ping_interval=20,
                ping_timeout=20,
                max_queue=64,
            ) as ws:
                self._ws = ws
                first_frame = await asyncio.wait_for(ws.recv(), timeout=2.0)
                self.connected = True
                self.active_endpoint = url.split("?")[0]
                self.last_error = None
                logger.info("Connected hot source %s at %s", self.display_name, self.active_endpoint)
                ing_ts = datetime.now(timezone.utc).replace(tzinfo=None)
                await self._emit_normalized(json.loads(first_frame), ing_ts)
                async for raw_frame in ws:
                    if not self._running:
                        break
                    ing_ts = datetime.now(timezone.utc).replace(tzinfo=None)
                    await self._emit_normalized(json.loads(raw_frame), ing_ts)
                return
        except asyncio.CancelledError:
            return
        except Exception as exc:
            logger.info("Futures WS stream silent/unavailable (%s); switching to live HTTPS premiumIndex feed.", type(exc).__name__)
        await self._poll_premium_index_loop()


class CoinbaseTickerHotSource(BaseWebSocketHotSource):
    """Hot Source 3: Coinbase Exchange Public WebSocket Spot Ticker (L1 Bid/Ask)."""

    source_id = "coinbase_ws"
    display_name = "Coinbase Exchange Ticker"
    station_code = "ST-01C"
    stream_label = "ticker"
    venue = "coinbase"
    market_type = "spot"

    def build_urls(self) -> List[str]:
        return [settings.streaming.coinbase_ws_url.rstrip("/")]

    async def on_connected(self, ws: Any) -> None:
        products = [symbol_to_coinbase_product(s) for s in self.symbols]
        await ws.send(json.dumps({
            "type": "subscribe",
            "product_ids": products,
            "channels": ["ticker"],
        }))

    def normalize_payload(
        self, raw_dict: Dict[str, Any], ingestion_time: datetime
    ) -> Optional[CanonicalMarketEvent]:
        return normalize_coinbase_ticker(raw_dict, ingestion_time=ingestion_time)

    def stats(self) -> Dict[str, Any]:
        payload = super().stats()
        payload["symbols"] = [symbol_to_coinbase_product(s) for s in self.symbols]
        return payload


class HotSourceRegistry:
    """Registry coordinating lifecycle and telemetry across pluggable hot sources."""

    def __init__(self, sources: Optional[List[BaseWebSocketHotSource]] = None):
        self._sources: List[BaseWebSocketHotSource] = list(sources or [])

    def register(self, source: BaseWebSocketHotSource) -> None:
        self._sources.append(source)

    @property
    def sources(self) -> List[BaseWebSocketHotSource]:
        return list(self._sources)

    async def start_all(self) -> None:
        for src in self._sources:
            await src.start()

    async def stop_all(self) -> None:
        for src in self._sources:
            await src.stop()

    def stats_list(self) -> List[Dict[str, Any]]:
        return [src.stats() for src in self._sources]

    def total_received(self) -> int:
        return sum(src.received_count for src in self._sources)

    def any_connected(self) -> bool:
        return any(src.connected for src in self._sources)
