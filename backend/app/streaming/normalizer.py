"""Normalize raw multi-venue WebSocket and REST payloads into canonical events."""

from datetime import datetime, timezone
from typing import Any, Dict, Optional
from pydantic import ValidationError

from backend.app.schemas.events import (
    CanonicalAggTradeEvent,
    CanonicalExchangeTickerEvent,
    CanonicalKlineEvent,
    CanonicalMarkPriceEvent,
    CanonicalMarketEvent,
    infer_base_quote,
    normalize_symbol_from_instrument,
)


class NormalizationError(ValueError):
    """Raised when an inbound market payload violates canonical schema or geometry."""


def _ms_to_utc_naive(ms: int) -> datetime:
    return datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc).replace(tzinfo=None)


def _iso_to_utc_naive(val: Any) -> datetime:
    if isinstance(val, datetime):
        return val.astimezone(timezone.utc).replace(tzinfo=None) if val.tzinfo else val
    dt = datetime.fromisoformat(str(val).replace("Z", "+00:00"))
    return dt.astimezone(timezone.utc).replace(tzinfo=None) if dt.tzinfo else dt


def symbol_to_coinbase_product(symbol: str) -> str:
    """Convert canonical symbol (e.g. BTCUSDT or BTCUSD) to Coinbase USD product_id (e.g. BTC-USD)."""
    sym = symbol.strip().upper()
    if "-" in sym:
        return sym
    if sym.endswith("USDT"):
        return f"{sym[:-4]}-USD"
    if sym.endswith("USD"):
        return f"{sym[:-3]}-USD"
    return sym


def normalize_binance_ws_payload(
    raw_msg: Dict[str, Any],
    ingestion_time: Optional[datetime] = None,
) -> CanonicalMarketEvent:
    """Convert raw Binance Spot WS JSON payload into canonical schema preserving provenance."""
    ing_ts = ingestion_time or datetime.now(timezone.utc).replace(tzinfo=None)
    payload = raw_msg.get("data", raw_msg) if isinstance(raw_msg, dict) else None
    if not isinstance(payload, dict):
        raise NormalizationError("WebSocket message payload is not a JSON object")

    event_type = payload.get("e")
    venue = "binance"
    market_type = "spot"

    try:
        if event_type == "aggTrade":
            instrument_id = str(payload["s"]).upper()
            base, quote = infer_base_quote(instrument_id)
            agg_id = int(payload["a"])
            price = float(payload["p"])
            qty = float(payload["q"])
            event_ms = int(payload["E"])
            trade_ms = int(payload["T"])
            return CanonicalAggTradeEvent(
                event_id=f"{venue}:{market_type}:aggTrade:{instrument_id}:{agg_id}",
                source="binance_ws",
                venue=venue,
                market_type=market_type,
                instrument_id=instrument_id,
                symbol=instrument_id,
                base_asset=base,
                quote_asset=quote,
                price_type="last_trade",
                agg_trade_id=agg_id,
                price=price,
                quantity=qty,
                quote_quantity=round(price * qty, 8),
                is_buyer_maker=bool(payload["m"]),
                event_time=_ms_to_utc_naive(event_ms),
                trade_time=_ms_to_utc_naive(trade_ms),
                ingestion_time=ing_ts,
                raw_payload=raw_msg,
            )

        if event_type == "kline":
            k = payload["k"]
            instrument_id = str(k.get("s") or payload["s"]).upper()
            base, quote = infer_base_quote(instrument_id)
            timeframe = str(k["i"]).lower()
            open_ms = int(k["t"])
            close_ms = int(k["T"])
            is_closed = bool(k["x"])
            event_ms = int(payload.get("E", close_ms))
            suffix = "closed" if is_closed else f"tick:{event_ms}"
            return CanonicalKlineEvent(
                event_id=f"{venue}:{market_type}:kline:{instrument_id}:{timeframe}:{open_ms}:{suffix}",
                source="binance_ws",
                venue=venue,
                market_type=market_type,
                instrument_id=instrument_id,
                symbol=instrument_id,
                base_asset=base,
                quote_asset=quote,
                price_type="ohlcv_close",
                timeframe=timeframe,
                open_time=_ms_to_utc_naive(open_ms),
                close_time=_ms_to_utc_naive(close_ms),
                open=float(k["o"]),
                high=float(k["h"]),
                low=float(k["l"]),
                close=float(k["c"]),
                volume=float(k["v"]),
                quote_asset_volume=float(k["q"]) if k.get("q") is not None else None,
                number_of_trades=int(k["n"]) if k.get("n") is not None else None,
                taker_buy_base_asset_volume=float(k["V"]) if k.get("V") is not None else None,
                taker_buy_quote_asset_volume=float(k["Q"]) if k.get("Q") is not None else None,
                is_closed=is_closed,
                event_time=_ms_to_utc_naive(event_ms),
                ingestion_time=ing_ts,
                raw_payload=raw_msg,
            )

        raise NormalizationError(f"Unsupported Binance event type: {event_type!r}")
    except (KeyError, TypeError, ValueError, ValidationError) as exc:
        raise NormalizationError(f"Failed to normalize Binance payload: {exc}") from exc


def normalize_binance_futures_mark_price(
    raw_msg: Dict[str, Any],
    ingestion_time: Optional[datetime] = None,
) -> CanonicalMarkPriceEvent:
    """Normalize Binance Futures `@markPrice@1s` WS or `/fapi/v1/premiumIndex` REST payload."""
    ing_ts = ingestion_time or datetime.now(timezone.utc).replace(tzinfo=None)
    payload = raw_msg.get("data", raw_msg) if isinstance(raw_msg, dict) else None
    if not isinstance(payload, dict):
        raise NormalizationError("Futures markPrice payload is not a JSON object")

    event_type = payload.get("e")
    is_ws = event_type == "markPriceUpdate"
    is_rest = "markPrice" in payload and "indexPrice" in payload and "symbol" in payload
    if not is_ws and not is_rest:
        raise NormalizationError(f"Unsupported Futures event type: {event_type!r}")

    venue = "binance"
    market_type = "perpetual_futures"

    try:
        if is_ws:
            instrument_id = str(payload["s"]).upper()
            mark_price = float(payload["p"])
            index_price = float(payload["i"])
            funding_rate = float(payload["r"])
            event_ms = int(payload["E"])
            settle_raw = payload.get("P")
            next_fund_ms = payload.get("T")
            src = "binance_futures_ws"
        else:
            instrument_id = str(payload["symbol"]).upper()
            mark_price = float(payload["markPrice"])
            index_price = float(payload["indexPrice"])
            funding_rate = float(payload["lastFundingRate"])
            event_ms = int(payload["time"])
            settle_raw = payload.get("estimatedSettlePrice")
            next_fund_ms = payload.get("nextFundingTime")
            src = "binance_futures_rest"

        base, quote = infer_base_quote(instrument_id)
        basis_bps = ((mark_price - index_price) / index_price) * 10000.0 if index_price > 0 else 0.0

        return CanonicalMarkPriceEvent(
            event_id=f"{venue}:{market_type}:markPrice:{instrument_id}:{event_ms}",
            source=src,
            venue=venue,
            market_type=market_type,
            instrument_id=instrument_id,
            symbol=instrument_id,
            base_asset=base,
            quote_asset=quote,
            price_type="mark",
            mark_price=mark_price,
            index_price=index_price,
            estimated_settle_price=float(settle_raw) if settle_raw is not None and float(settle_raw) > 0 else None,
            funding_rate=funding_rate,
            basis_bps=round(basis_bps, 4),
            next_funding_time=_ms_to_utc_naive(int(next_fund_ms)) if next_fund_ms else None,
            event_time=_ms_to_utc_naive(event_ms),
            ingestion_time=ing_ts,
            raw_payload=raw_msg,
        )
    except (KeyError, TypeError, ValueError, ValidationError) as exc:
        raise NormalizationError(f"Failed to normalize Futures markPrice payload: {exc}") from exc


def normalize_coinbase_ticker(
    raw_msg: Dict[str, Any],
    ingestion_time: Optional[datetime] = None,
) -> Optional[CanonicalExchangeTickerEvent]:
    """Normalize Coinbase Exchange WS `ticker` message without conflating USD with USDT."""
    ing_ts = ingestion_time or datetime.now(timezone.utc).replace(tzinfo=None)
    if not isinstance(raw_msg, dict):
        raise NormalizationError("Coinbase payload is not a JSON object")

    msg_type = raw_msg.get("type")
    if msg_type in {"subscriptions", "heartbeat"}:
        return None
    if msg_type != "ticker":
        raise NormalizationError(f"Unsupported Coinbase message type: {msg_type!r}")

    venue = "coinbase"
    market_type = "spot"

    try:
        product_id = str(raw_msg["product_id"]).upper()
        base, quote = infer_base_quote(product_id)
        canonical_symbol = normalize_symbol_from_instrument(product_id)
        price = float(raw_msg["price"])
        best_bid = float(raw_msg["best_bid"]) if raw_msg.get("best_bid") is not None else None
        best_ask = float(raw_msg["best_ask"]) if raw_msg.get("best_ask") is not None else None
        spread_bps: Optional[float] = None
        if best_bid is not None and best_ask is not None and price > 0:
            spread_bps = round(((best_ask - best_bid) / price) * 10000.0, 4)

        seq = raw_msg.get("sequence") or raw_msg.get("trade_id") or int(ing_ts.timestamp() * 1000)
        event_time = _iso_to_utc_naive(raw_msg["time"]) if raw_msg.get("time") else ing_ts

        return CanonicalExchangeTickerEvent(
            event_id=f"{venue}:{market_type}:exchangeTicker:{product_id}:{seq}",
            source="coinbase_ws",
            venue=venue,
            market_type=market_type,
            instrument_id=product_id,
            product_id=product_id,
            symbol=canonical_symbol,
            base_asset=base,
            quote_asset=quote,
            price_type="spot_ticker",
            price=price,
            best_bid=best_bid,
            best_ask=best_ask,
            spread_bps=spread_bps,
            volume_24h=float(raw_msg["volume_24h"]) if raw_msg.get("volume_24h") is not None else None,
            last_size=float(raw_msg["last_size"]) if raw_msg.get("last_size") is not None else None,
            event_time=event_time,
            ingestion_time=ing_ts,
            raw_payload=raw_msg,
        )
    except (KeyError, TypeError, ValueError, ValidationError) as exc:
        raise NormalizationError(f"Failed to normalize Coinbase ticker payload: {exc}") from exc


def subject_for_event(event: CanonicalMarketEvent) -> str:
    """Compute collision-free canonical NATS subject routing key including venue & market_type."""
    if isinstance(event, CanonicalAggTradeEvent):
        return f"market.aggtrade.{event.venue}.{event.market_type}.{event.instrument_id}"
    if isinstance(event, CanonicalKlineEvent):
        return f"market.kline.{event.venue}.{event.market_type}.{event.timeframe}.{event.instrument_id}"
    if isinstance(event, CanonicalMarkPriceEvent):
        return f"market.markprice.{event.venue}.{event.market_type}.{event.instrument_id}"
    return f"market.ticker.{event.venue}.{event.market_type}.{event.instrument_id}"
