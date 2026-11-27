"""Canonical versioned event schemas for streaming & Medallion ingestion."""

from datetime import datetime, timezone
from typing import Literal, Optional, Union
from pydantic import BaseModel, Field, model_validator

CANONICAL_EVENT_SCHEMA_VERSION = "1.0.0"


def ensure_utc_naive(dt: datetime) -> datetime:
    """Normalize datetime to UTC naive representation matching ORM models."""
    if dt.tzinfo is not None:
        return dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt


class CanonicalAggTradeEvent(BaseModel):
    """Canonical normalized aggregate trade event."""
    schema_version: str = Field(default=CANONICAL_EVENT_SCHEMA_VERSION)
    event_id: str
    event_type: Literal["aggTrade"] = "aggTrade"
    source: str = "binance_ws"
    symbol: str
    agg_trade_id: int = Field(ge=0)
    price: float = Field(gt=0.0)
    quantity: float = Field(ge=0.0)
    quote_quantity: float = Field(ge=0.0)
    is_buyer_maker: bool
    event_time: datetime
    trade_time: datetime
    ingestion_time: datetime

    @model_validator(mode="after")
    def _normalize_dates(self) -> "CanonicalAggTradeEvent":
        self.symbol = self.symbol.upper()
        self.event_time = ensure_utc_naive(self.event_time)
        self.trade_time = ensure_utc_naive(self.trade_time)
        self.ingestion_time = ensure_utc_naive(self.ingestion_time)
        return self


VALID_TIMEFRAMES = {"1m", "3m", "5m", "15m", "30m", "1h", "2h", "4h", "6h", "8h", "12h", "1d", "3d", "1w"}


class CanonicalKlineEvent(BaseModel):
    """Canonical normalized candlestick bar event (forming or closed)."""
    schema_version: str = Field(default=CANONICAL_EVENT_SCHEMA_VERSION)
    event_id: str
    event_type: Literal["kline"] = "kline"
    source: str = "binance_ws"
    symbol: str
    timeframe: str
    open_time: datetime
    close_time: datetime
    open: float = Field(gt=0.0)
    high: float = Field(gt=0.0)
    low: float = Field(gt=0.0)
    close: float = Field(gt=0.0)
    volume: float = Field(ge=0.0)
    quote_asset_volume: Optional[float] = Field(default=None, ge=0.0)
    number_of_trades: Optional[int] = Field(default=None, ge=0)
    taker_buy_base_asset_volume: Optional[float] = Field(default=None, ge=0.0)
    taker_buy_quote_asset_volume: Optional[float] = Field(default=None, ge=0.0)
    is_closed: bool
    event_time: datetime
    ingestion_time: datetime

    @model_validator(mode="after")
    def _validate_ohlc(self) -> "CanonicalKlineEvent":
        self.symbol = self.symbol.upper()
        self.timeframe = self.timeframe.lower()
        if self.timeframe not in VALID_TIMEFRAMES:
            raise ValueError(f"Unsupported timeframe: {self.timeframe!r}")
        self.open_time = ensure_utc_naive(self.open_time)
        self.close_time = ensure_utc_naive(self.close_time)
        if self.open_time > self.close_time:
            raise ValueError("open_time must not exceed close_time")
        self.event_time = ensure_utc_naive(self.event_time)
        self.ingestion_time = ensure_utc_naive(self.ingestion_time)
        if self.high < self.low or self.high < self.open or self.high < self.close:
            raise ValueError("OHLC geometry invalid: high must bound low, open, and close")
        if self.low > self.open or self.low > self.close:
            raise ValueError("OHLC geometry invalid: low must not exceed open or close")
        return self


class CanonicalMarkPriceEvent(BaseModel):
    """Canonical Binance Futures perpetual mark price, index price & funding rate event."""

    schema_version: str = Field(default=CANONICAL_EVENT_SCHEMA_VERSION)
    event_id: str
    event_type: Literal["markPrice"] = "markPrice"
    source: str = "binance_futures_ws"
    symbol: str
    mark_price: float = Field(gt=0.0)
    index_price: float = Field(gt=0.0)
    estimated_settle_price: Optional[float] = Field(default=None, gt=0.0)
    funding_rate: float
    basis_bps: float = 0.0
    next_funding_time: Optional[datetime] = None
    event_time: datetime
    ingestion_time: datetime

    @model_validator(mode="after")
    def _normalize_fields(self) -> "CanonicalMarkPriceEvent":
        self.symbol = self.symbol.upper()
        self.event_time = ensure_utc_naive(self.event_time)
        self.ingestion_time = ensure_utc_naive(self.ingestion_time)
        if self.next_funding_time is not None:
            self.next_funding_time = ensure_utc_naive(self.next_funding_time)
        return self


class CanonicalExchangeTickerEvent(BaseModel):
    """Canonical cross-venue spot ticker event (e.g. Coinbase Exchange L1 best bid/ask)."""

    schema_version: str = Field(default=CANONICAL_EVENT_SCHEMA_VERSION)
    event_id: str
    event_type: Literal["exchangeTicker"] = "exchangeTicker"
    source: str = "coinbase_ws"
    venue: str = "coinbase"
    product_id: str
    symbol: str
    price: float = Field(gt=0.0)
    best_bid: Optional[float] = Field(default=None, gt=0.0)
    best_ask: Optional[float] = Field(default=None, gt=0.0)
    spread_bps: Optional[float] = Field(default=None, ge=0.0)
    volume_24h: Optional[float] = Field(default=None, ge=0.0)
    last_size: Optional[float] = Field(default=None, ge=0.0)
    event_time: datetime
    ingestion_time: datetime

    @model_validator(mode="after")
    def _normalize_fields(self) -> "CanonicalExchangeTickerEvent":
        self.symbol = self.symbol.upper()
        self.venue = self.venue.lower()
        self.event_time = ensure_utc_naive(self.event_time)
        self.ingestion_time = ensure_utc_naive(self.ingestion_time)
        if self.best_bid is not None and self.best_ask is not None and self.best_bid > self.best_ask:
            raise ValueError("best_bid cannot exceed best_ask")
        return self


CanonicalMarketEvent = Union[
    CanonicalAggTradeEvent,
    CanonicalKlineEvent,
    CanonicalMarkPriceEvent,
    CanonicalExchangeTickerEvent,
]

