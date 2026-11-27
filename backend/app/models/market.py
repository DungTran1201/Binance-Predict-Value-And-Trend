"""Market data models: Symbols, Multi-Venue Kline candlesticks, and Sync Checkpoints."""

from datetime import datetime, timezone
from sqlalchemy import (
    BigInteger,
    Column,
    Integer,
    String,
    Float,
    DateTime,
    Boolean,
    UniqueConstraint,
    event,
)
from backend.app.core.database import Base
from backend.app.schemas.events import infer_base_quote


class Symbol(Base):
    """Registered cryptocurrency trading symbols."""
    __tablename__ = "symbols"

    id = Column(Integer, primary_key=True, autoincrement=True)
    symbol = Column(String(32), unique=True, nullable=False, index=True)
    base_asset = Column(String(16), nullable=False)
    quote_asset = Column(String(16), nullable=False)
    is_active = Column(Boolean, default=True, nullable=False)
    created_at = Column(DateTime, default=lambda: datetime.now(timezone.utc).replace(tzinfo=None), nullable=False)
    last_synced_at = Column(DateTime, nullable=True)


class Kline(Base):
    """Multi-venue OHLCV market candlestick records.

    Enforces uniqueness on (venue, market_type, instrument_id, timeframe, open_time)
    so identical symbols across different venues or market types never collide.
    """
    __tablename__ = "klines"

    id = Column(Integer, primary_key=True, autoincrement=True)
    venue = Column(String(32), default="binance", nullable=False, index=True)
    market_type = Column(String(32), default="spot", nullable=False, index=True)
    instrument_id = Column(String(32), default="", nullable=False, index=True)
    symbol = Column(String(32), nullable=False, index=True)
    base_asset = Column(String(16), nullable=True)
    quote_asset = Column(String(16), nullable=True)
    price_type = Column(String(24), default="ohlcv_close", nullable=False)
    timeframe = Column(String(16), nullable=False, index=True)
    open_time = Column(DateTime, nullable=False, index=True)
    close_time = Column(DateTime, nullable=False)

    open = Column(Float, nullable=False)
    high = Column(Float, nullable=False)
    low = Column(Float, nullable=False)
    close = Column(Float, nullable=False)
    volume = Column(Float, nullable=False)

    quote_asset_volume = Column(Float, nullable=True)
    number_of_trades = Column(Integer, nullable=True)
    taker_buy_base_asset_volume = Column(Float, nullable=True)
    taker_buy_quote_asset_volume = Column(Float, nullable=True)

    is_closed = Column(Boolean, default=True, nullable=False)
    created_at = Column(DateTime, default=lambda: datetime.now(timezone.utc).replace(tzinfo=None), nullable=False)

    __table_args__ = (
        UniqueConstraint(
            "venue",
            "market_type",
            "instrument_id",
            "timeframe",
            "open_time",
            name="uq_venue_mkt_inst_tf_opentime",
        ),
    )


class SyncCheckpoint(Base):
    """Checkpoints for incremental multi-venue sync and gap tracking."""
    __tablename__ = "sync_checkpoints"

    id = Column(Integer, primary_key=True, autoincrement=True)
    venue = Column(String(32), default="binance", nullable=False)
    market_type = Column(String(32), default="spot", nullable=False)
    instrument_id = Column(String(32), default="", nullable=False)
    symbol = Column(String(32), nullable=False)
    timeframe = Column(String(16), nullable=False)
    first_open_time = Column(DateTime, nullable=True)
    last_open_time = Column(DateTime, nullable=True)
    last_close_time = Column(DateTime, nullable=True)
    last_agg_trade_id = Column(BigInteger, nullable=True)
    total_candles = Column(Integer, default=0, nullable=False)
    last_sync_status = Column(String(32), default="IDLE", nullable=False)
    completeness_status = Column(String(24), default="UNPOPULATED", nullable=False)
    last_error = Column(String(512), nullable=True)
    detected_gaps_count = Column(Integer, default=0, nullable=False)
    updated_at = Column(DateTime, default=lambda: datetime.now(timezone.utc).replace(tzinfo=None), onupdate=lambda: datetime.now(timezone.utc).replace(tzinfo=None), nullable=False)

    __table_args__ = (
        UniqueConstraint(
            "venue",
            "market_type",
            "instrument_id",
            "timeframe",
            name="uq_checkpoint_venue_mkt_inst_tf",
        ),
    )


@event.listens_for(Kline, "init")
@event.listens_for(SyncCheckpoint, "init")
def _apply_multi_venue_defaults(target, args, kwargs) -> None:
    """Populate canonical multi-venue defaults on ORM construction when omitted."""
    venue = kwargs.get("venue") or "binance"
    market_type = kwargs.get("market_type") or "spot"
    symbol = kwargs.get("symbol") or ""
    instrument_id = kwargs.get("instrument_id") or symbol
    kwargs.setdefault("venue", venue)
    kwargs.setdefault("market_type", market_type)
    if instrument_id:
        kwargs.setdefault("instrument_id", instrument_id)
    if isinstance(target, Kline):
        kwargs.setdefault("price_type", kwargs.get("price_type") or "ohlcv_close")
        if instrument_id and (not kwargs.get("base_asset") or not kwargs.get("quote_asset")):
            base, quote = infer_base_quote(instrument_id)
            if not kwargs.get("base_asset") and base != "UNKNOWN":
                kwargs["base_asset"] = base
            if not kwargs.get("quote_asset") and quote != "UNKNOWN":
                kwargs["quote_asset"] = quote
