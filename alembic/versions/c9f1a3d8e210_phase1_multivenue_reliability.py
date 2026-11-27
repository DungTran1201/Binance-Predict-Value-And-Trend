"""Phase 1 multi-venue isolation and persistent deduplication schema upgrade

Revision ID: c9f1a3d8e210
Revises: b8e4c21a904f
Create Date: 2026-11-27 17:00:00.000000
"""

from typing import Sequence, Union
from alembic import op
import sqlalchemy as sa


revision: str = "c9f1a3d8e210"
down_revision: Union[str, None] = "b8e4c21a904f"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # 1. Persistent SQL deduplication ledger
    op.create_table(
        "processed_events",
        sa.Column("event_id", sa.String(length=160), nullable=False),
        sa.Column("venue", sa.String(length=32), nullable=False),
        sa.Column("market_type", sa.String(length=32), nullable=False),
        sa.Column("instrument_id", sa.String(length=32), nullable=False),
        sa.Column("event_type", sa.String(length=32), nullable=False),
        sa.Column("batch_id", sa.String(length=36), nullable=True),
        sa.Column("created_at", sa.DateTime(), nullable=False),
        sa.PrimaryKeyConstraint("event_id"),
    )
    with op.batch_alter_table("processed_events", schema=None) as batch_op:
        batch_op.create_index("ix_processed_events_created_at", ["created_at"], unique=False)
        batch_op.create_index("ix_processed_events_scope", ["venue", "market_type", "instrument_id"], unique=False)

    # 2. Multi-venue columns & unique constraint on klines
    with op.batch_alter_table("klines", schema=None) as batch_op:
        batch_op.add_column(sa.Column("venue", sa.String(length=32), server_default="binance", nullable=False))
        batch_op.add_column(sa.Column("market_type", sa.String(length=32), server_default="spot", nullable=False))
        batch_op.add_column(sa.Column("instrument_id", sa.String(length=32), server_default="", nullable=False))
        batch_op.add_column(sa.Column("base_asset", sa.String(length=16), nullable=True))
        batch_op.add_column(sa.Column("quote_asset", sa.String(length=16), nullable=True))
        batch_op.add_column(sa.Column("price_type", sa.String(length=24), server_default="ohlcv_close", nullable=False))
        batch_op.drop_constraint("uq_symbol_tf_opentime", type_="unique")
        batch_op.create_index("ix_klines_venue", ["venue"], unique=False)
        batch_op.create_index("ix_klines_market_type", ["market_type"], unique=False)
        batch_op.create_index("ix_klines_instrument_id", ["instrument_id"], unique=False)

    # Backfill instrument_id for legacy rows where instrument_id == ''
    op.execute("UPDATE klines SET instrument_id = symbol WHERE instrument_id = ''")

    with op.batch_alter_table("klines", schema=None) as batch_op:
        batch_op.create_unique_constraint(
            "uq_venue_mkt_inst_tf_opentime",
            ["venue", "market_type", "instrument_id", "timeframe", "open_time"],
        )

    # 3. Multi-venue columns & unique constraint on sync_checkpoints
    with op.batch_alter_table("sync_checkpoints", schema=None) as batch_op:
        batch_op.add_column(sa.Column("venue", sa.String(length=32), server_default="binance", nullable=False))
        batch_op.add_column(sa.Column("market_type", sa.String(length=32), server_default="spot", nullable=False))
        batch_op.add_column(sa.Column("instrument_id", sa.String(length=32), server_default="", nullable=False))
        batch_op.drop_constraint("uq_checkpoint_symbol_tf", type_="unique")

    op.execute("UPDATE sync_checkpoints SET instrument_id = symbol WHERE instrument_id = ''")

    with op.batch_alter_table("sync_checkpoints", schema=None) as batch_op:
        batch_op.create_unique_constraint(
            "uq_checkpoint_venue_mkt_inst_tf",
            ["venue", "market_type", "instrument_id", "timeframe"],
        )

    # 4. Multi-venue columns & unique constraint on stream_checkpoints
    with op.batch_alter_table("stream_checkpoints", schema=None) as batch_op:
        batch_op.add_column(sa.Column("venue", sa.String(length=32), server_default="binance", nullable=False))
        batch_op.add_column(sa.Column("market_type", sa.String(length=32), server_default="spot", nullable=False))
        batch_op.add_column(sa.Column("instrument_id", sa.String(length=32), server_default="", nullable=False))
        batch_op.drop_constraint("uq_stream_checkpoint", type_="unique")

    op.execute("UPDATE stream_checkpoints SET instrument_id = symbol WHERE instrument_id = ''")

    with op.batch_alter_table("stream_checkpoints", schema=None) as batch_op:
        batch_op.create_unique_constraint(
            "uq_stream_checkpoint_v2",
            ["consumer_name", "venue", "market_type", "instrument_id", "stream_type"],
        )


def downgrade() -> None:
    with op.batch_alter_table("stream_checkpoints", schema=None) as batch_op:
        batch_op.drop_constraint("uq_stream_checkpoint_v2", type_="unique")
        batch_op.create_unique_constraint("uq_stream_checkpoint", ["consumer_name", "symbol", "stream_type"])
        batch_op.drop_column("instrument_id")
        batch_op.drop_column("market_type")
        batch_op.drop_column("venue")

    with op.batch_alter_table("sync_checkpoints", schema=None) as batch_op:
        batch_op.drop_constraint("uq_checkpoint_venue_mkt_inst_tf", type_="unique")
        batch_op.create_unique_constraint("uq_checkpoint_symbol_tf", ["symbol", "timeframe"])
        batch_op.drop_column("instrument_id")
        batch_op.drop_column("market_type")
        batch_op.drop_column("venue")

    with op.batch_alter_table("klines", schema=None) as batch_op:
        batch_op.drop_constraint("uq_venue_mkt_inst_tf_opentime", type_="unique")
        batch_op.drop_index("ix_klines_instrument_id")
        batch_op.drop_index("ix_klines_market_type")
        batch_op.drop_index("ix_klines_venue")
        batch_op.create_unique_constraint("uq_symbol_tf_opentime", ["symbol", "timeframe", "open_time"])
        batch_op.drop_column("price_type")
        batch_op.drop_column("quote_asset")
        batch_op.drop_column("base_asset")
        batch_op.drop_column("instrument_id")
        batch_op.drop_column("market_type")
        batch_op.drop_column("venue")

    with op.batch_alter_table("processed_events", schema=None) as batch_op:
        batch_op.drop_index("ix_processed_events_scope")
        batch_op.drop_index("ix_processed_events_created_at")
    op.drop_table("processed_events")
