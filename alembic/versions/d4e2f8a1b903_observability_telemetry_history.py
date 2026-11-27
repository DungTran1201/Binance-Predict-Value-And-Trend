"""Add bounded telemetry_samples table for historical resource & streaming observability.

Revision ID: d4e2f8a1b903
Revises: c9f1a3d8e210
Create Date: 2026-11-27 17:55:00.000000
"""

from alembic import op
import sqlalchemy as sa

revision = "d4e2f8a1b903"
down_revision = "c9f1a3d8e210"
branch_labels = None
depends_on = None


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    if "telemetry_samples" not in inspector.get_table_names():
        op.create_table(
            "telemetry_samples",
            sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
            sa.Column("sampled_at", sa.DateTime(), nullable=False),
            sa.Column("profile", sa.String(length=16), nullable=False),
            sa.Column("health_status", sa.String(length=24), nullable=False),
            sa.Column("process_rss_mb", sa.Float(), nullable=False),
            sa.Column("budget_utilization_pct", sa.Float(), nullable=False),
            sa.Column("process_cpu_percent", sa.Float(), nullable=False),
            sa.Column("host_cpu_percent", sa.Float(), nullable=False),
            sa.Column("host_ram_used_pct", sa.Float(), nullable=False),
            sa.Column("host_ram_available_mb", sa.Float(), nullable=False),
            sa.Column("disk_used_pct", sa.Float(), nullable=False),
            sa.Column("disk_free_gb", sa.Float(), nullable=False),
            sa.Column("bronze_mb", sa.Float(), nullable=False, server_default="0"),
            sa.Column("silver_mb", sa.Float(), nullable=False, server_default="0"),
            sa.Column("gold_mb", sa.Float(), nullable=False, server_default="0"),
            sa.Column("nats_mb", sa.Float(), nullable=False, server_default="0"),
            sa.Column("metadata_db_mb", sa.Float(), nullable=False, server_default="0"),
            sa.Column("metadata_wal_mb", sa.Float(), nullable=False, server_default="0"),
            sa.Column("warehouse_mb", sa.Float(), nullable=False, server_default="0"),
            sa.Column("dlq_mb", sa.Float(), nullable=False, server_default="0"),
            sa.Column("tmp_mb", sa.Float(), nullable=False, server_default="0"),
            sa.Column("queue_depth", sa.Integer(), nullable=False, server_default="0"),
            sa.Column("broker_messages", sa.Integer(), nullable=False, server_default="0"),
            sa.Column("consumer_lag", sa.Integer(), nullable=False, server_default="0"),
            sa.Column("events_received", sa.Integer(), nullable=False, server_default="0"),
            sa.Column("events_consumed", sa.Integer(), nullable=False, server_default="0"),
            sa.Column("throughput_eps", sa.Float(), nullable=False, server_default="0"),
            sa.Column("dlq_count", sa.Integer(), nullable=False, server_default="0"),
            sa.Column("active_alerts", sa.Integer(), nullable=False, server_default="0"),
            sa.PrimaryKeyConstraint("id"),
        )
        op.create_index("ix_telemetry_samples_sampled_at", "telemetry_samples", ["sampled_at"], unique=False)


def downgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    if "telemetry_samples" in inspector.get_table_names():
        op.drop_index("ix_telemetry_samples_sampled_at", table_name="telemetry_samples")
        op.drop_table("telemetry_samples")
