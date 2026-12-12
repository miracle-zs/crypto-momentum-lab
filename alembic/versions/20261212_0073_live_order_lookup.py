"""Index active orders and recent history independently."""

from alembic import op

revision = "20261212_0073"
down_revision = "20261109_0072"
branch_labels = None
depends_on = None


def upgrade() -> None:
    with op.get_context().autocommit_block():
        op.execute(
            "CREATE INDEX CONCURRENTLY idx_live_orders_open "
            "ON live_orders (environment, account_label) "
            "WHERE status NOT IN ('FILLED', 'CANCELED', 'EXPIRED', 'REJECTED')"
        )
        op.execute(
            "CREATE INDEX CONCURRENTLY idx_live_orders_recent "
            "ON live_orders (environment, account_label, updated_at)"
        )


def downgrade() -> None:
    with op.get_context().autocommit_block():
        op.execute("DROP INDEX CONCURRENTLY idx_live_orders_recent")
        op.execute("DROP INDEX CONCURRENTLY idx_live_orders_open")
