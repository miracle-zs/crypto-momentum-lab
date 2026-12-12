from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

from crypto_momentum_lab.next_gen.dashboard import NextGenDashboardQueries
from crypto_momentum_lab.persistence.postgres.models import StrategyRuntimeEventRow


async def test_fleet_reads_once_and_keeps_missing_account_in_manifest_order(
    account_config,
):
    now = datetime(2026, 12, 12, tzinfo=UTC)
    sessions = MagicMock()
    session = sessions.return_value.__aenter__.return_value
    session.scalars = AsyncMock(
        return_value=[
            StrategyRuntimeEventRow(
                run_id="nextgen:live:a2",
                occurred_at=now,
                details={
                    "ready": True,
                    "halt_active": False,
                    "strategy_name": account_config.strategy,
                    "mode": "live",
                    "entry_gate_open": True,
                    "exit_gate_open": True,
                },
            )
        ]
    )
    queries = NextGenDashboardQueries(
        sessions,
        (account_config, replace(account_config, label="a2")),
        clock=lambda: now,
    )
    fleet = await queries.live_accounts()
    session.scalars.assert_awaited_once()
    assert [(a.account_label, a.readiness) for a in fleet.accounts] == [
        ("a1", "UNKNOWN"),
        ("a2", "READY"),
    ]


def test_exit_path_uses_decision_recorded_before_each_order():
    started_at = datetime(2026, 10, 22, 1, 0, tzinfo=UTC)
    decisions = {
        "batch-1": [
            (started_at, "candle_15m_bearish"),
            (started_at + timedelta(minutes=10), "scheduled_risk_window"),
        ]
    }
    limit_order = SimpleNamespace(
        batch_id="batch-1",
        created_at=started_at + timedelta(seconds=1),
        order_type="LIMIT",
    )
    market_order = SimpleNamespace(
        batch_id="batch-1",
        created_at=started_at + timedelta(minutes=10, seconds=1),
        order_type="MARKET",
    )
    prior_limit = SimpleNamespace(
        order_type="LIMIT",
        created_at=limit_order.created_at,
        status="CANCELED",
    )

    limit_reason = NextGenDashboardQueries._exit_reason_for_order(
        limit_order, decisions
    )
    market_reason = NextGenDashboardQueries._exit_reason_for_order(
        market_order, decisions
    )

    assert (
        NextGenDashboardQueries._close_path(
            limit_order, [prior_limit], limit_reason, 7200
        )
        == "宽限期内止盈"
    )
    assert (
        NextGenDashboardQueries._close_path(
            market_order, [prior_limit], market_reason, 7200
        )
        == "定时清仓"
    )


def test_exit_path_distinguishes_double_bearish_and_market_sweep():
    started_at = datetime(2026, 10, 22, 1, 0, tzinfo=UTC)
    market_order = SimpleNamespace(
        batch_id="batch-1",
        created_at=started_at + timedelta(seconds=1),
        order_type="MARKET",
    )
    limit_order = SimpleNamespace(
        order_type="LIMIT",
        created_at=started_at - timedelta(seconds=7200),
        status="CANCELED",
    )

    assert (
        NextGenDashboardQueries._close_path(
            market_order, [], "candle_15m_double_bearish", 7200
        )
        == "连续两根阴线加速退出"
    )
    assert (
        NextGenDashboardQueries._close_path(
            market_order, [], "candle_15m_bearish", 7200
        )
        == "首根反向 15 分钟 K 线止盈"
    )
    assert (
        NextGenDashboardQueries._close_path(
            market_order, [limit_order], "candle_15m_bearish", 7200
        )
        == "宽限期后止损"
    )


def test_entry_path_distinguishes_initial_and_repriced_limit_fills():
    attempted_at = datetime(2026, 11, 9, 10, 3, tzinfo=UTC)
    initial_fill = SimpleNamespace(
        order_type="LIMIT",
        entry_initial_limit_price=Decimal("100"),
        entry_reprice_attempted_at=attempted_at,
        price=Decimal("100"),
    )
    repriced_fill = SimpleNamespace(
        order_type="LIMIT",
        entry_initial_limit_price=Decimal("100"),
        entry_reprice_attempted_at=attempted_at,
        price=Decimal("101"),
    )
    old_fill = SimpleNamespace(
        order_type="LIMIT",
        entry_initial_limit_price=None,
        entry_reprice_attempted_at=None,
        price=Decimal("100"),
    )

    assert NextGenDashboardQueries._entry_path(initial_fill) == "初始限价成交"
    assert NextGenDashboardQueries._entry_path(repriced_fill) == "调价后限价成交"
    assert NextGenDashboardQueries._entry_path(old_fill) == "历史开仓路径未记录"

    market_fill = SimpleNamespace(order_type="MARKET")
    assert NextGenDashboardQueries._entry_path(market_fill) == "市价开仓"
