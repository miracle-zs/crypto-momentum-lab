"""Read-only current trading views over NextGen orders and batches."""

from collections.abc import Callable, Sequence
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, Literal, cast

from sqlalchemy import String, bindparam, column, func, select, text, union_all
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.engine import RowMapping
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from crypto_momentum_lab.live_rollout.runtime_manifest import LiveRuntimeAccount
from crypto_momentum_lab.next_gen.db_models import (
    OPEN_ORDER,
    LiveOrderRow,
    LivePositionBatchRow,
)
from crypto_momentum_lab.operator_dashboard.overview_queries import (
    live_account_fleet_status,
)
from crypto_momentum_lab.operator_dashboard.schemas import (
    AccountOverviewResponse,
    LiveAccountMetricPointResponse,
    LiveAccountMetricsAccountResponse,
    LiveAccountMetricsResponse,
    LiveAccountsResponse,
    LiveAccountSummaryResponse,
    MarketDataPerformanceResponse,
    RiskExecutionResponse,
    StreamReadinessDetailResponse,
    SystemReadinessResponse,
    TradeabilityDetailResponse,
)
from crypto_momentum_lab.operator_dashboard.status import OperationalStatus
from crypto_momentum_lab.persistence.postgres.models import (
    AccountFillEventRow,
    RiskHaltRow,
    RuntimeMarketState15sRow,
    StrategyRuntimeEventRow,
)

_UNFILLED_LIMIT_STATUSES = ("CANCELED", "EXPIRED", "REJECTED")
EquityRange = Literal["24h"]
_EQUITY_RANGES: dict[str, tuple[timedelta, int]] = {
    "24h": (timedelta(hours=24), 6 * 60),
}


def account_equity_range(value: str) -> tuple[timedelta, int]:
    try:
        return _EQUITY_RANGES[value]
    except KeyError as error:
        raise ValueError(f"unsupported account equity range: {value}") from error


class NextGenDashboardQueries:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        accounts: tuple[LiveRuntimeAccount, ...],
        *,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._sessions = session_factory
        self._accounts = {account.label: account for account in accounts}
        self._clock = clock

        self._run_ids = {label: f"nextgen:live:{label}" for label in self._accounts}
        # Preserve one indexed LIMIT per account in a single database round trip.
        latest = union_all(
            *(
                select(StrategyRuntimeEventRow)
                .where(
                    StrategyRuntimeEventRow.run_id == run_id,
                    StrategyRuntimeEventRow.event_type == "nextgen_runtime_status",
                )
                .order_by(StrategyRuntimeEventRow.occurred_at.desc())
                .limit(1)
                for run_id in self._run_ids.values()
            )
        )
        self._latest_status = select(StrategyRuntimeEventRow).from_statement(latest)

    async def _statuses(
        self,
    ) -> dict[str, tuple[LiveAccountSummaryResponse, StrategyRuntimeEventRow | None]]:
        if not self._run_ids:
            return {}
        async with self._sessions() as session:
            rows = await session.scalars(self._latest_status)
            by_run = {row.run_id: row for row in rows}
        return {
            label: self._status(label, by_run.get(run_id))
            for label, run_id in self._run_ids.items()
        }

    def _status(
        self, account_label: str, row: StrategyRuntimeEventRow | None
    ) -> tuple[LiveAccountSummaryResponse, StrategyRuntimeEventRow | None]:
        if row is None:
            return LiveAccountSummaryResponse(
                account_label=account_label,
                environment="live",
                status=OperationalStatus.UNKNOWN,
                readiness="UNKNOWN",
                strategy_name=self._accounts[account_label].strategy,
            ), None
        fresh = 0 <= (self._clock() - row.occurred_at).total_seconds() <= 180
        payload = cast(dict[str, Any], row.details)
        status = (
            (
                OperationalStatus.READY
                if payload["ready"]
                else OperationalStatus.DEGRADED
            )
            if fresh
            else OperationalStatus.STALE
        )
        if fresh and payload["halt_active"]:
            status = OperationalStatus.HALTED
        return LiveAccountSummaryResponse(
            account_label=account_label,
            environment="live",
            status=status,
            readiness="READY" if status is OperationalStatus.READY else status.value,
            observed_at=row.occurred_at,
            strategy_name=payload["strategy_name"],
            strategy_state=payload["mode"],
            startup_baseline=payload.get("startup_baseline", {}),
            runtime_observed_at=row.occurred_at,
            runtime_started_at=payload.get("started_at"),
            runtime_tradeability=TradeabilityDetailResponse(
                mode=payload["mode"],
                entry_gate_open=fresh and payload["entry_gate_open"],
                entry_gate_reason="ready"
                if fresh and payload["entry_gate_open"]
                else "scheduled_risk_window"
                if fresh and payload.get("scheduled_entry_blocked") is True
                else "runtime_not_ready",
                exit_gate_open=fresh and payload["exit_gate_open"],
                exit_gate_reason="ready"
                if fresh and payload["exit_gate_open"]
                else "runtime_not_ready",
            ),
        ), row

    async def live_accounts(self) -> LiveAccountsResponse:
        accounts = [summary for summary, _ in (await self._statuses()).values()]
        return LiveAccountsResponse(
            status=live_account_fleet_status(accounts), accounts=accounts
        )

    async def active_halt_count(self) -> int:
        async with self._sessions() as session:
            count = await session.scalar(
                select(func.count(RiskHaltRow.halt_id)).where(
                    RiskHaltRow.environment == "live",
                    RiskHaltRow.account_label.in_(self._accounts),
                    RiskHaltRow.active.is_(True),
                )
            )
        return int(count or 0)

    async def market_performance(self) -> MarketDataPerformanceResponse:
        samples = []
        for _, row in (await self._statuses()).values():
            if row is None or not row.details.get("market_data"):
                continue
            sample = cast(dict[str, Any], row.details["market_data"])
            received_at = datetime.fromisoformat(sample["received_at"])
            if 0 <= (self._clock() - received_at).total_seconds() <= 120:
                samples.append((received_at, sample))
        if not samples:
            return MarketDataPerformanceResponse(status=OperationalStatus.NO_DATA)
        received_at, sample = max(samples, key=lambda item: item[0])
        return MarketDataPerformanceResponse(
            status=OperationalStatus.READY,
            observed_at=datetime.fromisoformat(sample["bucket_end"]),
            market_delay_ms=round(float(sample["delay_ms"]), 1),
            latency_source="strategy_receive",
            latency_observed_at=received_at,
        )

    async def readiness(self, liveness: dict[str, str]) -> SystemReadinessResponse:
        fleet = await self.live_accounts()
        ready = fleet.status is OperationalStatus.READY
        can_enter = (
            ready
            and bool(fleet.accounts)
            and all(
                account.runtime_tradeability is not None
                and account.runtime_tradeability.entry_gate_open
                for account in fleet.accounts
            )
        )
        scheduled_block = any(
            account.runtime_tradeability is not None
            and account.runtime_tradeability.entry_gate_reason
            == "scheduled_risk_window"
            for account in fleet.accounts
        )
        can_exit = bool(fleet.accounts) and all(
            account.runtime_tradeability is not None
            and account.runtime_tradeability.exit_gate_open
            for account in fleet.accounts
        )
        return SystemReadinessResponse(
            status=fleet.status,
            observed_at=self._clock(),
            liveness=liveness,
            tradeability=TradeabilityDetailResponse(
                mode="RUNNING" if ready else "DEGRADED",
                entry_gate_open=can_enter,
                entry_gate_reason="ready"
                if can_enter
                else "scheduled_risk_window"
                if scheduled_block
                else "account_runtime_not_ready",
                exit_gate_open=can_exit,
                exit_gate_reason="ready" if can_exit else "account_runtime_not_ready",
            ),
            stream_readiness=StreamReadinessDetailResponse(
                overall="READY" if ready else "RECOVERING",
                streams={
                    account.account_label: account.readiness
                    for account in fleet.accounts
                },
            ),
            accounts=fleet.accounts,
        )

    async def _equity_points(
        self, labels: tuple[str, ...], equity_range: str
    ) -> tuple[
        datetime, datetime, int, dict[str, list[LiveAccountMetricPointResponse]]
    ]:
        window, interval = account_equity_range(equity_range)
        end = self._clock()
        start = end - window
        # All accounts share one clock and at most 241 indexed probes each.
        statement = text("""
            SELECT accounts.label, point.occurred_at,
                   point.details ->> 'account_equity' AS account_equity,
                   point.details ->> 'margin_used' AS margin_used,
                   point.details ->> 'margin_occupancy_ratio' AS margin_occupancy_ratio
            FROM unnest(CAST(:labels AS text[])) AS accounts(label)
            CROSS JOIN generate_series(
                CAST(:start_at AS timestamptz), CAST(:end_at AS timestamptz),
                make_interval(secs => :interval)
            ) AS buckets(bucket)
            JOIN LATERAL (
                SELECT occurred_at, details FROM strategy_runtime_events
                WHERE run_id = 'nextgen:live:' || accounts.label
                  AND event_type = 'nextgen_runtime_status'
                  AND occurred_at >= buckets.bucket
                  AND occurred_at < buckets.bucket + make_interval(secs => :interval)
                  AND occurred_at <= :end_at
                ORDER BY occurred_at DESC LIMIT 1
            ) AS point ON TRUE
            ORDER BY point.occurred_at
        """)
        async with self._sessions() as session:
            rows = (
                (
                    await session.execute(
                        statement,
                        {
                            "start_at": start,
                            "end_at": end,
                            "interval": interval,
                            "labels": labels,
                        },
                    )
                )
                .mappings()
                .all()
            )
        curves: dict[str, list[LiveAccountMetricPointResponse]] = {
            label: [] for label in labels
        }
        initials: dict[str, Decimal] = {}
        peaks: dict[str, Decimal] = {}
        for row in rows:
            account_equity = row["account_equity"]
            if account_equity is None:
                continue
            equity = Decimal(account_equity)
            label = row["label"]
            initial = initials.setdefault(label, equity)
            peak = peaks[label] = max(peaks.get(label, equity), equity)
            curves[label].append(
                LiveAccountMetricPointResponse(
                    observed_at=row["occurred_at"],
                    equity=str(equity),
                    margin_used=row["margin_used"],
                    margin_occupancy_ratio=row["margin_occupancy_ratio"],
                    equity_change_ratio=None
                    if initial == 0
                    else str((equity - initial) / initial),
                    drawdown=str(equity - peak),
                    drawdown_ratio=None if peak == 0 else str((equity - peak) / peak),
                )
            )
        return start, end, interval, curves

    async def live_account_metrics(
        self, equity_range: str = "24h"
    ) -> LiveAccountMetricsResponse:
        accounts = []
        summaries = []
        statuses = await self._statuses()
        start, end, interval, curves = await self._equity_points(
            tuple(statuses), equity_range
        )
        for label, (summary, _) in statuses.items():
            summaries.append(summary)
            accounts.append(
                LiveAccountMetricsAccountResponse(
                    account_label=label,
                    environment="live",
                    status=summary.status,
                    metrics_curve=curves[label],
                )
            )
        return LiveAccountMetricsResponse(
            status=live_account_fleet_status(summaries),
            equity_range=cast(EquityRange, equity_range),
            equity_window_start=start,
            equity_window_end=end,
            equity_sample_interval_seconds=interval,
            accounts=accounts,
        )

    async def account(
        self,
        equity_range: str = "24h",
        account_label: str | None = None,
    ) -> AccountOverviewResponse:
        label = next(iter(self._accounts)) if account_label is None else account_label
        if label not in self._accounts:
            raise ValueError("Unknown NextGen live account")
        config = self._accounts[label]
        account_statuses = await self._statuses()
        summary, status_row = account_statuses[label]
        payload: dict[str, Any] | None = (
            None if status_row is None else cast(dict[str, Any], status_row.details)
        )
        exchange_position_snapshots: list[dict[str, Any]] = (
            [] if payload is None else payload.get("exchange_positions", [])
        )
        async with self._sessions() as session:
            batches = (
                await session.scalars(
                    select(LivePositionBatchRow)
                    .where(
                        LivePositionBatchRow.environment == "live",
                        LivePositionBatchRow.account_label == label,
                        LivePositionBatchRow.quantity > 0,
                    )
                    .order_by(LivePositionBatchRow.entry_bar_time)
                )
            ).all()
            orders = (
                await session.scalars(
                    select(LiveOrderRow)
                    .where(
                        LiveOrderRow.environment == "live",
                        LiveOrderRow.account_label == label,
                    )
                    .order_by(LiveOrderRow.updated_at.desc())
                    .limit(200)
                )
            ).all()
            filled_orders = [row for row in orders if row.filled_quantity > 0]
            exits = [row for row in filled_orders if self._is_exit_order(row)]
            # Only market exits need previous limit orders to explain the path.
            market_exit_ids = {
                row.batch_id for row in exits if row.order_type == "MARKET"
            }
            if market_exit_ids:
                exit_order_history = (
                    await session.scalars(
                        select(LiveOrderRow).where(
                            LiveOrderRow.environment == "live",
                            LiveOrderRow.account_label == label,
                            LiveOrderRow.batch_id.in_(market_exit_ids),
                            LiveOrderRow.order_type == "LIMIT",
                            LiveOrderRow.status.in_(_UNFILLED_LIMIT_STATUSES),
                        )
                    )
                ).all()
            else:
                exit_order_history = []
            order_keys = {
                (row.symbol, str(row.exchange_order_id))
                for row in filled_orders
                if row.exchange_order_id is not None
            }
            fill_totals: Sequence[RowMapping] = ()
            if order_keys:
                symbols, order_ids = zip(*order_keys, strict=True)
                keys = (
                    func.unnest(
                        bindparam("symbols", symbols, type_=ARRAY(String)),
                        bindparam("order_ids", order_ids, type_=ARRAY(String)),
                    )
                    .table_valued(column("symbol", String), column("order_id", String))
                    .render_derived(name="order_keys")
                )
                fill = AccountFillEventRow
                statement = (
                    select(
                        fill.symbol,
                        fill.order_id,
                        fill.fee_asset,
                        func.sum(fill.quantity).label("quantity"),
                        func.sum(fill.price * fill.quantity).label("notional"),
                        func.sum(fill.fee).label("fee"),
                        func.sum(fill.realized_pnl).label("realized_pnl"),
                        func.max(fill.trade_at).label("trade_at"),
                    )
                    .join(
                        keys,
                        (fill.symbol == keys.c.symbol)
                        & (fill.order_id == keys.c.order_id),
                    )
                    .where(fill.environment == "live", fill.account_label == label)
                    .group_by(fill.symbol, fill.order_id, fill.fee_asset)
                )
                fill_totals = (await session.execute(statement)).mappings().all()
            exit_events: Sequence[StrategyRuntimeEventRow] = ()
            if exits:
                exit_events = (
                    await session.scalars(
                        select(StrategyRuntimeEventRow)
                        .where(
                            StrategyRuntimeEventRow.run_id == f"nextgen:live:{label}",
                            StrategyRuntimeEventRow.event_type
                            == "nextgen_exit_decision",
                            StrategyRuntimeEventRow.details["batch_id"].astext.in_(
                                {row.batch_id for row in exits}
                            ),
                        )
                        .order_by(StrategyRuntimeEventRow.occurred_at)
                    )
                ).all()
            # The live order list must not depend on the history-page limit.
            open_orders = (
                await session.scalars(
                    select(LiveOrderRow).where(
                        LiveOrderRow.environment == "live",
                        LiveOrderRow.account_label == label,
                        OPEN_ORDER,
                    )
                )
            ).all()
            mark_symbols = {batch.symbol for batch in batches} | {
                position["symbol"] for position in exchange_position_snapshots
            }
            marks: Sequence[RuntimeMarketState15sRow] = ()
            if mark_symbols:
                market_state_cutoff = self._clock()
                marks = (
                    await session.scalars(
                        select(RuntimeMarketState15sRow)
                        .distinct(
                            RuntimeMarketState15sRow.symbol,
                        )
                        .where(
                            RuntimeMarketState15sRow.environment == "research",
                            RuntimeMarketState15sRow.symbol.in_(mark_symbols),
                            RuntimeMarketState15sRow.bucket_end <= market_state_cutoff,
                            RuntimeMarketState15sRow.bucket_end
                            >= market_state_cutoff - timedelta(seconds=60),
                            RuntimeMarketState15sRow.bucket_start
                            >= market_state_cutoff - timedelta(seconds=75),
                        )
                        .order_by(
                            RuntimeMarketState15sRow.symbol,
                            RuntimeMarketState15sRow.bucket_end.desc(),
                        )
                    )
                ).all()
            signals = (
                await session.scalars(
                    select(StrategyRuntimeEventRow)
                    .where(
                        StrategyRuntimeEventRow.run_id == f"nextgen:live:{label}",
                        StrategyRuntimeEventRow.event_type == "nextgen_entry_signal",
                    )
                    .order_by(StrategyRuntimeEventRow.occurred_at.desc())
                    .limit(30)
                )
            ).all()
        fills_by_order: dict[tuple[str, str], list[RowMapping]] = {}
        for total in fill_totals:
            fills_by_order.setdefault((total["symbol"], total["order_id"]), []).append(
                total
            )
        exit_reasons: dict[str, list[tuple[datetime, str]]] = {}
        for row in exit_events:
            details = cast(dict[str, Any], row.details)
            exit_reasons.setdefault(str(details["batch_id"]), []).append(
                (row.occurred_at, str(details["reason"]))
            )
        exit_orders_by_batch: dict[str, list[LiveOrderRow]] = {}
        for history_order in exit_order_history:
            if self._is_exit_order(history_order):
                exit_orders_by_batch.setdefault(history_order.batch_id, []).append(
                    history_order
                )
        trade_rows: list[dict[str, Any]] = []
        for order in filled_orders:
            detail = fills_by_order.get(
                (order.symbol, str(order.exchange_order_id)), []
            )
            quantity = sum((item["quantity"] for item in detail), Decimal("0"))
            complete = bool(detail) and quantity == order.filled_quantity
            close_reason = self._exit_reason_for_order(order, exit_reasons)
            realized_pnl = (
                sum((item["realized_pnl"] for item in detail), Decimal("0"))
                if complete
                else None
            )
            trade_rows.append(
                {
                    **self._order(order),
                    "strategy_name": config.strategy,
                    "close_path": self._close_path(
                        order,
                        exit_orders_by_batch.get(order.batch_id, []),
                        close_reason,
                        config.execution_inputs.candle_grace_bars * 900,
                    )
                    if self._is_exit_order(order)
                    else None,
                    "entry_path": self._entry_path(order)
                    if not self._is_exit_order(order)
                    else None,
                    "quantity": str(order.filled_quantity),
                    "price": str(
                        sum((item["notional"] for item in detail), Decimal("0"))
                        / quantity
                    )
                    if complete
                    else str(order.average_price),
                    "trade_at": max(item["trade_at"] for item in detail).isoformat()
                    if complete
                    else None,
                    "order_updated_at": order.updated_at.isoformat(),
                    "aggregation": "fills" if complete else "order",
                    "fee": str(detail[0]["fee"])
                    if complete and len(detail) == 1
                    else None,
                    "fee_asset": detail[0]["fee_asset"]
                    if complete and len(detail) == 1
                    else None,
                    "fees": {item["fee_asset"]: str(item["fee"]) for item in detail}
                    if complete
                    else None,
                    "realized_pnl": None if realized_pnl is None else str(realized_pnl),
                }
            )
        price_by_symbol = {
            row.symbol: row.mark_price for row in marks if row.mark_price is not None
        }
        balances: list[dict[str, Any]] = (
            []
            if payload is None
            else [
                {
                    "asset": asset,
                    "wallet_balance": value,
                    "available_balance": payload.get("available_balance")
                    if asset == "USDT"
                    else None,
                    "unrealized_pnl": payload["unrealized_pnl"]
                    if asset == "USDT"
                    else None,
                }
                for asset, value in payload["balances"].items()
            ]
        )
        positions: list[dict[str, Any]] = []
        for batch in batches:
            mark = price_by_symbol.get(batch.symbol)
            signed = (
                batch.quantity if batch.position_side == "LONG" else -batch.quantity
            )
            positions.append(
                {
                    "batch_id": batch.batch_id,
                    "symbol": batch.symbol,
                    "position_side": batch.position_side,
                    "position_amt": str(signed),
                    "entry_price": str(batch.entry_price),
                    "entry_notional": str(batch.quantity * batch.entry_price),
                    "notional": None if mark is None else str(signed * mark),
                    "mark_price": None if mark is None else str(mark),
                    "unrealized_pnl": None
                    if mark is None
                    else str(signed * (mark - batch.entry_price)),
                    "leverage": config.execution_inputs.entry_leverage,
                    "margin_type": config.execution_inputs.margin_type,
                    "strategy_name": config.strategy,
                }
            )
        exchange_positions: list[dict[str, Any]] = []
        for position in exchange_position_snapshots:
            amount = Decimal(position["position_amt"])
            position_side = str(position["position_side"])
            entry_price = (
                None
                if position.get("entry_price") is None
                else Decimal(position["entry_price"])
            )
            mark = price_by_symbol.get(str(position["symbol"]))
            direction = (
                ("LONG" if amount > 0 else "SHORT")
                if position_side == "BOTH"
                else position_side
            )
            signed_quantity = abs(amount) * (
                Decimal("1") if direction == "LONG" else Decimal("-1")
            )
            exchange_positions.append(
                {
                    "symbol": position["symbol"],
                    "position_side": position_side,
                    "direction": direction,
                    "position_amt": str(abs(amount)),
                    "entry_price": None if entry_price is None else str(entry_price),
                    "mark_price": None if mark is None else str(mark),
                    "notional": (None if mark is None else str(abs(amount) * mark)),
                    "unrealized_pnl": (
                        None
                        if mark is None or entry_price is None
                        else str(signed_quantity * (mark - entry_price))
                    ),
                }
            )
        start, end, interval, curves = await self._equity_points((label,), equity_range)
        points = curves[label]
        return AccountOverviewResponse(
            status=summary.status,
            observed_at=summary.observed_at,
            environment="live",
            account_label=label,
            account_config={
                "engine": "nextgen",
                "strategy_name": config.strategy,
                "strategy_config_hash": config.strategy_config_hash,
                "entry_sizing": (
                    None if payload is None else payload.get("entry_sizing")
                ),
                "hedge_mode": (
                    None
                    if payload is None
                    else payload.get("account_configuration", {}).get("hedge_mode")
                ),
                "multi_assets_mode": (
                    None
                    if payload is None
                    else payload.get("account_configuration", {}).get(
                        "multi_assets_mode"
                    )
                ),
                "fee_tier": (
                    None
                    if payload is None
                    else payload.get("account_configuration", {}).get("fee_tier")
                ),
            },
            startup_baseline=(
                {} if payload is None else payload.get("startup_baseline", {})
            ),
            balances=balances,
            exchange_positions=exchange_positions,
            exchange_positions_observed_at=(
                None
                if payload is None
                or payload.get("exchange_positions_observed_at") is None
                else datetime.fromisoformat(payload["exchange_positions_observed_at"])
            ),
            positions=positions,
            open_orders=[
                {**self._order(row), "strategy_name": config.strategy}
                for row in open_orders
            ],
            fills=trade_rows,
            live_signals=cast(Any, [row.details for row in signals]),
            summary={
                "position_count": len(batches),
                "open_order_count": len(open_orders),
                "recent_trade_count": len(trade_rows),
                "usdt_wallet_balance": None
                if payload is None
                else payload["balances"].get("USDT"),
                "total_unrealized_pnl": None
                if payload is None
                else payload["unrealized_pnl"],
                "usdt_available_balance": None
                if payload is None
                else payload.get("available_balance"),
                "available_balance_observed_at": (
                    None
                    if (
                        status_row is None
                        or payload is None
                        or payload.get("available_balance") is None
                    )
                    else status_row.occurred_at.isoformat()
                ),
                "gross_position_notional": (
                    str(
                        sum(
                            (abs(Decimal(p["notional"])) for p in positions),
                            Decimal("0"),
                        )
                    )
                    if all(p["notional"] is not None for p in positions)
                    else None
                ),
            },
            available_accounts=[
                account_status[0] for account_status in account_statuses.values()
            ],
            equity_range=cast(EquityRange, equity_range),
            equity_window_start=start,
            equity_window_end=end,
            equity_sample_interval_seconds=interval,
            equity_curve=[
                {"observed_at": point.observed_at.isoformat(), "equity": point.equity}
                for point in points
            ],
        )

    @staticmethod
    def _is_exit_order(row: LiveOrderRow) -> bool:
        return (row.position_side == "LONG" and row.side == "SELL") or (
            row.position_side == "SHORT" and row.side == "BUY"
        )

    @staticmethod
    def _exit_reason_for_order(
        order: LiveOrderRow,
        exit_reasons: dict[str, list[tuple[datetime, str]]],
    ) -> str | None:
        for occurred_at, reason in reversed(exit_reasons.get(order.batch_id, [])):
            if occurred_at <= order.created_at:
                return reason
        return None

    @staticmethod
    def _close_path(
        order: LiveOrderRow,
        batch_orders: list[LiveOrderRow],
        reason: str | None,
        grace_period_sec: int,
    ) -> str:
        if reason == "scheduled_risk_window":
            return "定时清仓"
        if reason in {"drain_active", "operator_drain"}:
            return "人工排空"
        if order.order_type == "LIMIT":
            return "宽限期内止盈"
        if order.order_type == "MARKET":
            prior_limit = min(
                (
                    previous
                    for previous in batch_orders
                    if previous.order_type == "LIMIT"
                    and previous.created_at < order.created_at
                    and previous.status in _UNFILLED_LIMIT_STATUSES
                ),
                key=lambda previous: previous.created_at,
                default=None,
            )
            if (
                prior_limit is not None
                and order.created_at
                >= prior_limit.created_at + timedelta(seconds=grace_period_sec)
            ):
                return "宽限期后止损"
            if reason == "candle_15m_double_bearish":
                return "连续两根阴线加速退出"
            if reason in {"candle_15m_bearish", "candle_15m_bullish"}:
                return "首根反向 15 分钟 K 线止盈"
        return "退出路径未记录"

    @staticmethod
    def _entry_path(order: LiveOrderRow) -> str:
        if order.order_type == "MARKET":
            return "市价开仓"
        if order.order_type != "LIMIT":
            return "开仓路径未记录"
        initial_price = order.entry_initial_limit_price
        if initial_price is None or order.price is None:
            return "历史开仓路径未记录"
        if order.price != initial_price:
            return "调价后限价成交"
        return "初始限价成交"

    @staticmethod
    def _order(row: LiveOrderRow) -> dict[str, Any]:
        return {
            "account_label": row.account_label,
            "symbol": row.symbol,
            "client_order_id": row.client_order_id,
            "order_id": row.exchange_order_id,
            "batch_id": row.batch_id,
            "side": row.side,
            "position_side": row.position_side,
            "is_exit": NextGenDashboardQueries._is_exit_order(row),
            "order_type": row.order_type,
            "status": row.status,
            "price": None if row.price is None else str(row.price),
            "original_quantity": str(row.quantity),
            "executed_quantity": str(row.filled_quantity),
            "remaining_quantity": str(row.quantity - row.filled_quantity),
            "observed_at": row.updated_at.isoformat(),
        }

    async def risk_execution(self) -> RiskExecutionResponse:
        async with self._sessions() as session:
            rows = (
                await session.scalars(
                    select(LiveOrderRow)
                    .where(
                        LiveOrderRow.environment == "live",
                        LiveOrderRow.account_label.in_(self._accounts),
                        OPEN_ORDER,
                    )
                    .order_by(LiveOrderRow.updated_at.desc())
                )
            ).all()
            halts = (
                await session.scalars(
                    select(RiskHaltRow).where(
                        RiskHaltRow.environment == "live",
                        RiskHaltRow.account_label.in_(self._accounts),
                        RiskHaltRow.active.is_(True),
                    )
                )
            ).all()
        return RiskExecutionResponse(
            status=(await self.live_accounts()).status,
            active_halts=[
                {
                    "account_label": row.account_label,
                    "reason": row.reason,
                    "created_at": row.created_at.isoformat(),
                }
                for row in halts
            ],
            pending_orders=[
                self._order(row) for row in rows if row.status != "RECONCILING"
            ],
            ambiguous_orders=[
                self._order(row) for row in rows if row.status == "RECONCILING"
            ],
            observed_at=self._clock(),
            source_status="nextgen",
        )
