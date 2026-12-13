from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from functools import partial
from typing import Any

import structlog

from crypto_momentum_lab.domain.market.closed_candle import ClosedCandle15m
from crypto_momentum_lab.domain.strategy.models import StrategySide
from crypto_momentum_lab.domain.strategy.position_exit import (
    double_bearish_exit_reason,
    position_exit_reason,
)
from crypto_momentum_lab.live_rollout.scheduled_risk_window import (
    ScheduledRiskWindowPhase,
)
from crypto_momentum_lab.next_gen.client import (
    BinanceConnectionError,
    BinanceNetworkError,
    BinanceOrderRejectedError,
    BinanceRestClient,
)
from crypto_momentum_lab.next_gen.engine import AccountState
from crypto_momentum_lab.next_gen.executor import OrderExecutor
from crypto_momentum_lab.next_gen.models import Order, OrderStatus, SystemMode
from crypto_momentum_lab.next_gen.symbol_rules import SymbolRulesRegistry

log = structlog.get_logger("exit_manager")


class ExitManager:
    """批次退出管理器：管理宽限期限价退出与超时市价清扫 (Sweep)"""

    def __init__(
        self,
        rest_client: BinanceRestClient,
        state: AccountState,
        executor: OrderExecutor | None = None,
        symbol_rules: SymbolRulesRegistry | None = None,
        *,
        grace_period_sec: float,
        decision_profit_pct: Decimal,
        grace_profit_pct: Decimal,
        eval_interval_sec: float = 1.0,
    ) -> None:
        self._rest = rest_client
        self._state = state
        self.symbol_rules = symbol_rules or SymbolRulesRegistry()
        self.grace_period_sec = grace_period_sec
        self.decision_profit_pct = decision_profit_pct
        self.grace_profit_pct = grace_profit_pct
        self.eval_interval_sec = eval_interval_sec
        self._active_exit_tasks: dict[str, asyncio.Task[Any]] = {}
        self._rejected_exit_until: dict[str, datetime] = {}
        # Only unfinished exit decisions; consumed by the existing evaluation loop.
        self._pending_exits: dict[str, tuple[Decimal | None, float, bool]] = {}
        self._last_schedule_observation: tuple[str, str] | None = None

        if executor is not None:
            self._executor = executor
        elif state.db is not None:
            self._executor = OrderExecutor(rest_client, state, state.db)
        else:
            raise ValueError("必须提供 executor 或 state.db 不能为空")

    async def execute_batch_exit(
        self,
        batch_id: str,
        limit_price: Decimal | None,
        grace_period_sec: float | None = None,
        immediate: bool = False,
        exit_reason: str | None = None,
    ) -> None:
        """执行单个批次平仓退出：
        1. 发送限价平仓单 (LIMIT fl_{batch_id})；
        2. 经过 grace_period_sec 宽限期；
        3. 若批次仍有剩余持仓，发起撤销限价单；
        4. 严格等待 WebSocket 事件通知该限价单达到终态并核算准确剩余净量；
        5. 若仍有未平仓量，以市价单 (MARKET fm_{batch_id}) 扫平剩余持仓。
        """
        grace_sec = (
            grace_period_sec if grace_period_sec is not None else self.grace_period_sec
        )
        batch = self._state.batches.get(batch_id)
        if not batch or batch.quantity <= Decimal("0"):
            self._pending_exits.pop(batch_id, None)
            return
        decision_reason = exit_reason
        if self._scheduled_flatten_due(datetime.now(UTC)):
            decision_reason = "scheduled_risk_window"
        if decision_reason is not None and decision_reason != "resume_exit":
            await self._executor.record_exit_decision(
                batch_id,
                batch.symbol,
                decision_reason,
                datetime.now(UTC),
            )
        self._pending_exits.setdefault(batch_id, (limit_price, grace_sec, immediate))
        if batch.exit_order_submitted_at is not None:
            expired = (
                datetime.now(UTC) - batch.exit_order_submitted_at
            ).total_seconds() >= grace_sec
            immediate = immediate or expired
        immediate = immediate or self._scheduled_flatten_due(datetime.now(UTC))
        if not self._state.can_submit_exit_order(
            batch.symbol,
            batch.position_side,
        ):
            return

        # 0. 先确保撤销本批次所有尚未成交的开仓挂单，防止边平仓边被撮合成交
        batch_orders = self._state.orders_by_batch.get(batch_id, {})
        for order in tuple(batch_orders.values()):
            if not order.is_terminal:
                is_entry = (order.position_side == "LONG" and order.side == "BUY") or (
                    order.position_side == "SHORT" and order.side == "SELL"
                )
                if is_entry:
                    if not await self._executor.cancel_and_confirm(order):
                        return

        batch = self._state.batches.get(batch_id)
        if not batch or batch.quantity <= 0:
            return

        # 1. 提交限价退出单 (按标的规则对齐价格与数量)
        rounded_limit_price = None
        if not immediate:
            if limit_price is None:
                raise ValueError("LIMIT exit requires a price")
            rounded_limit_price = self.symbol_rules.round_price(
                batch.symbol, limit_price
            )
        rounded_exit_qty = self.symbol_rules.round_quantity(
            batch.symbol, batch.quantity
        )
        if rounded_exit_qty <= 0 or (
            rounded_limit_price is not None and rounded_limit_price <= 0
        ):
            return

        limit_order = self._state.create_exit_order(
            batch_id=batch_id,
            quantity=rounded_exit_qty,
            price=None if immediate else rounded_limit_price,
            order_type="MARKET" if immediate else "LIMIT",
        )
        submitted_order = await self._submit_exit_order(
            limit_order,
            raw_limit_price=None if immediate else limit_price,
        )
        if submitted_order is None:
            return
        if immediate:
            return

        await self._complete_limit_exit(submitted_order, grace_sec)

    async def _submit_exit_order(
        self,
        order: Order,
        *,
        raw_limit_price: Decimal | None = None,
        refresh_price_filter: bool = True,
    ) -> Order | None:
        try:
            await self._executor.submit_order(order)
        except BinanceConnectionError as error:
            if order.status == OrderStatus.REJECTED:
                self._rejected_exit_until[order.batch_id] = datetime.now(
                    UTC
                ) + timedelta(seconds=30)
            log.warning(
                "exit_order_connection_failed",
                batch_id=order.batch_id,
                symbol=order.symbol,
                reason=str(error),
            )
            return None if order.status == OrderStatus.REJECTED else order
        except BinanceNetworkError as error:
            log.warning(
                "exit_order_in_doubt",
                batch_id=order.batch_id,
                symbol=order.symbol,
                reason=str(error),
            )
            if order.status == OrderStatus.RECONCILING:
                return None
            return order
        except BinanceOrderRejectedError as error:
            self._rejected_exit_until[order.batch_id] = datetime.now(UTC) + timedelta(
                seconds=30
            )
            log.warning(
                "exit_order_rejected",
                batch_id=order.batch_id,
                symbol=order.symbol,
                order_type=order.order_type,
                code=error.code,
                reason=error.message,
            )
            # The rejection is already stored by the executor. Keep the original
            # batch deadline too, so restart does not create a new grace period.
            if self._state.db is not None:
                await self._state.db.async_save_batch(
                    self._state.batches[order.batch_id]
                )
            if (
                refresh_price_filter
                and error.code == -4014
                and order.order_type == "LIMIT"
                and raw_limit_price is not None
            ):
                return await self._refresh_and_retry_limit_exit(
                    order,
                    raw_limit_price,
                )
            return None
        except RuntimeError as error:
            # A closed gate is temporary. Other RuntimeErrors are real faults.
            if self._state.has_unrecoverable_fault or self._state.can_submit_exit_order(
                order.symbol, order.position_side
            ):
                raise
            log.warning(
                "exit_order_blocked_by_gate",
                batch_id=order.batch_id,
                symbol=order.symbol,
                reason=str(error),
            )
            return None
        return order

    async def _refresh_and_retry_limit_exit(
        self,
        rejected_order: Order,
        raw_limit_price: Decimal,
    ) -> Order | None:
        """Refresh changed exchange price filters after an explicit tick rejection."""
        try:
            exchange_info = await self._rest.fetch_exchange_info()
            self.symbol_rules.update_from_exchange_info(exchange_info)
            limit_price = self.symbol_rules.round_price(
                rejected_order.symbol,
                raw_limit_price,
            )
        except Exception as error:
            log.warning(
                "exit_price_filter_refresh_failed",
                batch_id=rejected_order.batch_id,
                symbol=rejected_order.symbol,
                error=str(error),
            )
            return None

        if limit_price == rejected_order.price:
            return None
        batch = self._state.batches.get(rejected_order.batch_id)
        if batch is None or batch.quantity <= 0:
            return None
        quantity = self.symbol_rules.round_quantity(batch.symbol, batch.quantity)
        if quantity <= 0:
            return None

        retry_order = self._state.create_exit_order(
            batch_id=batch.batch_id,
            quantity=quantity,
            price=limit_price,
            order_type="LIMIT",
        )
        log.info(
            "retrying_exit_with_refreshed_price_filter",
            batch_id=batch.batch_id,
            symbol=batch.symbol,
            previous_price=str(rejected_order.price),
            refreshed_price=str(limit_price),
        )
        submitted = await self._submit_exit_order(
            retry_order,
            raw_limit_price=raw_limit_price,
            refresh_price_filter=False,
        )
        if submitted is not None:
            self._rejected_exit_until.pop(batch.batch_id, None)
        return submitted

    def _scheduled_flatten_due(self, now: datetime) -> bool:
        schedule = self._state.scheduled_risk_window
        return self._state.scheduled_flatten_pending or (
            schedule is not None
            and schedule.phase(now)
            in {
                ScheduledRiskWindowPhase.FLATTENING,
                ScheduledRiskWindowPhase.DEADLINE,
                ScheduledRiskWindowPhase.VERIFYING,
            }
        )

    async def _complete_limit_exit(self, limit_order: Order, grace_sec: float) -> None:
        batch_id = limit_order.batch_id
        batch = self._state.batches[batch_id]
        self._pending_exits.setdefault(batch_id, (limit_order.price, grace_sec, False))
        # Keep the original persisted deadline across process restarts.
        submitted_at = batch.exit_order_submitted_at or datetime.now(UTC)
        elapsed = (datetime.now(UTC) - submitted_at).total_seconds()
        remaining = max(0.0, grace_sec - elapsed)
        schedule = self._state.scheduled_risk_window
        if schedule is not None:
            now = datetime.now(UTC)
            local_now = schedule.localize(now)
            flatten_at = datetime.combine(
                local_now.date(), schedule.flatten_start_at, tzinfo=schedule.zone
            )
            if self._scheduled_flatten_due(now):
                remaining = 0.0
            elif local_now < flatten_at:
                remaining = min(remaining, (flatten_at - local_now).total_seconds())
        await asyncio.sleep(remaining)

        # 3. 检查批次是否仍有敞口
        current_batch = self._state.batches.get(batch_id)
        if not current_batch or current_batch.quantity <= Decimal("0"):
            return
        # Replacement requires the final private WebSocket observation.
        if not await self._executor.cancel_and_confirm(limit_order):
            return

        remaining_batch = self._state.batches.get(batch_id)
        if (
            remaining_batch
            and remaining_batch.quantity > Decimal("0")
            and self._state.can_submit_exit_order(
                remaining_batch.symbol,
                remaining_batch.position_side,
            )
        ):
            sweep_qty = self.symbol_rules.round_quantity(
                remaining_batch.symbol, remaining_batch.quantity
            )
            if sweep_qty > Decimal("0"):
                if self._scheduled_flatten_due(datetime.now(UTC)):
                    await self._executor.record_exit_decision(
                        batch_id,
                        remaining_batch.symbol,
                        "scheduled_risk_window",
                        datetime.now(UTC),
                    )
                market_order = self._state.create_exit_order(
                    batch_id=batch_id,
                    quantity=sweep_qty,
                    price=None,
                    order_type="MARKET",
                )
                await self._submit_exit_order(market_order)

    def evaluate_active_batches(
        self,
        now: datetime | None = None,
        current_prices: dict[str, Decimal] | None = None,
        closed_candle: ClosedCandle15m | None = None,
        entry_candles: dict[str, ClosedCandle15m] | None = None,
        recovered_batch_id: str | None = None,
    ) -> list[str]:
        """评估当前所有活跃批次，触发到期退出或 Drain 排空退出"""
        if not self._state.can_submit_exit_order():
            return []

        eval_now = now or datetime.now(UTC)
        scheduled_flatten = self._scheduled_flatten_due(eval_now)
        scheduled_batch_ids: list[str] = []
        prices = current_prices or {}

        positions = self._state.batches.open_positions
        for batch_id in self._pending_exits.keys() | self._rejected_exit_until.keys():
            if recovered_batch_id is not None and batch_id != recovered_batch_id:
                continue
            if batch_id not in positions:
                self._pending_exits.pop(batch_id, None)
                self._rejected_exit_until.pop(batch_id, None)

        for batch in list(positions.values()):
            if recovered_batch_id is not None and batch.batch_id != recovered_batch_id:
                continue
            if batch.status == "CLOSED" or batch.quantity <= Decimal("0"):
                self._pending_exits.pop(batch.batch_id, None)
                self._rejected_exit_until.pop(batch.batch_id, None)
                continue
            if not self._state.can_submit_exit_order(
                batch.symbol,
                batch.position_side,
            ):
                continue

            reject_until = self._rejected_exit_until.get(batch.batch_id)
            if reject_until is not None and eval_now < reject_until:
                continue
            exit_key = (self._state.account_label, batch.batch_id)
            if (
                exit_key in self._state.active_exit_orders
                or batch.batch_id in self._active_exit_tasks
            ):
                # 批次已存在活跃平仓挂单，不重复调度
                continue

            pending_exit = self._pending_exits.get(batch.batch_id)
            should_exit = False
            exit_reason = ""

            # 规则 1: 管理员下发受控排空 (Drain)
            if scheduled_flatten:
                should_exit = True
                exit_reason = "scheduled_risk_window"
            elif self._state.is_draining:
                should_exit = True
                exit_reason = "drain_active"
            elif pending_exit is not None:
                should_exit = True
                exit_reason = "resume_exit"
            else:
                # Only a formal, fully closed 15m candle can trigger normal exit.
                reason = position_exit_reason(
                    held_until=eval_now,
                    opened_at=batch.entry_bar_time,
                    symbol=batch.symbol,
                    side=StrategySide(batch.position_side.lower()),
                    closed_candle=closed_candle,
                )
                if (
                    reason == "candle_15m_bearish"
                    and entry_candles is not None
                    and batch.batch_id in entry_candles
                    and closed_candle is not None
                ):
                    double_reason = double_bearish_exit_reason(
                        opened_at=batch.entry_bar_time,
                        symbol=batch.symbol,
                        side=StrategySide(batch.position_side.lower()),
                        entry_candle=entry_candles[batch.batch_id],
                        closed_candle=closed_candle,
                    )
                    if double_reason is not None:
                        reason = double_reason
                if reason is not None:
                    should_exit = True
                    exit_reason = reason

            if should_exit:
                forced = scheduled_flatten or self._state.is_draining
                if not forced and pending_exit is None and batch.symbol not in prices:
                    continue
                direction = (
                    Decimal("1") if batch.position_side == "LONG" else Decimal("-1")
                )
                gross_return = (
                    (
                        direction
                        * (prices[batch.symbol] - batch.entry_price)
                        / batch.entry_price
                    )
                    if not forced and pending_exit is None
                    else None
                )
                immediate = (
                    forced
                    or recovered_batch_id is not None
                    or exit_reason == "candle_15m_double_bearish"
                    or self.grace_period_sec == 0
                    or self.grace_profit_pct == 0
                    or (
                        gross_return is not None
                        and gross_return >= self.decision_profit_pct
                    )
                )
                limit_price: Decimal | None = batch.entry_price * (
                    1 + direction * self.grace_profit_pct
                )
                grace_sec = self.grace_period_sec
                if pending_exit is not None:
                    limit_price, grace_sec, original_immediate = pending_exit
                    expired = (
                        batch.exit_order_submitted_at is not None
                        and (eval_now - batch.exit_order_submitted_at).total_seconds()
                        >= grace_sec
                    )
                    immediate = forced or original_immediate or expired
                log.info(
                    "scheduling_batch_exit",
                    batch_id=batch.batch_id,
                    symbol=batch.symbol,
                    reason=exit_reason,
                    limit_price=str(limit_price),
                )
                task = asyncio.create_task(
                    self.execute_batch_exit(
                        batch_id=batch.batch_id,
                        limit_price=limit_price,
                        grace_period_sec=grace_sec,
                        immediate=immediate,
                        exit_reason=exit_reason,
                    )
                )
                self._active_exit_tasks[batch.batch_id] = task
                task.add_done_callback(partial(self._exit_task_done, batch.batch_id))
                scheduled_batch_ids.append(batch.batch_id)

        return scheduled_batch_ids

    async def _process_scheduled_window(self, now: datetime) -> None:
        schedule = self._state.scheduled_risk_window
        if schedule is None:
            return
        phase = schedule.phase(now)
        if phase in {
            ScheduledRiskWindowPhase.FLATTENING,
            ScheduledRiskWindowPhase.DEADLINE,
            ScheduledRiskWindowPhase.VERIFYING,
        }:
            self._state.scheduled_flatten_pending = True
        if self._state.scheduled_entry_blocked(now):
            await self._executor.wait_for_submissions()
            for order in tuple(self._state.unsettled_orders.values()):
                is_entry = (order.position_side == "LONG" and order.side == "BUY") or (
                    order.position_side == "SHORT" and order.side == "SELL"
                )
                if is_entry and not order.is_terminal:
                    if not await self._executor.cancel_and_confirm(order):
                        return
            if not self._state.batches.open_positions:
                self._state.scheduled_flatten_pending = False
        observation = (schedule.localize(now).date().isoformat(), phase.value)
        if observation != self._last_schedule_observation:
            self._last_schedule_observation = observation
            report = (
                log.error
                if phase
                in {
                    ScheduledRiskWindowPhase.VERIFYING,
                    ScheduledRiskWindowPhase.REOPENED,
                }
                and self._state.scheduled_flatten_pending
                else log.info
            )
            report(
                "scheduled_risk_window_status",
                account=self._state.account_label,
                phase=phase.value,
                entry_blocked=self._state.scheduled_entry_blocked(now),
                flatten_pending=self._state.scheduled_flatten_pending,
            )

    def resume_active_exits(self) -> None:
        for order in self._state.unsettled_orders.values():
            if order.is_terminal or not order.client_order_id.startswith("fl_"):
                continue
            if order.batch_id in self._active_exit_tasks:
                continue
            task = asyncio.create_task(
                self._complete_limit_exit(order, self.grace_period_sec)
            )
            self._active_exit_tasks[order.batch_id] = task
            task.add_done_callback(partial(self._exit_task_done, order.batch_id))

        # Graceful shutdown cancels exchange orders, but not the batch's exit
        # decision. Resume that responsibility with its original deadline.
        for batch in self._state.batches.open_positions.values():
            if batch.quantity <= 0 or batch.exit_order_submitted_at is None:
                continue
            if (
                batch.batch_id in self._active_exit_tasks
                or (self._state.account_label, batch.batch_id)
                in self._state.active_exit_orders
            ):
                continue
            batch_orders = self._state.orders_by_batch.get(batch.batch_id, {})
            previous = max(
                (
                    order
                    for order in batch_orders.values()
                    if order.client_order_id.startswith(("fl_", "fm_"))
                ),
                key=lambda order: order.created_at,
                default=None,
            )
            if previous is None or previous.status not in (
                OrderStatus.CANCELED,
                OrderStatus.REJECTED,
                OrderStatus.FILLED,
            ):
                continue
            expired = (
                datetime.now(UTC) - batch.exit_order_submitted_at
            ).total_seconds() >= self.grace_period_sec
            task = asyncio.create_task(
                self.execute_batch_exit(
                    batch.batch_id,
                    previous.price,
                    immediate=(
                        previous.order_type == "MARKET"
                        or expired
                        or self._scheduled_flatten_due(datetime.now(UTC))
                    ),
                )
            )
            self._active_exit_tasks[batch.batch_id] = task
            task.add_done_callback(partial(self._exit_task_done, batch.batch_id))

    async def run(
        self,
        stop_event: asyncio.Event | None = None,
    ) -> None:
        """持续盯盘协程 (由 TaskGroup 结构化调度)"""
        self.resume_active_exits()
        log.info("exit_manager_loop_started")
        while True:
            if stop_event and stop_event.is_set():
                break
            try:
                if stop_event is not None:
                    try:
                        await asyncio.wait_for(
                            stop_event.wait(), timeout=self.eval_interval_sec
                        )
                        break
                    except TimeoutError:
                        pass
                else:
                    await asyncio.sleep(self.eval_interval_sec)

                await self._process_scheduled_window(datetime.now(UTC))
                self.evaluate_active_batches()
            except asyncio.CancelledError:
                break

        log.info("exit_manager_loop_stopped")

    def _exit_task_done(self, batch_id: str, task: asyncio.Task[Any]) -> None:
        self._active_exit_tasks.pop(batch_id, None)
        if not task.cancelled() and task.exception() is not None:
            log.error(
                "batch_exit_failed", batch_id=batch_id, error=str(task.exception())
            )
            self._state.has_unrecoverable_fault = True
            self._state.set_system_mode(SystemMode.DEGRADED)

    async def close(self) -> None:
        """平稳取消并等待所有活跃平仓任务完成"""
        tasks = list(self._active_exit_tasks.values())
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        await self._executor.close()
