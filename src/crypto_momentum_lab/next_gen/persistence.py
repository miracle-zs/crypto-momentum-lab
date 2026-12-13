from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from copy import deepcopy
from dataclasses import asdict, fields
from datetime import datetime
from decimal import Decimal
from typing import Any, NamedTuple, Protocol
from uuid import uuid4

import structlog
from sqlalchemy import (
    ColumnElement,
    String,
    any_,
    bindparam,
    column,
    false,
    func,
    insert,
    select,
    text,
    true,
)
from sqlalchemy.dialects.postgresql import ARRAY
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.engine import RowMapping
from sqlalchemy.ext.asyncio import async_sessionmaker

from crypto_momentum_lab.domain.account.models import AccountFillEvent
from crypto_momentum_lab.domain.market.models import MarketState15s
from crypto_momentum_lab.domain.risk.models import RiskConfigSnapshot
from crypto_momentum_lab.next_gen.db_models import (
    OPEN_ORDER,
    LiveOrderRow,
    LivePositionBatchRow,
)
from crypto_momentum_lab.next_gen.models import Order, OrderStatus, PositionBatch
from crypto_momentum_lab.next_gen.sizing import EntrySizingSnapshot
from crypto_momentum_lab.persistence.postgres.models import (
    AccountFillEventRow,
    EntrySizingStateRow,
    RiskConfigSnapshotRow,
    RiskHaltRow,
    RuntimeMarketState15sRow,
    StrategyRuntimeEventRow,
    UniverseEntryRow,
    UniverseSnapshotRow,
)

log = structlog.get_logger("next_gen_persistence")


class EntryAdmission(NamedTuple):
    halted: bool
    eligible: bool


def _batch_from_row(row: RowMapping) -> PositionBatch:
    return PositionBatch(
        environment=row["environment"],
        account_label=row["account_label"],
        batch_id=row["batch_id"],
        symbol=row["symbol"],
        position_side=row["position_side"],
        quantity=Decimal(str(row["quantity"])),
        entry_price=Decimal(str(row["entry_price"])),
        entry_bar_time=row["entry_bar_time"],
        exit_order_submitted_at=row["exit_order_submitted_at"],
        status=row["status"],
        realized_pnl=Decimal(str(row["realized_pnl"])),
        exiting_quantity=Decimal(str(row["exiting_quantity"])),
        updated_at=row["updated_at"],
    )


def _order_from_row(row: RowMapping) -> Order:
    return Order(
        environment=row["environment"],
        account_label=row["account_label"],
        client_order_id=row["client_order_id"],
        batch_id=row["batch_id"],
        symbol=row["symbol"],
        side=row["side"],
        position_side=row["position_side"],
        order_type=row["order_type"],
        quantity=Decimal(str(row["quantity"])),
        price=Decimal(str(row["price"])) if row["price"] is not None else None,
        status=OrderStatus[row["status"]],
        exchange_order_id=row["exchange_order_id"],
        filled_qty=Decimal(str(row["filled_quantity"])),
        avg_price=Decimal(str(row["average_price"])),
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        entry_initial_limit_price=(
            Decimal(str(row["entry_initial_limit_price"]))
            if row["entry_initial_limit_price"] is not None
            else None
        ),
        entry_reprice_attempted_at=row["entry_reprice_attempted_at"],
    )


def compute_advisory_lock_key(environment: str, account_label: str) -> str:
    """生成 PostgreSQL 会话级咨询锁键 (如 live:a1)"""
    return f"{environment}:{account_label}"


class TradingRepositoryProtocol(Protocol):
    """下一代极简单仓储协议"""

    @asynccontextmanager
    def acquire_dedicated_advisory_lock(self, lock_key: str) -> AsyncIterator[None]: ...

    async def async_save_fill(self, fill: AccountFillEvent) -> None: ...

    async def async_save_order(self, order: Order) -> None: ...
    async def async_save_batch(self, batch: PositionBatch) -> None: ...
    async def async_save_order_and_batch(
        self, order: Order, batch: PositionBatch | None
    ) -> None: ...
    async def async_get_batch(
        self, environment: str, account_label: str, batch_id: str
    ) -> PositionBatch | None: ...
    async def async_get_active_batches(
        self,
        environment: str,
        account_label: str,
        *,
        include_batch_ids: frozenset[str] = frozenset(),
    ) -> list[PositionBatch]: ...
    async def async_get_recent_orders(
        self, environment: str, account_label: str, limit: int = 50
    ) -> list[Order]: ...
    async def async_get_active_orders(
        self, environment: str, account_label: str
    ) -> list[Order]: ...
    async def async_get_orders_for_batches(
        self, environment: str, account_label: str, batch_ids: frozenset[str]
    ) -> list[Order]: ...
    async def async_save_runtime_status(
        self,
        environment: str,
        account_label: str,
        observed_at: datetime,
        payload: dict[str, Any],
    ) -> None: ...
    async def async_save_exit_decision(
        self,
        environment: str,
        account_label: str,
        observed_at: datetime,
        payload: dict[str, Any],
    ) -> None: ...

    async def async_has_active_halt(
        self, environment: str, account_label: str
    ) -> bool: ...
    async def async_save_entry_signal(
        self,
        environment: str,
        account_label: str,
        observed_at: datetime,
        payload: dict[str, Any],
    ) -> None: ...
    async def async_get_risk_config(
        self, environment: str, account_label: str
    ) -> RiskConfigSnapshot: ...
    async def async_get_entry_sizing(
        self, environment: str, account_label: str
    ) -> EntrySizingSnapshot | None: ...
    async def async_save_entry_sizing(
        self, environment: str, account_label: str, snapshot: EntrySizingSnapshot
    ) -> None: ...
    async def async_get_historical_market_states(
        self, environment: str, symbols: list[str], limit: int
    ) -> list[MarketState15s]: ...
    async def async_get_signal_universe(
        self, observed_at: datetime, symbol: str
    ) -> dict[str, Any] | None: ...

    async def async_get_entry_admission(
        self,
        environment: str,
        account_label: str,
        symbol: str,
        observed_at: datetime,
        top_count: int,
    ) -> EntryAdmission: ...


class InMemoryTradingRepository:
    """测试与内存模拟专用的仓储实现，支持模拟数据库瞬态异常与重试校验"""

    def __init__(self) -> None:
        self.fills: dict[tuple[str, str, str, str], AccountFillEvent] = {}
        self.orders: dict[tuple[str, str, str], Order] = {}
        self.batches: dict[tuple[str, str, str], PositionBatch] = {}
        self._fail_writes_remaining: int = 0
        self._held_locks: set[str] = set()
        self.risk_configs: dict[tuple[str, str], RiskConfigSnapshot] = {}
        self.market_states: list[MarketState15s] = []
        self.entry_symbols: frozenset[str] = frozenset()
        self.runtime_observations: list[dict[str, Any]] = []
        self.entry_signals: list[dict[str, Any]] = []
        self.exit_decisions: list[dict[str, Any]] = []
        self.halted_accounts: set[tuple[str, str]] = set()
        self.entry_sizing: dict[tuple[str, str], EntrySizingSnapshot] = {}

    async def async_get_entry_sizing(
        self, environment: str, account_label: str
    ) -> EntrySizingSnapshot | None:
        return self.entry_sizing.get((environment, account_label))

    async def async_save_entry_sizing(
        self, environment: str, account_label: str, snapshot: EntrySizingSnapshot
    ) -> None:
        self._check_and_decrement_failure()
        self.entry_sizing[(environment, account_label)] = snapshot

    async def async_save_fill(self, fill: AccountFillEvent) -> None:
        key = (fill.environment, fill.account_label, fill.symbol, fill.trade_id)
        self.fills.setdefault(key, deepcopy(fill))

    @asynccontextmanager
    async def acquire_dedicated_advisory_lock(
        self, lock_key: str
    ) -> AsyncIterator[None]:
        if lock_key in self._held_locks:
            raise RuntimeError(f"获取会话咨询锁失败: [{lock_key}] 已被另一进程持有！")
        self._held_locks.add(lock_key)
        try:
            yield
        finally:
            self._held_locks.discard(lock_key)

    def fail_next_n_writes(self, count: int) -> None:
        """设置接下来 N 次写入抛出模拟数据库异常"""
        self._fail_writes_remaining = count

    def _check_and_decrement_failure(self) -> None:
        if self._fail_writes_remaining > 0:
            self._fail_writes_remaining -= 1
            raise ConnectionError("Simulated database connection timeout/error")

    async def async_save_order(self, order: Order) -> None:
        self._check_and_decrement_failure()
        key = (order.environment, order.account_label, order.client_order_id)
        existing = self.orders.get(key)
        saved = deepcopy(order)
        if existing and existing.is_terminal:
            saved.status = existing.status
            saved.filled_qty = max(existing.filled_qty, saved.filled_qty)
        self.orders[key] = saved

    async def async_save_batch(self, batch: PositionBatch) -> None:
        self._check_and_decrement_failure()
        key = (batch.environment, batch.account_label, batch.batch_id)
        existing = self.batches.get(key)
        saved = deepcopy(batch)
        if existing and saved.updated_at < existing.updated_at:
            return
        self.batches[key] = saved

    async def async_save_order_and_batch(
        self, order: Order, batch: PositionBatch | None
    ) -> None:
        self._check_and_decrement_failure()
        await self.async_save_order(order)
        if batch is not None:
            await self.async_save_batch(batch)

    def get_order(
        self, environment: str, account_label: str, client_order_id: str
    ) -> Order | None:
        return self.orders.get((environment, account_label, client_order_id))

    def get_batch(
        self, environment: str, account_label: str, batch_id: str
    ) -> PositionBatch | None:
        return self.batches.get((environment, account_label, batch_id))

    async def async_get_batch(
        self, environment: str, account_label: str, batch_id: str
    ) -> PositionBatch | None:
        return self.get_batch(environment, account_label, batch_id)

    async def async_get_active_batches(
        self,
        environment: str,
        account_label: str,
        *,
        include_batch_ids: frozenset[str] = frozenset(),
    ) -> list[PositionBatch]:
        return [
            b
            for (env, acc, _), b in self.batches.items()
            if env == environment
            and acc == account_label
            and (b.status in ("ACTIVE", "EXITING") or b.batch_id in include_batch_ids)
        ]

    async def async_get_recent_orders(
        self, environment: str, account_label: str, limit: int = 50
    ) -> list[Order]:
        orders = [
            o
            for (env, acc, _), o in self.orders.items()
            if env == environment and acc == account_label
        ]
        orders.sort(key=lambda o: o.created_at, reverse=True)
        return orders[:limit]

    async def async_save_runtime_status(
        self,
        environment: str,
        account_label: str,
        observed_at: datetime,
        payload: dict[str, Any],
    ) -> None:
        self._check_and_decrement_failure()
        self.runtime_observations.append(deepcopy(payload))

    async def async_save_entry_signal(
        self,
        environment: str,
        account_label: str,
        observed_at: datetime,
        payload: dict[str, Any],
    ) -> None:
        self._check_and_decrement_failure()
        self.entry_signals.append(deepcopy(payload))

    async def async_save_exit_decision(
        self,
        environment: str,
        account_label: str,
        observed_at: datetime,
        payload: dict[str, Any],
    ) -> None:
        self._check_and_decrement_failure()
        self.exit_decisions.append(deepcopy(payload))

    async def async_has_active_halt(self, environment: str, account_label: str) -> bool:
        return (environment, account_label) in self.halted_accounts

    async def async_get_risk_config(
        self, environment: str, account_label: str
    ) -> RiskConfigSnapshot:
        return self.risk_configs[(environment, account_label)]

    async def async_get_historical_market_states(
        self, environment: str, symbols: list[str], limit: int
    ) -> list[MarketState15s]:
        result = []
        for symbol in symbols:
            rows = sorted(
                (
                    s
                    for s in self.market_states
                    if s.symbol == symbol and s.environment == environment
                ),
                key=lambda s: s.bucket_end,
            )
            result.extend(rows[-limit:])
        return result

    async def async_get_signal_universe(
        self, observed_at: datetime, symbol: str
    ) -> dict[str, Any] | None:
        return None

    async def async_get_entry_admission(
        self,
        environment: str,
        account_label: str,
        symbol: str,
        observed_at: datetime,
        top_count: int,
    ) -> EntryAdmission:
        return EntryAdmission(
            halted=await self.async_has_active_halt(environment, account_label),
            eligible=symbol in self.entry_symbols,
        )

    async def async_get_active_orders(
        self, environment: str, account_label: str
    ) -> list[Order]:
        return [
            deepcopy(o)
            for o in self.orders.values()
            if o.environment == environment
            and o.account_label == account_label
            and not o.is_terminal
        ]

    async def async_get_orders_for_batches(
        self, environment: str, account_label: str, batch_ids: frozenset[str]
    ) -> list[Order]:
        return [
            deepcopy(o)
            for o in self.orders.values()
            if o.environment == environment
            and o.account_label == account_label
            and o.batch_id in batch_ids
        ]


class PostgresTradingRepository:
    """基于单一轻量 AsyncEngine 的直写仓储实现
    (支持 pg_try_advisory_lock 排他锁与 2 表直写)。
    """

    def __init__(self, async_engine: Any) -> None:
        self._engine = async_engine

    async def async_get_entry_sizing(
        self, environment: str, account_label: str
    ) -> EntrySizingSnapshot | None:
        async with self._engine.connect() as conn:
            result = await conn.execute(
                select(
                    EntrySizingStateRow.mode,
                    EntrySizingStateRow.equity_fraction,
                    EntrySizingStateRow.equity,
                    EntrySizingStateRow.sampled_at,
                ).where(
                    EntrySizingStateRow.environment == environment,
                    EntrySizingStateRow.account_label == account_label,
                )
            )
            row = result.one_or_none()
        if row is None:
            return None
        return EntrySizingSnapshot(
            row.mode, row.equity_fraction, row.equity, row.sampled_at
        )

    async def async_save_entry_sizing(
        self, environment: str, account_label: str, snapshot: EntrySizingSnapshot
    ) -> None:
        statement = pg_insert(EntrySizingStateRow).values(
            environment=environment,
            account_label=account_label,
            mode=snapshot.mode,
            equity_fraction=snapshot.equity_fraction,
            equity=snapshot.equity,
            sampled_at=snapshot.sampled_at,
        )
        statement = statement.on_conflict_do_update(
            index_elements=["environment", "account_label"],
            set_={
                "mode": statement.excluded.mode,
                "equity_fraction": statement.excluded.equity_fraction,
                "equity": statement.excluded.equity,
                "sampled_at": statement.excluded.sampled_at,
            },
        )
        async with self._engine.begin() as conn:
            await conn.execute(statement)

    async def _load_orders(
        self,
        environment: str,
        account_label: str,
        *,
        batch_ids: frozenset[str] | None = None,
    ) -> list[Order]:
        statement = select(LiveOrderRow).where(
            LiveOrderRow.environment == environment,
            LiveOrderRow.account_label == account_label,
            LiveOrderRow.batch_id
            == any_(bindparam("ids", list(batch_ids), type_=ARRAY(String)))
            if batch_ids is not None
            else OPEN_ORDER,
        )
        async with self._engine.connect() as conn:
            result = await conn.execute(statement)
            return [_order_from_row(row) for row in result.mappings()]

    async def async_get_active_orders(
        self, environment: str, account_label: str
    ) -> list[Order]:
        return await self._load_orders(environment, account_label)

    async def async_get_orders_for_batches(
        self, environment: str, account_label: str, batch_ids: frozenset[str]
    ) -> list[Order]:
        return await self._load_orders(environment, account_label, batch_ids=batch_ids)

    @asynccontextmanager
    async def acquire_dedicated_advisory_lock(
        self, lock_key: str
    ) -> AsyncIterator[None]:
        """专用物理连接获取会话级 PostgreSQL Advisory Lock (防多开互斥)"""
        async with self._engine.connect() as conn:
            # 执行 SELECT pg_try_advisory_lock(hashtext(:lock_key))
            res = await conn.execute(
                text("SELECT pg_try_advisory_lock(hashtext(:key)) AS acquired"),
                {"key": lock_key},
            )
            row = res.mappings().first()
            acquired = row["acquired"] if row else False
            if not acquired:
                raise RuntimeError(
                    f"获取 PostgreSQL 会话咨询锁失败: [{lock_key}] "
                    "已被另一进程持有！拒绝启动以防多实例竞态！"
                )
            try:
                # Session locks survive commit; do not leave the dedicated
                # connection idle in a transaction for the daemon's lifetime.
                await conn.commit()
                log.info("advisory_lock_acquired", key=lock_key)
                yield
            finally:
                try:
                    await conn.execute(
                        text("SELECT pg_advisory_unlock(hashtext(:key))"),
                        {"key": lock_key},
                    )
                    log.info("advisory_lock_released", key=lock_key)
                except Exception as e:
                    log.warning("advisory_unlock_error", key=lock_key, err=str(e))

    _UPSERT_ORDER_SQL = """
        INSERT INTO live_orders (
            environment, account_label, client_order_id, exchange_order_id,
            batch_id, symbol, side, position_side, order_type,
            quantity, price, entry_initial_limit_price, status,
            filled_quantity, average_price,
            created_at, updated_at, entry_reprice_attempted_at
        ) VALUES (
            :environment, :account_label, :client_order_id, :exchange_order_id,
            :batch_id, :symbol, :side, :position_side, :order_type,
            :quantity, :price, :entry_initial_limit_price, :status,
            :filled_quantity, :average_price,
            :created_at, :updated_at, :entry_reprice_attempted_at
        )
        ON CONFLICT (environment, account_label, client_order_id)
        DO UPDATE SET
            exchange_order_id = COALESCE(
                EXCLUDED.exchange_order_id, live_orders.exchange_order_id
            ),
            price = COALESCE(EXCLUDED.price, live_orders.price),
            entry_reprice_attempted_at = COALESCE(
                live_orders.entry_reprice_attempted_at,
                EXCLUDED.entry_reprice_attempted_at
            ),
            entry_initial_limit_price = COALESCE(
                live_orders.entry_initial_limit_price,
                EXCLUDED.entry_initial_limit_price
            ),
            status = CASE 
                WHEN live_orders.status IN (
                    'FILLED', 'CANCELED', 'REJECTED'
                ) THEN live_orders.status
                ELSE EXCLUDED.status
            END,
            filled_quantity = GREATEST(
                live_orders.filled_quantity, EXCLUDED.filled_quantity
            ),
            average_price = CASE 
                WHEN EXCLUDED.average_price > 0 THEN EXCLUDED.average_price 
                ELSE live_orders.average_price 
            END,
            updated_at = EXCLUDED.updated_at
        """
    _UPSERT_ORDER = text(_UPSERT_ORDER_SQL)

    @staticmethod
    def _order_params(order: Order) -> dict[str, object]:
        return {
            "environment": order.environment,
            "account_label": order.account_label,
            "client_order_id": order.client_order_id,
            "exchange_order_id": order.exchange_order_id,
            "batch_id": order.batch_id,
            "symbol": order.symbol,
            "side": order.side,
            "position_side": order.position_side,
            "order_type": order.order_type,
            "quantity": order.quantity,
            "price": order.price,
            "entry_initial_limit_price": order.entry_initial_limit_price,
            "status": order.status.name,
            "filled_quantity": order.filled_qty,
            "average_price": order.avg_price,
            "created_at": order.created_at,
            "updated_at": order.updated_at,
            "entry_reprice_attempted_at": order.entry_reprice_attempted_at,
        }

    _UPSERT_BATCH_SQL = """
        INSERT INTO live_position_batches (
            environment, account_label, batch_id, symbol,
            position_side, quantity, entry_price, entry_bar_time,
            exit_order_submitted_at, status, realized_pnl,
            exiting_quantity, updated_at
        ) VALUES (
            :batch_environment, :batch_account_label, :batch_id_value, :batch_symbol,
            :batch_position_side, :batch_quantity, :entry_price, :entry_bar_time,
            :exit_order_submitted_at, :batch_status, :realized_pnl,
            :exiting_quantity, :batch_updated_at
        )
        ON CONFLICT (environment, account_label, batch_id)
        DO UPDATE SET
            quantity = EXCLUDED.quantity,
            entry_price = EXCLUDED.entry_price,
            entry_bar_time = EXCLUDED.entry_bar_time,
            exit_order_submitted_at = COALESCE(
                EXCLUDED.exit_order_submitted_at,
                live_position_batches.exit_order_submitted_at
            ),
            status = EXCLUDED.status,
            realized_pnl = EXCLUDED.realized_pnl,
            exiting_quantity = EXCLUDED.exiting_quantity,
            updated_at = EXCLUDED.updated_at
        WHERE EXCLUDED.updated_at >= live_position_batches.updated_at
        """
    _UPSERT_BATCH = text(_UPSERT_BATCH_SQL)
    _UPSERT_ORDER_AND_BATCH = text(
        f"WITH saved_order AS ({_UPSERT_ORDER_SQL}) {_UPSERT_BATCH_SQL}"
    )

    @staticmethod
    def _batch_params(batch: PositionBatch) -> dict[str, object]:
        return {
            "batch_environment": batch.environment,
            "batch_account_label": batch.account_label,
            "batch_id_value": batch.batch_id,
            "batch_symbol": batch.symbol,
            "batch_position_side": batch.position_side,
            "batch_quantity": batch.quantity,
            "entry_price": batch.entry_price,
            "entry_bar_time": batch.entry_bar_time,
            "exit_order_submitted_at": batch.exit_order_submitted_at,
            "batch_status": batch.status,
            "realized_pnl": batch.realized_pnl,
            "exiting_quantity": batch.exiting_quantity,
            "batch_updated_at": batch.updated_at,
        }

    async def async_save_order(self, order: Order) -> None:
        """初始发单落库 (INSERT ... ON CONFLICT DO UPDATE)"""
        async with self._engine.begin() as conn:
            await conn.execute(self._UPSERT_ORDER, self._order_params(order))

    async def async_save_batch(self, batch: PositionBatch) -> None:
        """批次更新落库 (INSERT ... ON CONFLICT DO UPDATE)"""
        async with self._engine.begin() as conn:
            await conn.execute(self._UPSERT_BATCH, self._batch_params(batch))

    async def async_save_fill(self, fill: AccountFillEvent) -> None:
        statement = pg_insert(AccountFillEventRow).values(**asdict(fill))
        statement = statement.on_conflict_do_nothing(
            index_elements=["environment", "account_label", "symbol", "trade_id"]
        )
        async with self._engine.begin() as conn:
            await conn.execute(statement)

    async def async_save_order_and_batch(
        self, order: Order, batch: PositionBatch | None
    ) -> None:
        """Persist both snapshots atomically with one database round trip."""
        if batch is None:
            await self.async_save_order(order)
            return
        async with self._engine.begin() as conn:
            await conn.execute(
                self._UPSERT_ORDER_AND_BATCH,
                self._order_params(order) | self._batch_params(batch),
            )

    async def async_get_batch(
        self, environment: str, account_label: str, batch_id: str
    ) -> PositionBatch | None:
        sql = """
        SELECT environment, account_label, batch_id, symbol, position_side,
               quantity, entry_price, entry_bar_time, exit_order_submitted_at,
               status, realized_pnl, exiting_quantity, updated_at
        FROM live_position_batches
        WHERE environment = :env AND account_label = :acc AND batch_id = :bid;
        """
        async with self._engine.connect() as conn:
            res = await conn.execute(
                text(sql),
                {"env": environment, "acc": account_label, "bid": batch_id},
            )
            row = res.mappings().first()
            if not row:
                return None
            return _batch_from_row(row)

    async def async_get_active_batches(
        self,
        environment: str,
        account_label: str,
        *,
        include_batch_ids: frozenset[str] = frozenset(),
    ) -> list[PositionBatch]:
        batch = LivePositionBatchRow
        selected: ColumnElement[bool] = batch.status.in_(("ACTIVE", "EXITING"))
        if include_batch_ids:
            selected = selected | (
                batch.batch_id
                == any_(bindparam("ids", list(include_batch_ids), type_=ARRAY(String)))
            )
        statement = (
            select(batch)
            .where(
                batch.environment == environment,
                batch.account_label == account_label,
                selected,
            )
            .order_by(batch.entry_bar_time)
        )
        async with self._engine.connect() as conn:
            result = await conn.execute(statement)
            return [_batch_from_row(row) for row in result.mappings()]

    async def async_get_active_position_symbols(
        self, environment: str
    ) -> frozenset[str]:
        """Return symbols with a non-zero active or exiting position batch."""
        sql = """
        SELECT DISTINCT symbol
        FROM live_position_batches
        WHERE environment = :env
          AND status IN ('ACTIVE', 'EXITING')
          AND quantity > 0;
        """
        async with self._engine.connect() as conn:
            result = await conn.execute(text(sql), {"env": environment})
            return frozenset(result.scalars().all())

    async def async_get_recent_orders(
        self, environment: str, account_label: str, limit: int = 50
    ) -> list[Order]:
        sql = """
        SELECT environment, account_label, client_order_id, exchange_order_id,
               batch_id, symbol, side, position_side, order_type, quantity, price,
               entry_initial_limit_price, status, filled_quantity, average_price,
               created_at, updated_at,
               entry_reprice_attempted_at
        FROM live_orders
        WHERE environment = :env AND account_label = :acc
        ORDER BY created_at DESC
        LIMIT :limit;
        """
        async with self._engine.connect() as conn:
            res = await conn.execute(
                text(sql), {"env": environment, "acc": account_label, "limit": limit}
            )
            rows = res.mappings().all()
            return [_order_from_row(row) for row in rows]

    _INSERT_RUNTIME_EVENT = insert(StrategyRuntimeEventRow)

    async def _save_runtime_event(
        self,
        environment: str,
        account_label: str,
        observed_at: datetime,
        payload: dict[str, object],
        event_type: str,
        symbol: str | None,
    ) -> None:
        async with self._engine.begin() as connection:
            await connection.execute(
                self._INSERT_RUNTIME_EVENT,
                {
                    "event_id": str(uuid4()),
                    "run_id": f"nextgen:{environment}:{account_label}",
                    "event_type": event_type,
                    "occurred_at": observed_at,
                    "symbol": symbol,
                    "bucket_start": None,
                    "details": payload,
                },
            )

    async def async_save_runtime_status(
        self,
        environment: str,
        account_label: str,
        observed_at: datetime,
        payload: dict[str, Any],
    ) -> None:
        await self._save_runtime_event(
            environment,
            account_label,
            observed_at,
            payload,
            "nextgen_runtime_status",
            None,
        )

    async def async_save_entry_signal(
        self,
        environment: str,
        account_label: str,
        observed_at: datetime,
        payload: dict[str, Any],
    ) -> None:
        await self._save_runtime_event(
            environment,
            account_label,
            observed_at,
            payload,
            "nextgen_entry_signal",
            payload["symbol"],
        )

    async def async_save_exit_decision(
        self,
        environment: str,
        account_label: str,
        observed_at: datetime,
        payload: dict[str, Any],
    ) -> None:
        await self._save_runtime_event(
            environment,
            account_label,
            observed_at,
            payload,
            "nextgen_exit_decision",
            payload["symbol"],
        )

    _ACTIVE_HALT = (
        select(RiskHaltRow.halt_id)
        .where(
            RiskHaltRow.environment == bindparam("environment"),
            RiskHaltRow.account_label == bindparam("account_label"),
            RiskHaltRow.active.is_(True),
        )
        .exists()
    )
    _HALT_STATUS = select(_ACTIVE_HALT)

    async def async_has_active_halt(self, environment: str, account_label: str) -> bool:
        async with self._engine.connect() as conn:
            result = await conn.execute(
                self._HALT_STATUS,
                {"environment": environment, "account_label": account_label},
            )
            return bool(result.scalar_one())

    async def async_get_risk_config(
        self, environment: str, account_label: str
    ) -> RiskConfigSnapshot:
        async with async_sessionmaker(self._engine)() as session:
            row = await session.scalar(
                select(RiskConfigSnapshotRow)
                .where(
                    RiskConfigSnapshotRow.environment == environment,
                    RiskConfigSnapshotRow.account_label == account_label,
                )
                .order_by(RiskConfigSnapshotRow.created_at.desc())
                .limit(1)
            )
        if row is None:
            raise RuntimeError("No persisted risk configuration for account")
        return RiskConfigSnapshot(
            environment=row.environment,
            account_label=row.account_label,
            max_order_notional=row.max_order_notional,
            max_gross_notional=row.max_gross_notional,
            max_daily_loss=row.max_daily_loss,
            max_open_positions=row.max_open_positions,
            allow_reduce_only_while_draining=row.allow_reduce_only_while_draining,
            created_at=row.created_at,
        )

    async def async_get_historical_market_states(
        self, environment: str, symbols: list[str], limit: int
    ) -> list[MarketState15s]:
        if not symbols:
            return []
        requested = (
            func.unnest(bindparam("symbols", symbols, type_=ARRAY(String)))
            .table_valued(column("symbol", String), with_ordinality="ordinal")
            .render_derived(name="requested_symbols")
        )
        # Keep one index-backed top-N lookup per symbol inside a single statement.
        # A window over all history would scan far more rows than warmup needs.
        latest = (
            select(RuntimeMarketState15sRow)
            .where(
                RuntimeMarketState15sRow.environment == environment,
                RuntimeMarketState15sRow.symbol == requested.c.symbol,
            )
            .order_by(RuntimeMarketState15sRow.bucket_start.desc())
            .limit(limit)
            .correlate(requested)
            .lateral("latest_states")
        )
        # Project in constructor order, without materializing tracked ORM rows.
        # is_backfill is a transport flag and is never persisted.
        columns = [
            false() if field.name == "is_backfill" else latest.c[field.name]
            for field in fields(MarketState15s)
        ]
        statement = (
            select(*columns)
            .select_from(requested.join(latest, true()))
            .order_by(requested.c.ordinal, latest.c.bucket_start)
        )
        async with self._engine.connect() as connection:
            rows = await connection.execute(statement)
        return [MarketState15s(*row) for row in rows]

    async def async_get_signal_universe(
        self, observed_at: datetime, symbol: str
    ) -> dict[str, Any] | None:
        async with self._engine.connect() as connection:
            result = await connection.execute(
                text("""
                    SELECT e.symbol, e.gainer_rank, e.loser_rank,
                           s.observed_at AS snapshot_at
                    FROM universe_entries e
                    JOIN universe_snapshots s USING (snapshot_id)
                    WHERE e.symbol = :symbol AND e.snapshot_id = (
                        SELECT snapshot_id FROM universe_snapshots
                        WHERE activated = TRUE AND observed_at <= :observed_at
                        ORDER BY observed_at DESC LIMIT 1
                    )
                """),
                {"symbol": symbol, "observed_at": observed_at},
            )
            row = result.mappings().first()
            if row is None:
                return None
            return {
                "symbol": row["symbol"],
                "gainer_rank": row["gainer_rank"],
                "loser_rank": row["loser_rank"],
                "snapshot_at": row["snapshot_at"].isoformat(),
            }

    _ENTRY_ADMISSION = select(
        _ACTIVE_HALT.label("halted"),
        select(UniverseEntryRow.symbol)
        .where(
            UniverseEntryRow.snapshot_id
            == (
                select(UniverseSnapshotRow.snapshot_id)
                .where(
                    UniverseSnapshotRow.activated.is_(True),
                    UniverseSnapshotRow.observed_at <= bindparam("observed_at"),
                )
                .order_by(UniverseSnapshotRow.observed_at.desc())
                .limit(1)
                .scalar_subquery()
            ),
            UniverseEntryRow.symbol == bindparam("symbol"),
            UniverseEntryRow.gainer_rank <= bindparam("top_count"),
            UniverseEntryRow.utc_day_return > 0,
        )
        .exists()
        .label("eligible"),
    )

    async def async_get_entry_admission(
        self,
        environment: str,
        account_label: str,
        symbol: str,
        observed_at: datetime,
        top_count: int,
    ) -> EntryAdmission:
        """Read the live halt and one symbol's eligibility in the same snapshot."""
        async with self._engine.connect() as conn:
            result = await conn.execute(
                self._ENTRY_ADMISSION,
                {
                    "environment": environment,
                    "account_label": account_label,
                    "symbol": symbol,
                    "observed_at": observed_at,
                    "top_count": top_count,
                },
            )
            row = result.one()
            return EntryAdmission(halted=row.halted, eligible=row.eligible)
