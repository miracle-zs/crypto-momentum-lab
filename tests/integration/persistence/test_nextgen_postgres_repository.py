from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import async_sessionmaker

from crypto_momentum_lab.next_gen.models import Order, OrderStatus, PositionBatch
from crypto_momentum_lab.next_gen.persistence import (
    EntryAdmission,
    PostgresTradingRepository,
)
from crypto_momentum_lab.next_gen.sizing import EntrySizingSnapshot
from crypto_momentum_lab.persistence.postgres.runtime_state_partitions import (
    ensure_runtime_state_partitions,
)
from crypto_momentum_lab.persistence.postgres.session import (
    create_async_database_engine,
    create_execution_database_engine,
)
from crypto_momentum_lab.persistence.postgres.strategy_runtime_event_partitions import (
    ensure_event_partitions,
)

ENVIRONMENT = "test-nextgen-postgres"
ACCOUNT_LABEL = "a1"


@pytest.mark.integration
async def test_entry_admission_uses_current_halt_and_latest_active_snapshot(
    async_database_url: str,
) -> None:
    engine = create_async_database_engine(async_database_url)
    repo = PostgresTradingRepository(engine)
    observed = datetime.now(UTC)
    snapshot, inactive, future = uuid4(), uuid4(), uuid4()
    halt_id = str(uuid4())
    symbol = f"TEST{snapshot.hex[:10]}"
    try:
        async with engine.begin() as conn:
            await conn.execute(
                text("""
                    INSERT INTO universe_snapshots
                        (snapshot_id, observed_at, utc_day, config_hash, activated)
                    VALUES (:id, :at, :day, 'test', :active)
                """),
                [
                    dict(id=key, at=at, day=at.date(), active=active)
                    for key, at, active in (
                        (snapshot, observed, True),
                        (inactive, observed + timedelta(seconds=1), False),
                        (future, observed + timedelta(seconds=3), True),
                    )
                ],
            )
            await conn.execute(
                text("""
                    INSERT INTO universe_entries
                        (snapshot_id, symbol, gainer_rank, utc_day_return, is_target)
                    VALUES (:id, :symbol, 30, 0.01, true),
                           (:id, :flat, 1, 0, true)
                """),
                {"id": snapshot, "symbol": symbol, "flat": symbol + "FLAT"},
            )
        at = observed + timedelta(seconds=2)
        admission = repo.async_get_entry_admission
        account = (ENVIRONMENT, ACCOUNT_LABEL)
        assert await admission(*account, symbol, observed, 30) == EntryAdmission(
            False, True
        )
        assert not (await admission(*account, symbol, at, 29)).eligible
        assert not (await admission(*account, symbol + "FLAT", at, 30)).eligible
        assert not (
            await admission(*account, symbol, at + timedelta(seconds=1), 30)
        ).eligible

        async with engine.begin() as conn:
            await conn.execute(
                text("""
                    INSERT INTO risk_halts
                        (halt_id, environment, account_label, reason,
                         active, created_at, details)
                    VALUES (:id, :env, :account, 'test', true, now(), '{}')
                """),
                {"id": halt_id, "env": ENVIRONMENT, "account": ACCOUNT_LABEL},
            )
        assert await repo.async_has_active_halt(*account)
        assert await admission(*account, symbol, at, 30) == EntryAdmission(True, True)
        assert not (await admission(ENVIRONMENT, "other", symbol, at, 30)).halted
    finally:
        async with engine.begin() as conn:
            await conn.execute(
                text("DELETE FROM risk_halts WHERE halt_id=:id"), {"id": halt_id}
            )
            await conn.execute(
                text("DELETE FROM universe_snapshots WHERE snapshot_id=:id"),
                [{"id": key} for key in (snapshot, inactive, future)],
            )
        await engine.dispose()


@pytest.mark.integration
@pytest.mark.asyncio
async def test_entry_sizing_persists_and_isolates_accounts(
    async_database_url: str,
) -> None:
    environment = f"sizing-test-{uuid4().hex[:12]}"
    first = EntrySizingSnapshot(
        "daily", Decimal("0.4"), Decimal("1000"), datetime(2026, 10, 24, tzinfo=UTC)
    )
    second = EntrySizingSnapshot(
        "flat_reset", Decimal("0.25"), Decimal("2000"), first.sampled_at
    )
    engine = create_async_database_engine(async_database_url)
    try:
        repo = PostgresTradingRepository(engine)
        assert await repo.async_get_entry_sizing(environment, "a1") is None
        await repo.async_save_entry_sizing(environment, "a1", first)
        await repo.async_save_entry_sizing(environment, "a2", second)
        await engine.dispose()

        restarted = PostgresTradingRepository(engine)
        assert await restarted.async_get_entry_sizing(environment, "a1") == first
        assert await restarted.async_get_entry_sizing(environment, "a2") == second
        updated = EntrySizingSnapshot(
            "daily",
            Decimal("0.4"),
            Decimal("1500"),
            first.sampled_at + timedelta(days=1),
        )
        await restarted.async_save_entry_sizing(environment, "a1", updated)
        assert await restarted.async_get_entry_sizing(environment, "a1") == updated
        assert await restarted.async_get_entry_sizing(environment, "a2") == second
        assert (
            await restarted.async_get_entry_sizing(environment + "-other", "a1") is None
        )
    finally:
        async with engine.begin() as conn:
            await conn.execute(
                text("DELETE FROM entry_sizing_states WHERE environment = :env"),
                {"env": environment},
            )
        await engine.dispose()


@pytest.fixture
async def postgres_repo(
    async_database_url: str,
) -> AsyncIterator[PostgresTradingRepository]:
    engine = create_async_database_engine(async_database_url)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    day = datetime(2026, 7, 3, tzinfo=UTC)
    await ensure_runtime_state_partitions(
        factory, from_at=day, through=day + timedelta(days=1)
    )
    now = datetime.now(UTC)
    await ensure_event_partitions(
        factory, from_at=now - timedelta(days=1), through=now + timedelta(days=1)
    )
    repo = PostgresTradingRepository(engine)

    # 清理测试数据
    async with engine.begin() as conn:
        await conn.execute(
            text("DELETE FROM live_orders WHERE environment = :env;"),
            {"env": ENVIRONMENT},
        )
        await conn.execute(
            text("DELETE FROM live_position_batches WHERE environment = :env;"),
            {"env": ENVIRONMENT},
        )

    try:
        yield repo
    finally:
        async with engine.begin() as conn:
            await conn.execute(
                text("DELETE FROM live_orders WHERE environment = :env;"),
                {"env": ENVIRONMENT},
            )
            await conn.execute(
                text("DELETE FROM live_position_batches WHERE environment = :env;"),
                {"env": ENVIRONMENT},
            )
        await engine.dispose()


@pytest.mark.integration
@pytest.mark.asyncio
async def test_postgres_advisory_lock_mutual_exclusion(
    postgres_repo: PostgresTradingRepository,
) -> None:
    lock_key = f"{ENVIRONMENT}:{ACCOUNT_LABEL}"

    async with postgres_repo.acquire_dedicated_advisory_lock(lock_key):
        # 在第一个连接已持有锁时，第二个连接尝试获取相同锁应当抛出互斥阻断异常
        with pytest.raises(RuntimeError, match="已被另一进程持有"):
            async with postgres_repo.acquire_dedicated_advisory_lock(lock_key):
                pass

    # 退出 context 后，咨询锁应已释放，再次获取应成功
    async with postgres_repo.acquire_dedicated_advisory_lock(lock_key):
        pass


@pytest.mark.integration
@pytest.mark.asyncio
async def test_postgres_advisory_lock_survives_idle_transaction_timeout(
    async_database_url: str,
) -> None:
    owner_engine = create_execution_database_engine(async_database_url, pool_size=1)
    contender_engine = create_execution_database_engine(async_database_url, pool_size=1)
    owner = PostgresTradingRepository(owner_engine)
    contender = PostgresTradingRepository(contender_engine)
    lock_key = f"{ENVIRONMENT}:idle-timeout:{uuid4()}"
    try:
        # The single-connection pool returns this same session to the lock owner.
        async with owner_engine.begin() as connection:
            await connection.execute(
                text("SET idle_in_transaction_session_timeout = '200ms'")
            )
            owner_pid = await connection.scalar(text("SELECT pg_backend_pid()"))

        async with owner.acquire_dedicated_advisory_lock(lock_key):
            # Exercise a real PostgreSQL timeout, rather than a scheduling race.
            await asyncio.sleep(0.6)
            with pytest.raises(RuntimeError, match="已被另一进程持有"):
                async with contender.acquire_dedicated_advisory_lock(lock_key):
                    pass
            async with contender_engine.connect() as connection:
                activity = (
                    await connection.execute(
                        text(
                            "SELECT state, xact_start FROM pg_stat_activity "
                            "WHERE pid = :pid"
                        ),
                        {"pid": owner_pid},
                    )
                ).one()
                assert activity.state == "idle"
                assert activity.xact_start is None

        # A separate session can acquire the lock once the owner exits.
        async with contender.acquire_dedicated_advisory_lock(lock_key):
            pass
    finally:
        await owner_engine.dispose()
        await contender_engine.dispose()


@pytest.mark.integration
@pytest.mark.asyncio
async def test_postgres_save_and_retrieve_order(
    postgres_repo: PostgresTradingRepository,
) -> None:
    now = datetime.now(UTC)
    order = Order(
        environment=ENVIRONMENT,
        account_label=ACCOUNT_LABEL,
        client_order_id="cml_ord_001",
        batch_id="b_001",
        symbol="BTCUSDT",
        side="BUY",
        position_side="LONG",
        order_type="LIMIT",
        quantity=Decimal("0.5"),
        price=Decimal("60000.0"),
        entry_initial_limit_price=Decimal("60000.0"),
        entry_reprice_attempted_at=now,
        status=OrderStatus.SUBMITTED,
        exchange_order_id=123456789,
        created_at=now,
        updated_at=now,
    )

    await postgres_repo.async_save_order(order)

    (loaded,) = await postgres_repo.async_get_recent_orders(ENVIRONMENT, ACCOUNT_LABEL)
    assert loaded is not None
    assert loaded.client_order_id == "cml_ord_001"
    assert loaded.symbol == "BTCUSDT"
    assert loaded.side == "BUY"
    assert loaded.position_side == "LONG"
    assert loaded.status == OrderStatus.SUBMITTED
    assert loaded.quantity == Decimal("0.5")
    assert loaded.price == Decimal("60000.0")
    assert loaded.entry_initial_limit_price == Decimal("60000.0")
    assert loaded.exchange_order_id == 123456789

    # 测试 ON CONFLICT DO UPDATE
    order.status = OrderStatus.FILLED
    order.filled_qty = Decimal("0.5")
    order.avg_price = Decimal("60000.0")
    order.price = Decimal("61000.0")
    order.updated_at = datetime.now(UTC)
    await postgres_repo.async_save_order(order)

    (updated,) = await postgres_repo.async_get_recent_orders(ENVIRONMENT, ACCOUNT_LABEL)
    assert updated is not None
    assert updated.status == OrderStatus.FILLED
    assert updated.filled_qty == Decimal("0.5")
    assert updated.avg_price == Decimal("60000.0")
    assert updated.price == Decimal("61000.0")
    assert updated.entry_initial_limit_price == Decimal("60000.0")
    assert updated.entry_reprice_attempted_at == now


@pytest.mark.integration
@pytest.mark.asyncio
async def test_postgres_save_and_retrieve_batch(
    postgres_repo: PostgresTradingRepository,
) -> None:
    bar_time = datetime(2026, 10, 18, 12, 0, tzinfo=UTC)
    batch = PositionBatch(
        environment=ENVIRONMENT,
        account_label=ACCOUNT_LABEL,
        batch_id="b_002",
        symbol="ETHUSDT",
        position_side="LONG",
        quantity=Decimal("3.0"),
        entry_price=Decimal("3500.0"),
        entry_bar_time=bar_time,
        status="ACTIVE",
    )

    await postgres_repo.async_save_batch(batch)

    loaded = await postgres_repo.async_get_batch(ENVIRONMENT, ACCOUNT_LABEL, "b_002")
    assert loaded is not None
    assert loaded.batch_id == "b_002"
    assert loaded.symbol == "ETHUSDT"
    assert loaded.position_side == "LONG"
    assert loaded.quantity == Decimal("3.0")
    assert loaded.entry_price == Decimal("3500.0")
    assert loaded.status == "ACTIVE"


@pytest.mark.integration
@pytest.mark.asyncio
async def test_postgres_atomic_save_order_and_batch(
    postgres_repo: PostgresTradingRepository,
) -> None:
    from dataclasses import replace

    bar_time = datetime(2026, 10, 18, 12, 15, tzinfo=UTC)
    batch = PositionBatch(
        environment=ENVIRONMENT,
        account_label=ACCOUNT_LABEL,
        batch_id="b_003",
        symbol="SOLUSDT",
        position_side="LONG",
        quantity=Decimal("20.0"),
        entry_price=Decimal("150.0"),
        entry_bar_time=bar_time,
        status="ACTIVE",
    )
    order = Order(
        environment=ENVIRONMENT,
        account_label=ACCOUNT_LABEL,
        client_order_id="cml_ord_003",
        batch_id="b_003",
        symbol="SOLUSDT",
        side="BUY",
        position_side="LONG",
        order_type="MARKET",
        quantity=Decimal("20.0"),
        price=None,
        status=OrderStatus.FILLED,
        filled_qty=Decimal("20.0"),
        avg_price=Decimal("150.0"),
    )

    # A rejected batch must not leave a committed order behind.
    with pytest.raises(IntegrityError):
        await postgres_repo.async_save_order_and_batch(
            order, replace(batch, quantity=Decimal("-1"))
        )
    assert not await postgres_repo.async_get_recent_orders(ENVIRONMENT, ACCOUNT_LABEL)
    await postgres_repo.async_save_order_and_batch(order, batch)

    (loaded_order,) = await postgres_repo.async_get_recent_orders(
        ENVIRONMENT, ACCOUNT_LABEL
    )
    loaded_batch = await postgres_repo.async_get_batch(
        ENVIRONMENT, ACCOUNT_LABEL, "b_003"
    )

    assert loaded_order is not None
    assert loaded_order.client_order_id == "cml_ord_003"
    assert loaded_order.status == OrderStatus.FILLED

    assert loaded_batch is not None
    assert loaded_batch.batch_id == "b_003"
    assert loaded_batch.quantity == Decimal("20.0")
    assert loaded_batch.status == "ACTIVE"
    assert loaded_batch.updated_at == batch.updated_at
    assert loaded_order.updated_at == order.updated_at

    stale = replace(
        batch, quantity=Decimal("1"), updated_at=batch.updated_at - timedelta(seconds=1)
    )
    await postgres_repo.async_save_order_and_batch(
        replace(order, exchange_order_id=123), stale
    )
    (updated,) = await postgres_repo.async_get_recent_orders(ENVIRONMENT, ACCOUNT_LABEL)
    assert updated.exchange_order_id == 123
    assert (
        await postgres_repo.async_get_batch(ENVIRONMENT, ACCOUNT_LABEL, "b_003")
        == loaded_batch
    )


@pytest.mark.integration
@pytest.mark.asyncio
async def test_postgres_get_active_batches_and_recent_orders(
    postgres_repo: PostgresTradingRepository,
) -> None:
    t0 = datetime(2026, 10, 18, 10, 0, tzinfo=UTC)
    t1 = t0 + timedelta(minutes=15)
    t2 = t1 + timedelta(minutes=15)

    b1 = PositionBatch(
        environment=ENVIRONMENT,
        account_label=ACCOUNT_LABEL,
        batch_id="b_active",
        symbol="BTCUSDT",
        position_side="LONG",
        quantity=Decimal("0.1"),
        entry_price=Decimal("60000"),
        entry_bar_time=t0,
        status="ACTIVE",
    )
    b2 = PositionBatch(
        environment=ENVIRONMENT,
        account_label=ACCOUNT_LABEL,
        batch_id="b_exiting",
        symbol="ETHUSDT",
        position_side="LONG",
        quantity=Decimal("1.0"),
        entry_price=Decimal("3000"),
        entry_bar_time=t1,
        status="EXITING",
        exiting_quantity=Decimal("1.0"),
    )
    b3 = PositionBatch(
        environment=ENVIRONMENT,
        account_label=ACCOUNT_LABEL,
        batch_id="b_closed",
        symbol="SOLUSDT",
        position_side="LONG",
        quantity=Decimal("0"),
        entry_price=Decimal("150"),
        entry_bar_time=t2,
        status="CLOSED",
        realized_pnl=Decimal("25.0"),
    )

    await postgres_repo.async_save_batch(b1)
    await postgres_repo.async_save_batch(b2)
    await postgres_repo.async_save_batch(b3)

    active_batches = await postgres_repo.async_get_active_batches(
        ENVIRONMENT, ACCOUNT_LABEL
    )
    assert len(active_batches) == 2
    assert [b.batch_id for b in active_batches] == ["b_active", "b_exiting"]
    assert (
        await postgres_repo.async_get_batch(ENVIRONMENT, ACCOUNT_LABEL, "b_exiting")
        == active_batches[1]
    )

    # 保存 2 个订单并验证 async_get_recent_orders
    o1 = Order(
        environment=ENVIRONMENT,
        account_label=ACCOUNT_LABEL,
        client_order_id="ord_first",
        batch_id="b_active",
        symbol="BTCUSDT",
        side="BUY",
        position_side="LONG",
        order_type="LIMIT",
        quantity=Decimal("0.1"),
        price=Decimal("60000"),
        created_at=t0,
    )
    o2 = Order(
        environment=ENVIRONMENT,
        account_label=ACCOUNT_LABEL,
        client_order_id="ord_second",
        batch_id="b_exiting",
        symbol="ETHUSDT",
        side="SELL",
        position_side="LONG",
        order_type="MARKET",
        quantity=Decimal("1.0"),
        price=None,
        created_at=t1,
    )

    await postgres_repo.async_save_order(o1)
    await postgres_repo.async_save_order(o2)

    recent = await postgres_repo.async_get_recent_orders(
        ENVIRONMENT, ACCOUNT_LABEL, limit=10
    )
    assert len(recent) == 2
    # 按 created_at DESC 排序
    assert recent[0].client_order_id == "ord_second"
    assert recent[1].client_order_id == "ord_first"


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("symbols", "limit"),
    [
        (["BTCUSDT"], 2),
        (["ETHUSDT", "BTCUSDT"], 2),
        (["ETHUSDT", "MISSING", "BTCUSDT", "ETHUSDT"], 2),
        ([], 2),
        (["BTCUSDT", "ETHUSDT"], 0),
    ],
)
async def test_full_market_state_warmup_preserves_order_flow_fields(
    postgres_repo, symbols, limit
):
    from dataclasses import replace

    from sqlalchemy import delete, event, insert

    from crypto_momentum_lab.persistence.postgres.models import RuntimeMarketState15sRow
    from crypto_momentum_lab.persistence.postgres.runtime_state_repository import (
        runtime_state_row,
    )
    from tests.unit.persistence.postgres.test_runtime_state_repository import (
        fixture_state,
    )

    states = {
        symbol: [
            replace(fixture_state(symbol, i), environment=ENVIRONMENT)
            for i in range(count)
        ]
        for symbol, count in (("BTCUSDT", 3), ("ETHUSDT", 1))
    }
    other_environment = f"{ENVIRONMENT}-other"
    stored = [state for history in states.values() for state in history]
    stored.append(replace(stored[-1], environment=other_environment))
    queries = []

    def capture_query(conn, cursor, statement, parameters, context, executemany):
        queries.append(statement)

    async with postgres_repo._engine.begin() as connection:
        await connection.execute(
            delete(RuntimeMarketState15sRow).where(
                RuntimeMarketState15sRow.environment.in_(
                    (ENVIRONMENT, other_environment)
                ),
            )
        )
        await connection.execute(
            insert(RuntimeMarketState15sRow),
            [
                runtime_state_row(
                    row,
                    source_watermark_at=row.bucket_end,
                    input_sequence_min=None,
                    input_sequence_max=None,
                )
                for row in stored
            ],
        )
    event.listen(
        postgres_repo._engine.sync_engine, "before_cursor_execute", capture_query
    )
    try:
        loaded = await postgres_repo.async_get_historical_market_states(
            ENVIRONMENT, symbols, limit
        )
        expected = [
            state
            for symbol in symbols
            for state in (states.get(symbol, [])[-limit:] if limit else [])
        ]
        assert loaded == expected
        assert len(queries) == (1 if symbols else 0)
        if loaded:
            assert (
                loaded[-1].aggressive_buy_notional
                == expected[-1].aggressive_buy_notional
            )
            assert loaded[-1].last_ask_price == expected[-1].last_ask_price
    finally:
        event.remove(
            postgres_repo._engine.sync_engine, "before_cursor_execute", capture_query
        )
        async with postgres_repo._engine.begin() as connection:
            await connection.execute(
                delete(RuntimeMarketState15sRow).where(
                    RuntimeMarketState15sRow.environment.in_(
                        (ENVIRONMENT, other_environment)
                    ),
                )
            )


@pytest.mark.integration
@pytest.mark.asyncio
async def test_risk_configuration_is_required_and_scoped_to_account(postgres_repo):
    from dataclasses import asdict, replace

    from sqlalchemy import delete, insert

    from crypto_momentum_lab.persistence.postgres.models import RiskConfigSnapshotRow
    from tests.unit.next_gen.factories import risk_config

    config = replace(
        risk_config(ENVIRONMENT, "risk-test"), max_gross_notional=Decimal("321")
    )
    async with postgres_repo._engine.begin() as connection:
        await connection.execute(
            delete(RiskConfigSnapshotRow).where(
                RiskConfigSnapshotRow.environment == ENVIRONMENT,
            )
        )
        await connection.execute(
            insert(RiskConfigSnapshotRow).values(
                config_hash=config.config_hash,
                **asdict(config),
            )
        )
    try:
        loaded = await postgres_repo.async_get_risk_config(ENVIRONMENT, "risk-test")
        assert loaded == config
        with pytest.raises(RuntimeError, match="No persisted risk"):
            await postgres_repo.async_get_risk_config(ENVIRONMENT, "different-account")
    finally:
        async with postgres_repo._engine.begin() as connection:
            await connection.execute(
                delete(RiskConfigSnapshotRow).where(
                    RiskConfigSnapshotRow.environment == ENVIRONMENT,
                )
            )


@pytest.mark.integration
@pytest.mark.asyncio
async def test_dashboard_reads_nextgen_state_and_never_invents_margin(postgres_repo):
    from dataclasses import replace
    from pathlib import Path

    from sqlalchemy import delete
    from sqlalchemy.ext.asyncio import async_sessionmaker

    from crypto_momentum_lab.domain.account.models import AccountFillEvent
    from crypto_momentum_lab.live_rollout.runtime_manifest import (
        load_live_runtime_manifest,
    )
    from crypto_momentum_lab.next_gen.dashboard import NextGenDashboardQueries
    from crypto_momentum_lab.next_gen.db_models import (
        LiveOrderRow,
        LivePositionBatchRow,
    )
    from crypto_momentum_lab.operator_dashboard.status import OperationalStatus
    from crypto_momentum_lab.persistence.postgres.models import (
        AccountFillEventRow,
        StrategyRuntimeEventRow,
    )

    label = "nextgen-dashboard-test"
    now = datetime.now(UTC)
    manifest = load_live_runtime_manifest(
        Path("deploy/live-runtime.yaml"), environment={"CML_CODE_COMMIT": "test"}
    )
    config = replace(manifest.account("primary"), label=label)
    queries = NextGenDashboardQueries(
        async_sessionmaker(postgres_repo._engine), (config,), clock=lambda: now
    )
    batch = PositionBatch(
        "live",
        label,
        "dashboard-batch",
        "BTCUSDT",
        "LONG",
        Decimal("1"),
        Decimal("100"),
        now,
    )
    order = Order(
        "live",
        label,
        "e_dashboard_batch_01",
        batch.batch_id,
        "BTCUSDT",
        "BUY",
        "LONG",
        "LIMIT",
        Decimal("1"),
        Decimal("100"),
        status=OrderStatus.OPEN,
    )

    async def cleanup():
        async with postgres_repo._engine.begin() as connection:
            await connection.execute(
                delete(StrategyRuntimeEventRow).where(
                    StrategyRuntimeEventRow.run_id == f"nextgen:live:{label}",
                )
            )
            for model in (LiveOrderRow, LivePositionBatchRow, AccountFillEventRow):
                await connection.execute(
                    delete(model).where(model.account_label == label)
                )

    await cleanup()
    try:
        empty = await queries.account(account_label=label)
        assert empty.fills == empty.open_orders == empty.positions == []
        await postgres_repo.async_save_order_and_batch(order, batch)
        await postgres_repo.async_save_exit_decision(
            "live",
            label,
            now - timedelta(seconds=1),
            {
                "symbol": batch.symbol,
                "batch_id": batch.batch_id,
                "reason": "operator_drain",
            },
        )
        fill = AccountFillEvent(
            environment="live",
            account_label=label,
            symbol=batch.symbol,
            trade_id="t",
            order_id="123",
            side="SELL",
            price=Decimal("106"),
            quantity=Decimal("0.1"),
            realized_pnl=Decimal("0.6"),
            fee=Decimal("0.01"),
            fee_asset="USDT",
            trade_at=now,
            raw_payload={},
        )
        await postgres_repo.async_save_fill(fill)
        await postgres_repo.async_save_fill(replace(fill, symbol="ETHUSDT"))
        await postgres_repo.async_save_entry_signal(
            "live",
            label,
            now,
            {"signal_id": "dashboard-signal", "symbol": "BTCUSDT", "side": "long"},
        )
        await postgres_repo.async_save_order(
            Order(
                "live",
                label,
                "fm_dashboard_batch_01",
                batch.batch_id,
                "BTCUSDT",
                "SELL",
                "LONG",
                "MARKET",
                Decimal("0.1"),
                None,
                status=OrderStatus.FILLED,
                filled_qty=Decimal("0.1"),
                avg_price=Decimal("105"),
                exchange_order_id=123,
            )
        )
        await postgres_repo.async_save_runtime_status(
            "live",
            label,
            now,
            {
                "halt_active": False,
                "started_at": (now - timedelta(minutes=5)).isoformat(),
                "mode": "RUNNING",
                "ready": True,
                "strategy_name": "orderflow_impulse",
                "entry_gate_open": True,
                "exit_gate_open": True,
                "ws_connected": True,
                "balances": {"USDT": "1000"},
                "unrealized_pnl": "5",
                "account_equity": "1005",
                "market_data": {
                    "bucket_end": now.isoformat(),
                    "received_at": now.isoformat(),
                    "delay_ms": 443.1,
                },
            },
        )
        account = await queries.account(account_label=label)
        assert account.status is OperationalStatus.READY
        assert account.positions[0]["batch_id"] == batch.batch_id
        assert account.positions[0]["position_amt"] == "1.0000000000"
        assert account.open_orders[0]["client_order_id"] == order.client_order_id
        assert account.balances[0]["wallet_balance"] == "1000"
        assert account.balances[0]["available_balance"] is None
        assert account.summary["usdt_wallet_balance"] == "1000"
        assert account.summary["total_unrealized_pnl"] == "5"
        assert account.summary["recent_trade_count"] == 1
        assert account.summary["gross_position_notional"] is None
        assert account.live_signals[0]["signal_id"] == "dashboard-signal"
        assert account.fills[0]["is_exit"] is True
        assert account.fills[0]["aggregation"] == "fills"
        assert Decimal(account.fills[0]["price"]) == Decimal("106")
        assert Decimal(account.fills[0]["fee"]) == Decimal("0.01")
        assert account.fills[0]["close_path"] == "人工排空"
        metrics = await queries.live_account_metrics()
        point = metrics.accounts[0].metrics_curve[-1]
        assert Decimal(point.equity) == Decimal("1005")
        assert point.margin_used is None
        import httpx

        from crypto_momentum_lab.operator_dashboard.api import create_dashboard_app
        from crypto_momentum_lab.operator_dashboard.queries import DashboardQueries

        facade = DashboardQueries(
            async_sessionmaker(postgres_repo._engine),
            clock=lambda: now,
            nextgen_accounts=(config,),
        )
        app = create_dashboard_app(queries=facade)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            response = await client.get("/api/account", params={"account_label": label})
            assert response.status_code == 200, response.text
            assert response.json()["positions"][0]["batch_id"] == batch.batch_id
            response = await client.get("/api/readiness")
            assert response.status_code == 200, response.text
            assert response.json()["tradeability"]["entry_gate_open"] is True
            response = await client.get("/api/overview")
            runner = next(
                row
                for row in response.json()["services"]
                if row["name"] == "strategy-runner"
            )
            assert runner["status"] == "FRESH"
            assert runner["details"]["engine"] == "nextgen"
            assert runner["details"]["status"] == "READY"
            assert datetime.fromisoformat(
                runner["details"]["started_at"]
            ) == now - timedelta(minutes=5)
            response = await client.get("/api/performance")
            assert response.json()["market_data"]["market_delay_ms"] == 443.1
            assert (
                response.json()["market_data"]["latency_source"] == "strategy_receive"
            )
            response = await client.get(
                "/api/account",
                params={"account_label": label, "view": "legacy_history"},
            )
            assert response.status_code == 422, response.text
        stale = NextGenDashboardQueries(
            async_sessionmaker(postgres_repo._engine),
            (config,),
            clock=lambda: now + timedelta(seconds=181),
        )
        assert (await stale.live_accounts()).accounts[
            0
        ].status is OperationalStatus.STALE
        assert (await stale.market_performance()).market_delay_ms is None
    finally:
        await cleanup()


@pytest.mark.integration
@pytest.mark.asyncio
async def test_restore_batches_and_orders_in_three_account_scoped_reads(
    postgres_repo: PostgresTradingRepository,
) -> None:
    from dataclasses import replace
    from unittest.mock import AsyncMock

    from sqlalchemy import event

    from crypto_momentum_lab.next_gen.engine import AccountState
    from crypto_momentum_lab.next_gen.executor import OrderExecutor

    repo = postgres_repo
    batch = PositionBatch(
        ENVIRONMENT,
        ACCOUNT_LABEL,
        "held",
        "BTCUSDT",
        "LONG",
        Decimal("2"),
        Decimal("100"),
        datetime.now(UTC),
    )
    closed = replace(batch, batch_id="closed", status="CLOSED", quantity=Decimal("0"))
    await repo.async_save_batch(batch)
    await repo.async_save_batch(closed)
    await repo.async_save_batch(replace(closed, batch_id="unrelated"))
    await repo.async_save_batch(replace(batch, batch_id="second"))
    await repo.async_save_batch(replace(batch, account_label="other", batch_id="other"))
    exit_order = Order(
        ENVIRONMENT,
        ACCOUNT_LABEL,
        "fl_held_04",
        "held",
        "BTCUSDT",
        "SELL",
        "LONG",
        "LIMIT",
        Decimal("2"),
        Decimal("110"),
        OrderStatus.PARTIALLY_FILLED,
        filled_qty=Decimal("0.5"),
    )
    await repo.async_save_order(exit_order)
    await repo.async_save_order(
        replace(exit_order, client_order_id="fl_held_03", status=OrderStatus.CANCELED)
    )
    await repo.async_save_order(
        replace(exit_order, account_label="other", client_order_id="fl_held_99")
    )
    for key, symbol in (("closed", "BTCUSDT"), ("missing", "ETHUSDT")):
        await repo.async_save_order(
            Order(
                ENVIRONMENT,
                ACCOUNT_LABEL,
                f"e_{key}_01",
                key,
                symbol,
                "BUY",
                "LONG",
                "LIMIT",
                Decimal("1"),
                Decimal("100"),
                OrderStatus.OPEN,
            )
        )

    state = AccountState(ENVIRONMENT, ACCOUNT_LABEL, repo)
    executor = OrderExecutor(AsyncMock(), state, repo)
    queries = []

    def capture_query(conn, cursor, statement, parameters, context, executemany):
        queries.append(statement)

    event.listen(repo._engine.sync_engine, "before_cursor_execute", capture_query)
    try:
        await executor.load_active_state()
    finally:
        event.remove(repo._engine.sync_engine, "before_cursor_execute", capture_query)
        await executor.close()

    assert len(queries) == 3
    assert set(state.batches) == {"held", "second", "closed"}
    assert set(state.orders) == {
        "fl_held_03",
        "fl_held_04",
        "e_closed_01",
        "e_missing_01",
    }
    assert state.batches["held"].exit_order_counter == 4
    assert state.batches["held"].exiting_quantity == Decimal("1.5")
    assert state.batches["held"].status == "EXITING"
    assert state.batches["closed"].status == "CLOSED"
    assert len(state.active_entry_orders) == 2
    assert len(state.active_exit_orders) == 1
