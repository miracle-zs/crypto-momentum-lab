from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from sqlalchemy import delete
from sqlalchemy.ext.asyncio import async_sessionmaker

from crypto_momentum_lab.domain.market.models import AggTradeGap
from crypto_momentum_lab.domain.market.runtime_state_models import (
    RuntimeStateCursor,
    RuntimeStateSequenceRange,
)
from crypto_momentum_lab.persistence.postgres.models import (
    RuntimeMarketState15sRow,
    RuntimeMarketStateGapRow,
)
from crypto_momentum_lab.persistence.postgres.runtime_state_partitions import (
    ensure_runtime_state_partitions,
)
from crypto_momentum_lab.persistence.postgres.runtime_state_repository import (
    PostgresRuntimeMarketStateRepository,
)
from crypto_momentum_lab.persistence.postgres.session import (
    create_async_database_engine,
)
from tests.unit.persistence.postgres.test_runtime_state_repository import (
    fixture_state,
)


@pytest.fixture
async def runtime_state_repository(
    async_database_url: str,
) -> AsyncIterator[PostgresRuntimeMarketStateRepository]:
    engine = create_async_database_engine(async_database_url)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    day = datetime(2026, 7, 3, tzinfo=UTC)
    await ensure_runtime_state_partitions(
        factory, from_at=day, through=day + timedelta(days=1)
    )
    async with factory() as session:
        async with session.begin():
            await session.execute(delete(RuntimeMarketStateGapRow))
            await session.execute(delete(RuntimeMarketState15sRow))
    yield PostgresRuntimeMarketStateRepository(factory)
    await engine.dispose()


async def test_save_closed_states_is_idempotent_and_ordered(
    runtime_state_repository: PostgresRuntimeMarketStateRepository,
) -> None:
    first = fixture_state("ETHUSDT", 0)
    second = fixture_state("BTCUSDT", 0)

    await runtime_state_repository.save_closed_states(
        (first, second),
        source_watermark_at=datetime(2026, 7, 3, 0, 0, 45, tzinfo=UTC),
        sequence_range=RuntimeStateSequenceRange(1, 2),
    )
    await runtime_state_repository.save_closed_states(
        (first, second),
        source_watermark_at=datetime(2026, 7, 3, 0, 0, 45, tzinfo=UTC),
        sequence_range=RuntimeStateSequenceRange(1, 2),
    )

    rows = await runtime_state_repository.load_after(
        environment="research",
        cursor=RuntimeStateCursor(),
        limit=10,
    )

    assert tuple(row.symbol for row in rows) == ("BTCUSDT", "ETHUSDT")


async def test_conflicting_closed_state_fails(
    runtime_state_repository: PostgresRuntimeMarketStateRepository,
) -> None:
    state = fixture_state("BTCUSDT", 0)
    await runtime_state_repository.save_closed_states(
        (state,),
        source_watermark_at=datetime(2026, 7, 3, 0, 0, 45, tzinfo=UTC),
        sequence_range=RuntimeStateSequenceRange(1, 1),
    )

    conflicting = replace(state, close_price=state.close_price + 1)

    with pytest.raises(ValueError, match="runtime market state conflict"):
        await runtime_state_repository.save_closed_states(
            (conflicting,),
            source_watermark_at=datetime(2026, 7, 3, 0, 0, 45, tzinfo=UTC),
            sequence_range=RuntimeStateSequenceRange(1, 1),
        )


async def test_synthetic_duplicate_does_not_replace_event_backed_state(
    runtime_state_repository: PostgresRuntimeMarketStateRepository,
) -> None:
    state = fixture_state("BTCUSDT", 0)
    synthetic = replace(
        state,
        open_price=None,
        high_price=None,
        low_price=None,
        close_price=None,
        trade_count=0,
        trade_notional=Decimal("0"),
        aggressive_buy_notional=Decimal("0"),
        aggressive_sell_notional=Decimal("0"),
        last_bid_price=None,
        last_ask_price=None,
        spread=None,
        midpoint=None,
        mark_price=None,
        source_event_count=0,
        first_received_at=None,
        last_received_at=None,
    )

    await runtime_state_repository.save_closed_states(
        (state,),
        source_watermark_at=datetime(2026, 7, 3, 0, 0, 45, tzinfo=UTC),
        sequence_range=RuntimeStateSequenceRange(1, 3),
    )
    await runtime_state_repository.save_closed_states(
        (synthetic,),
        source_watermark_at=datetime(2026, 7, 3, 0, 1, tzinfo=UTC),
        sequence_range=RuntimeStateSequenceRange(),
    )

    rows = await runtime_state_repository.load_after(
        environment="research",
        cursor=RuntimeStateCursor(),
        limit=10,
    )

    assert rows[0].trade_count == state.trade_count
    assert rows[0].close_price == state.close_price


async def test_event_backed_state_replaces_synthetic_duplicate(
    runtime_state_repository: PostgresRuntimeMarketStateRepository,
) -> None:
    state = fixture_state("BTCUSDT", 0)
    synthetic = replace(
        state,
        open_price=None,
        high_price=None,
        low_price=None,
        close_price=None,
        trade_count=0,
        trade_notional=Decimal("0"),
        aggressive_buy_notional=Decimal("0"),
        aggressive_sell_notional=Decimal("0"),
        last_bid_price=None,
        last_ask_price=None,
        spread=None,
        midpoint=None,
        mark_price=None,
        source_event_count=0,
        first_received_at=None,
        last_received_at=None,
    )

    await runtime_state_repository.save_closed_states(
        (synthetic,),
        source_watermark_at=datetime(2026, 7, 3, 0, 0, 45, tzinfo=UTC),
        sequence_range=RuntimeStateSequenceRange(),
    )
    await runtime_state_repository.save_closed_states(
        (state,),
        source_watermark_at=datetime(2026, 7, 3, 0, 1, tzinfo=UTC),
        sequence_range=RuntimeStateSequenceRange(1, 3),
    )

    rows = await runtime_state_repository.load_after(
        environment="research",
        cursor=RuntimeStateCursor(),
        limit=10,
    )

    assert rows[0].trade_count == state.trade_count
    assert rows[0].close_price == state.close_price


async def test_conflict_rolls_back_mixed_inserts_and_synthetic_replacements(
    runtime_state_repository: PostgresRuntimeMarketStateRepository,
) -> None:
    repo = runtime_state_repository
    first, second, third = (fixture_state("BTCUSDT", index) for index in range(3))
    watermark = third.bucket_end
    sequence = RuntimeStateSequenceRange(1, 3)
    await repo.save_closed_states(
        (replace(first, source_event_count=0, trade_count=0),),
        source_watermark_at=watermark,
        sequence_range=RuntimeStateSequenceRange(),
    )
    await repo.save_closed_states(
        (second,), source_watermark_at=watermark, sequence_range=sequence
    )
    with pytest.raises(ValueError, match="runtime market state conflict"):
        await repo.save_closed_states(
            (first, third, replace(second, close_price=Decimal("105"))),
            source_watermark_at=watermark,
            sequence_range=sequence,
        )
    rows = await repo.load_after(
        environment="research", cursor=RuntimeStateCursor(), limit=10
    )
    assert [row.trade_count for row in rows] == [0, second.trade_count]

    await repo.save_closed_states(
        (first, second, third), source_watermark_at=watermark, sequence_range=sequence
    )
    rows = await repo.load_after(
        environment="research", cursor=RuntimeStateCursor(), limit=10
    )
    assert [row.trade_count for row in rows] == [2, 2, 2]


async def test_mark_incomplete_invalidates_existing_runtime_state(
    runtime_state_repository: PostgresRuntimeMarketStateRepository,
) -> None:
    state = fixture_state("BTCUSDT", 0)
    await runtime_state_repository.save_closed_states(
        (state,),
        source_watermark_at=datetime(2026, 7, 3, 0, 0, 45, tzinfo=UTC),
        sequence_range=RuntimeStateSequenceRange(1, 3),
    )
    await runtime_state_repository.mark_incomplete(
        AggTradeGap(
            environment="research",
            symbol="BTCUSDT",
            previous_id=10,
            current_id=13,
            previous_event_at=state.bucket_start + timedelta(seconds=1),
            current_event_at=state.bucket_start + timedelta(seconds=2),
            missing_count=2,
            reason="history_incomplete",
        )
    )

    rows = await runtime_state_repository.load_after(
        environment="research",
        cursor=RuntimeStateCursor(),
        limit=10,
    )

    assert rows[0].data_complete is False
    assert rows[0].missing_agg_trade_count == 2


async def test_gap_before_state_insert_is_replayed_after_restart(
    runtime_state_repository: PostgresRuntimeMarketStateRepository,
) -> None:
    state = fixture_state("BTCUSDT", 1)
    gap = AggTradeGap(
        environment="research",
        symbol="BTCUSDT",
        previous_id=10,
        current_id=13,
        previous_event_at=state.bucket_start + timedelta(seconds=1),
        current_event_at=state.bucket_start + timedelta(seconds=2),
        missing_count=2,
        reason="history_incomplete",
    )

    await runtime_state_repository.mark_incomplete(gap)
    await runtime_state_repository.mark_incomplete(gap)
    await runtime_state_repository.save_closed_states(
        (state,),
        source_watermark_at=datetime(2026, 7, 3, 0, 1, tzinfo=UTC),
        sequence_range=RuntimeStateSequenceRange(1, 1),
    )

    rows = await runtime_state_repository.load_after(
        environment="research",
        cursor=RuntimeStateCursor(),
        limit=10,
    )

    assert rows[0].data_complete is False
    assert rows[0].missing_agg_trade_count == 2
