from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from crypto_momentum_lab.domain.market.models import MarketState15s
from crypto_momentum_lab.domain.strategy import (
    RejectionReason,
    StrategyRunIdentity,
    StrategySide,
    deterministic_config_hash,
)
from crypto_momentum_lab.strategies.order_flow_impulse import (
    OrderFlowImpulseConfig,
    OrderFlowImpulseRuntimeConfig,
    OrderFlowImpulseRuntimeStrategy,
    event_study,
)

pytestmark = pytest.mark.contract


def test_omitting_no_signal_preserves_signals_cooldown_and_checkpoints() -> None:
    detailed = _strategy()
    live = _strategy()
    missing = replace(
        _state(0, Decimal("100")), close_price=None, midpoint=None, mark_price=None
    )
    quiet = tuple(_state(i, Decimal("100")) for i in range(1, 10))
    impulse = tuple(
        _state(10 + i, Decimal(100 + i), notional=Decimal(300), buy=Decimal(250))
        for i in range(3)
    )
    reasons = set()
    signals = 0
    for state in (missing, *quiet, *impulse, _state(13, Decimal("102"))):
        expected = detailed.on_market_state(state)
        actual = live.on_market_state(state, report_no_signal=False)
        reasons.update(r.reason for r in expected.rejections)
        signals += len(expected.signals)
        assert actual == replace(
            expected,
            rejections=tuple(
                r for r in expected.rejections if r.reason != RejectionReason.NO_SIGNAL
            ),
        )
        assert live.checkpoint() == detailed.checkpoint()
    assert signals == 1
    assert reasons == {
        RejectionReason.MISSING_REQUIRED_PRICE,
        RejectionReason.INSUFFICIENT_WARMUP,
        RejectionReason.NO_SIGNAL,
        RejectionReason.COOLDOWN_ACTIVE,
    }


def test_orderflow_impulse_emits_long_signal_on_buy_imbalance() -> None:
    strategy = _strategy()
    states = _impulse_states()

    decision = _last_decision(strategy, states)

    assert len(decision.signals) == 1
    assert len(decision.candidates) == 1
    signal = decision.signals[0]
    assert signal.strategy_name == "orderflow_impulse"
    assert signal.side is StrategySide.LONG
    assert signal.detected_at == states[-1].bucket_end
    assert signal.source_state_at == states[-1].bucket_start
    assert signal.reason == "orderflow_impulse"
    assert signal.features["direction"] == "up"
    assert signal.features["impulse_trade_count"] == 30
    assert signal.features["impulse_trade_notional"] == "900"
    assert signal.features["aggressive_buy_notional"] == "750"
    assert signal.features["aggressive_sell_notional"] == "150"
    assert signal.features["baseline_notional"] == "300"
    assert signal.features["liquidation_notional"] == "0"
    assert decision.candidates[0].desired_notional == Decimal("100")
    assert decision.candidates[0].created_at == states[-1].bucket_end


def test_orderflow_impulse_accepts_missing_midpoint_when_trade_price_exists() -> None:
    strategy = _strategy()

    decision = strategy.on_market_state(_state(0, Decimal("100"), midpoint=None))

    assert decision.signals == ()
    assert decision.rejections[0].reason is RejectionReason.INSUFFICIENT_WARMUP


def test_orderflow_impulse_keeps_missing_close_when_midpoint_exists() -> None:
    strategy = _strategy()
    state = replace(
        _state(0, Decimal("100"), notional=Decimal("0")),
        open_price=None,
        high_price=None,
        low_price=None,
        close_price=None,
        midpoint=Decimal("100"),
        mark_price=Decimal("100"),
        trade_count=0,
    )

    decision = strategy.on_market_state(state)

    assert decision.signals == ()
    assert decision.rejections[0].reason is RejectionReason.INSUFFICIENT_WARMUP
    assert strategy.buffered_state_count == 1


def test_volume_filter_requires_140_consecutive_states_for_warmup() -> None:
    strategy = _strategy(min_notional_5m_vs_30m=Decimal("1.50"))

    assert strategy.required_data().warmup_buckets == 140


def test_volume_filter_does_not_recompute_impossible_historical_candidates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    strategy = _strategy(min_notional_5m_vs_30m=Decimal("1.25"))
    states = tuple(_state(i, Decimal("100")) for i in range(156))
    for state in states[:-1]:
        strategy.warm_market_state(state)
    candidate_calls: list[int] = []
    original = event_study._candidate_at

    def record_candidate(states, index, config):
        candidate_calls.append(index)
        return original(states, index, config)

    monkeypatch.setattr(event_study, "_candidate_at", record_candidate)

    decision = strategy.on_market_state(states[-1])

    assert decision.signals == ()
    # Flat prices at the trigger rule out the entire historical scan.
    assert candidate_calls == []


def test_return_filter_checks_trigger_before_final_confirmation() -> None:
    strategy = _strategy(confirmation_buckets=2)
    # The final three buckets move less than 1%, but the trigger moved 2%.
    confirmation = _state(7, Decimal("101.50"), buy=Decimal("90"))
    decision = _last_decision(strategy, (*_impulse_states(), confirmation))
    assert len(decision.signals) == 1
    assert decision.signals[0].side is StrategySide.LONG


def test_orderflow_impulse_checkpoint_omits_market_buffer_payload() -> None:
    strategy = _strategy()
    _last_decision(strategy, _impulse_states())

    checkpoint = strategy.checkpoint()

    assert checkpoint.warmup_buckets_by_symbol == {"BTCUSDT": 7}
    assert "market_state_buffers" not in checkpoint.payload
    assert checkpoint.payload["signal_sequence"] == 1


def test_orderflow_impulse_warm_recovery_advances_last_processed_watermark() -> None:
    strategy = _strategy()
    state = _state(0, Decimal("100"), notional=Decimal("100"))

    strategy.warm_market_state(state)

    checkpoint = strategy.checkpoint()

    assert checkpoint.last_processed_at_by_symbol == {
        "BTCUSDT": state.bucket_start,
    }
    assert checkpoint.warmup_buckets_by_symbol == {"BTCUSDT": 1}
    assert checkpoint.payload["signal_sequence"] == 0


def test_orderflow_impulse_warm_recovery_advances_over_missing_price_bucket() -> None:
    strategy = _strategy()
    state = replace(
        _state(0, Decimal("100"), notional=Decimal("0")),
        open_price=None,
        high_price=None,
        low_price=None,
        close_price=None,
        last_bid_price=None,
        last_ask_price=None,
        midpoint=None,
        mark_price=None,
    )

    strategy.warm_market_state(state)

    checkpoint = strategy.checkpoint()

    assert checkpoint.last_processed_at_by_symbol == {
        "BTCUSDT": state.bucket_start,
    }
    assert checkpoint.warmup_buckets_by_symbol == {}


def test_orderflow_impulse_warm_recovery_keeps_missing_close_with_midpoint() -> None:
    strategy = _strategy()
    state = replace(
        _state(0, Decimal("100"), notional=Decimal("0")),
        open_price=None,
        high_price=None,
        low_price=None,
        close_price=None,
        midpoint=Decimal("100"),
        mark_price=Decimal("100"),
        trade_count=0,
    )

    strategy.warm_market_state(state)

    checkpoint = strategy.checkpoint()

    assert checkpoint.last_processed_at_by_symbol == {
        "BTCUSDT": state.bucket_start,
    }
    assert checkpoint.warmup_buckets_by_symbol == {"BTCUSDT": 1}


def test_orderflow_impulse_resets_symbol_after_a_market_data_gap() -> None:
    strategy = _strategy()
    _last_decision(strategy, _impulse_states())

    strategy.reset_symbol("BTCUSDT")

    decision = strategy.on_market_state(
        _state(20, Decimal("102.00"), notional=Decimal("100"))
    )

    assert decision.signals == ()
    assert decision.rejections[0].reason is RejectionReason.INSUFFICIENT_WARMUP
    assert strategy.buffered_state_count == 1


def _strategy(
    *,
    min_notional_5m_vs_30m: Decimal = Decimal("0"),
    confirmation_buckets: int = 1,
) -> OrderFlowImpulseRuntimeStrategy:
    config = OrderFlowImpulseRuntimeConfig(
        event_config=OrderFlowImpulseConfig(
            impulse_window_buckets=3,
            baseline_window_buckets=4,
            breakout_window_buckets=4,
            min_return_pct=Decimal("0.01"),
            min_aggressive_imbalance=Decimal("0.50"),
            min_notional_intensity=Decimal("2"),
            confirmation_buckets=confirmation_buckets,
            cooldown_buckets=2,
            forward_horizon_buckets=(1,),
            min_notional_5m_vs_30m=min_notional_5m_vs_30m,
        ),
        candidate_notional=Decimal("100"),
        candidate_ttl_buckets=2,
    )
    identity = StrategyRunIdentity(
        run_id="run-1",
        strategy_name="orderflow_impulse",
        strategy_version="v0",
        config_hash=deterministic_config_hash(config),
        code_commit="unknown",
        created_at=datetime(2026, 7, 4, 0, 0, tzinfo=UTC),
        source_paths=("memory",),
    )
    return OrderFlowImpulseRuntimeStrategy(config=config, identity=identity)


def _last_decision(
    strategy: OrderFlowImpulseRuntimeStrategy,
    states: tuple[MarketState15s, ...],
):
    decision = None
    for state in states:
        decision = strategy.on_market_state(state)
    assert decision is not None
    return decision


def _impulse_states() -> tuple[MarketState15s, ...]:
    return (
        _state(0, Decimal("100.00"), notional=Decimal("100")),
        _state(1, Decimal("100.00"), notional=Decimal("100")),
        _state(2, Decimal("100.00"), notional=Decimal("100")),
        _state(3, Decimal("100.00"), notional=Decimal("100")),
        _state(4, Decimal("100.00"), notional=Decimal("300"), buy=Decimal("250")),
        _state(5, Decimal("101.00"), notional=Decimal("300"), buy=Decimal("250")),
        _state(6, Decimal("102.00"), notional=Decimal("300"), buy=Decimal("250")),
    )


def _state(
    bucket_index: int,
    close_price: Decimal,
    *,
    notional: Decimal = Decimal("100"),
    buy: Decimal | None = None,
    midpoint: Decimal | None | object = "default",
) -> MarketState15s:
    bucket_start = datetime(2026, 7, 4, 0, 0, tzinfo=UTC) + timedelta(
        seconds=15 * bucket_index
    )
    buy_notional = notional / Decimal("2") if buy is None else buy
    sell_notional = notional - buy_notional
    resolved_midpoint = close_price if midpoint == "default" else midpoint
    return MarketState15s(
        schema_version=1,
        exchange="binance-usdm",
        environment="research",
        symbol="BTCUSDT",
        bucket_start=bucket_start,
        bucket_end=bucket_start + timedelta(seconds=15),
        open_price=close_price,
        high_price=close_price,
        low_price=close_price,
        close_price=close_price,
        trade_count=10,
        trade_notional=notional,
        aggressive_buy_notional=buy_notional,
        aggressive_sell_notional=sell_notional,
        last_bid_price=close_price - Decimal("0.01"),
        last_ask_price=close_price + Decimal("0.01"),
        spread=Decimal("0.02"),
        midpoint=resolved_midpoint,
        liquidation_count=0,
        liquidation_notional=Decimal("0"),
        mark_price=close_price,
        closed_kline_count=0,
        source_event_count=10,
        first_received_at=bucket_start,
        last_received_at=bucket_start + timedelta(seconds=15),
    )
