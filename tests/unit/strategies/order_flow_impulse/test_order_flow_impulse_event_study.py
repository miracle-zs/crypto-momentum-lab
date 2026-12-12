from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from crypto_momentum_lab.domain.market.models import MarketState15s
from crypto_momentum_lab.strategies.order_flow_impulse import (
    OrderFlowDirection,
    OrderFlowImpulseConfig,
    event_study,
    find_order_flow_impulses,
)


@pytest.mark.parametrize("invalid_price", ["NaN", "sNaN", "Infinity", "-Infinity"])
@pytest.mark.parametrize("invalid_index", [4, 6], ids=["impulse_start", "impulse_end"])
def test_candidate_skips_non_finite_impulse_endpoint_prices(
    invalid_price: str,
    invalid_index: int,
) -> None:
    states = [_state(i, Decimal("100"), notional=Decimal("100")) for i in range(4)] + [
        _state(i, Decimal(100 + i - 4), notional=Decimal("300"), buy=Decimal("250"))
        for i in range(4, 7)
    ]
    # Build a valid state first: fixture bid/ask arithmetic on sNaN would fail
    # before exercising the production metrics call site.
    states[invalid_index] = replace(
        states[invalid_index], close_price=Decimal(invalid_price)
    )
    assert event_study._candidate_at(tuple(states), 6, _config()) is None


def test_finds_upward_impulse_with_aligned_aggression_and_intensity() -> None:
    states = (
        _state(0, Decimal("100.00"), notional=Decimal("100")),
        _state(1, Decimal("100.00"), notional=Decimal("100")),
        _state(2, Decimal("100.00"), notional=Decimal("100")),
        _state(3, Decimal("100.00"), notional=Decimal("100")),
        _state(4, Decimal("100.00"), notional=Decimal("300"), buy=Decimal("250")),
        _state(5, Decimal("101.00"), notional=Decimal("300"), buy=Decimal("250")),
        _state(6, Decimal("102.00"), notional=Decimal("300"), buy=Decimal("250")),
        _state(7, Decimal("103.00"), notional=Decimal("200"), buy=Decimal("150")),
        _state(8, Decimal("101.50"), notional=Decimal("200"), buy=Decimal("80")),
    )

    events = find_order_flow_impulses(states, _config())

    assert len(events) == 1
    event = events[0]
    assert event.symbol == "BTCUSDT"
    assert event.direction is OrderFlowDirection.UP
    assert event.detected_at == states[6].bucket_start
    assert event.impulse_start_price == Decimal("100.00")
    assert event.impulse_end_price == Decimal("102.00")
    assert event.impulse_return_pct == Decimal("0.02")
    assert event.breakout_level == Decimal("101.00")
    assert event.breakout_distance_pct == Decimal("0.009900990099009900990099009901")
    assert event.aggressive_imbalance == Decimal("0.6666666666666666666666666667")
    assert event.notional_intensity == Decimal("3")
    assert event.forward_returns[1] == Decimal("0.009803921568627450980392156863")
    assert event.forward_returns[2] == Decimal("-0.004901960784313725490196078431")
    assert event.max_favorable_return == event.forward_returns[1]
    assert event.max_adverse_return == event.forward_returns[2]


def test_finds_downward_impulse_with_aligned_aggression_and_intensity() -> None:
    states = (
        _state(0, Decimal("100.00"), notional=Decimal("100")),
        _state(1, Decimal("100.00"), notional=Decimal("100")),
        _state(2, Decimal("100.00"), notional=Decimal("100")),
        _state(3, Decimal("100.00"), notional=Decimal("100")),
        _state(4, Decimal("100.00"), notional=Decimal("300"), sell=Decimal("250")),
        _state(5, Decimal("99.00"), notional=Decimal("300"), sell=Decimal("250")),
        _state(6, Decimal("98.00"), notional=Decimal("300"), sell=Decimal("250")),
        _state(7, Decimal("97.00"), notional=Decimal("200"), sell=Decimal("150")),
    )

    events = find_order_flow_impulses(states, _config())

    assert len(events) == 1
    event = events[0]
    assert event.direction is OrderFlowDirection.DOWN
    assert event.impulse_return_pct == Decimal("0.02")
    assert event.breakout_level == Decimal("99.00")
    assert event.forward_returns[1] == Decimal("0.01020408163265306122448979592")


def test_rejects_price_impulse_when_aggressive_imbalance_is_weak() -> None:
    states = (
        _state(0, Decimal("100.00"), notional=Decimal("100")),
        _state(1, Decimal("100.00"), notional=Decimal("100")),
        _state(2, Decimal("100.00"), notional=Decimal("100")),
        _state(3, Decimal("100.00"), notional=Decimal("100")),
        _state(4, Decimal("100.00"), notional=Decimal("300"), buy=Decimal("160")),
        _state(5, Decimal("101.00"), notional=Decimal("300"), buy=Decimal("160")),
        _state(6, Decimal("102.00"), notional=Decimal("300"), buy=Decimal("160")),
    )

    assert find_order_flow_impulses(states, _config()) == ()


def test_rejects_imbalance_without_notional_expansion() -> None:
    states = (
        _state(0, Decimal("100.00"), notional=Decimal("200")),
        _state(1, Decimal("100.00"), notional=Decimal("200")),
        _state(2, Decimal("100.00"), notional=Decimal("200")),
        _state(3, Decimal("100.00"), notional=Decimal("200")),
        _state(4, Decimal("100.00"), notional=Decimal("100"), buy=Decimal("90")),
        _state(5, Decimal("101.00"), notional=Decimal("100"), buy=Decimal("90")),
        _state(6, Decimal("102.00"), notional=Decimal("100"), buy=Decimal("90")),
    )

    assert find_order_flow_impulses(states, _config()) == ()


def test_skips_missing_price_and_insufficient_history() -> None:
    missing_price = (
        _state(0, Decimal("100.00"), notional=Decimal("100")),
        _state(1, Decimal("100.00"), notional=Decimal("100")),
        _state(2, Decimal("100.00"), notional=Decimal("100")),
        _state(3, Decimal("100.00"), notional=Decimal("100")),
        _state(4, None, notional=Decimal("300"), buy=Decimal("250")),
        _state(5, Decimal("101.00"), notional=Decimal("300"), buy=Decimal("250")),
        _state(6, Decimal("102.00"), notional=Decimal("300"), buy=Decimal("250")),
    )
    insufficient_history = missing_price[3:]

    assert find_order_flow_impulses(missing_price, _config()) == ()
    assert find_order_flow_impulses(insufficient_history, _config()) == ()


def test_requires_confirmation_and_applies_cooldown() -> None:
    config = OrderFlowImpulseConfig(
        impulse_window_buckets=3,
        baseline_window_buckets=4,
        breakout_window_buckets=4,
        min_return_pct=Decimal("0.01"),
        min_aggressive_imbalance=Decimal("0.50"),
        min_notional_intensity=Decimal("2"),
        confirmation_buckets=2,
        cooldown_buckets=4,
        forward_horizon_buckets=(1,),
        min_notional_5m_vs_30m=Decimal("0"),
    )
    states = (
        _state(0, Decimal("100.00"), notional=Decimal("100")),
        _state(1, Decimal("100.00"), notional=Decimal("100")),
        _state(2, Decimal("100.00"), notional=Decimal("100")),
        _state(3, Decimal("100.00"), notional=Decimal("100")),
        _state(4, Decimal("100.00"), notional=Decimal("300"), buy=Decimal("250")),
        _state(5, Decimal("101.00"), notional=Decimal("300"), buy=Decimal("250")),
        _state(6, Decimal("102.00"), notional=Decimal("300"), buy=Decimal("250")),
        _state(7, Decimal("102.50"), notional=Decimal("300"), buy=Decimal("250")),
        _state(8, Decimal("103.00"), notional=Decimal("300"), buy=Decimal("250")),
        _state(9, Decimal("103.50"), notional=Decimal("300"), buy=Decimal("250")),
    )

    events = find_order_flow_impulses(states, config)

    assert len(events) == 1
    assert events[0].detected_at == states[7].bucket_start


def test_applies_causal_five_minute_volume_ratio_filter() -> None:
    states = [
        _state(
            index,
            Decimal("100.00"),
            notional=Decimal("100") if index < 137 else Decimal("300"),
        )
        for index in range(137)
    ]
    states.extend(
        (
            _state(137, Decimal("100.00"), notional=Decimal("300"), buy=Decimal("250")),
            _state(138, Decimal("100.50"), notional=Decimal("300"), buy=Decimal("250")),
            _state(139, Decimal("102.00"), notional=Decimal("300"), buy=Decimal("250")),
        )
    )

    enabled = replace(_config(), min_notional_5m_vs_30m=Decimal("1.25"))
    events = find_order_flow_impulses(tuple(states), enabled)

    assert len(events) == 1
    assert events[0].detected_at == states[-1].bucket_start
    assert events[0].notional_5m_vs_30m == Decimal("1.3")
    assert (
        find_order_flow_impulses(
            tuple(states),
            replace(enabled, min_notional_5m_vs_30m=Decimal("1.50")),
        )
        == ()
    )


@pytest.mark.parametrize("confirmation", (1, 2, 5, 145))
@pytest.mark.parametrize("cooldown", (0, 4))
@pytest.mark.parametrize("volume_threshold", ("0", "1.25"))
def test_volume_scan_bound_preserves_legacy_events(
    monkeypatch: pytest.MonkeyPatch,
    confirmation: int,
    cooldown: int,
    volume_threshold: str,
) -> None:
    config = replace(
        _config(),
        confirmation_buckets=confirmation,
        cooldown_buckets=cooldown,
        min_notional_5m_vs_30m=Decimal(volume_threshold),
    )
    price = Decimal("100")
    items = []
    for i in range(190):
        expanding = i % 40 >= 25
        price += Decimal("0.8") if expanding else Decimal("-0.3")
        notional = Decimal("300") if expanding else Decimal("100")
        items.append(_state(i, price, notional=notional, buy=notional * Decimal("0.9")))
    rising = tuple(items)
    falling = tuple(
        replace(
            state,
            symbol="ETHUSDT",
            open_price=Decimal("200") - state.open_price,
            high_price=Decimal("200") - state.high_price,
            low_price=Decimal("200") - state.low_price,
            close_price=Decimal("200") - state.close_price,
            midpoint=Decimal("200") - state.midpoint,
            aggressive_buy_notional=state.aggressive_sell_notional,
            aggressive_sell_notional=state.aggressive_buy_notional,
        )
        for state in rising
    )
    gap = rising[:130] + rising[131:]
    missing = (
        rising[:138] + (_state(138, None, notional=Decimal("100")),) + rising[139:]
    )
    for states in (
        rising[:139],
        rising[:140],
        rising,
        falling,
        gap,
        missing,
        tuple(reversed(rising + falling)),
    ):
        actual = find_order_flow_impulses(states, config)
        with monkeypatch.context() as legacy:
            legacy.setattr(
                event_study,
                "_first_candidate_index",
                lambda cfg: max(
                    cfg.baseline_window_buckets + cfg.impulse_window_buckets - 1,
                    cfg.breakout_window_buckets,
                ),
            )
            expected = find_order_flow_impulses(states, config)
        assert actual == expected
        for index in (138, 139, 147, 185, 189):
            timestamp = rising[index].bucket_start
            assert find_order_flow_impulses(
                states, config, detected_at=timestamp
            ) == tuple(event for event in expected if event.detected_at == timestamp)


def test_single_bucket_detection_only_checks_requested_trigger(monkeypatch):
    config = replace(_config(), cooldown_buckets=0)
    states = tuple(
        _state(i, Decimal("100"), notional=Decimal("100")) for i in range(20)
    ) + tuple(
        _state(i, Decimal(80 + i), notional=Decimal("300"), buy=Decimal("250"))
        for i in range(20, 23)
    )
    expected = find_order_flow_impulses(states, config)
    assert [event.detected_at for event in expected] == [
        states[21].bucket_start, states[22].bucket_start
    ]
    calls = []
    candidate_at = event_study._candidate_at

    def record_candidate(states, index, config):
        calls.append(index)
        return candidate_at(states, index, config)

    monkeypatch.setattr(event_study, "_candidate_at", record_candidate)
    assert find_order_flow_impulses(
        reversed(states), config, detected_at=states[-1].bucket_start
    ) == (expected[-1],)
    assert calls == [22]


def _config() -> OrderFlowImpulseConfig:
    return OrderFlowImpulseConfig(
        impulse_window_buckets=3,
        baseline_window_buckets=4,
        breakout_window_buckets=4,
        min_return_pct=Decimal("0.01"),
        min_aggressive_imbalance=Decimal("0.50"),
        min_notional_intensity=Decimal("2"),
        confirmation_buckets=1,
        cooldown_buckets=2,
        forward_horizon_buckets=(1, 2),
        min_notional_5m_vs_30m=Decimal("0"),
    )


def _state(
    bucket_index: int,
    close_price: Decimal | None,
    *,
    notional: Decimal,
    buy: Decimal | None = None,
    sell: Decimal | None = None,
) -> MarketState15s:
    bucket_start = datetime(2026, 6, 20, 0, 0, tzinfo=UTC) + timedelta(
        seconds=15 * bucket_index
    )
    bucket_end = bucket_start + timedelta(seconds=15)
    if buy is not None:
        buy_notional = buy
        sell_notional = sell if sell is not None else notional - buy_notional
    elif sell is not None:
        sell_notional = sell
        buy_notional = notional - sell_notional
    else:
        buy_notional = notional / Decimal("2")
        sell_notional = notional - buy_notional
    return MarketState15s(
        schema_version=1,
        exchange="binance-usdm",
        environment="research",
        symbol="BTCUSDT",
        bucket_start=bucket_start,
        bucket_end=bucket_end,
        open_price=close_price,
        high_price=close_price,
        low_price=close_price,
        close_price=close_price,
        trade_count=10 if close_price is not None else 0,
        trade_notional=notional,
        aggressive_buy_notional=buy_notional,
        aggressive_sell_notional=sell_notional,
        last_bid_price=None if close_price is None else close_price - Decimal("0.01"),
        last_ask_price=None if close_price is None else close_price + Decimal("0.01"),
        spread=None if close_price is None else Decimal("0.02"),
        midpoint=close_price,
        liquidation_count=0,
        liquidation_notional=Decimal("0"),
        mark_price=close_price,
        closed_kline_count=0,
        source_event_count=10,
        first_received_at=bucket_start,
        last_received_at=bucket_end,
    )
