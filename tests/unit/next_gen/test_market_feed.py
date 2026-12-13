from __future__ import annotations

import asyncio
import json
from dataclasses import replace
from decimal import Decimal
from unittest.mock import AsyncMock

import pytest

from crypto_momentum_lab.domain.market.models import MarketState15s
from crypto_momentum_lab.domain.market.state_codec import market_state_to_payload
from crypto_momentum_lab.next_gen.client import BinanceOrderRejectedError
from crypto_momentum_lab.next_gen.market_feed import MarketDataFeed
from tests.unit.persistence.postgres.test_runtime_state_repository import fixture_state


@pytest.mark.asyncio
async def test_rejected_order_does_not_discard_remaining_market_states():
    seen = []

    async def consume(state):
        seen.append(state.symbol)
        if state.symbol == "BTCUSDT":
            raise BinanceOrderRejectedError(-2019, "Margin is insufficient.")

    feed = MarketDataFeed(symbols=["BTCUSDT", "ETHUSDT"], on_market_state=consume)
    await feed._dispatch_message(
        {
            "states": [
                market_state_to_payload(fixture_state("BTCUSDT", 0)),
                market_state_to_payload(
                    replace(fixture_state("BTCUSDT", 0), symbol="ETHUSDT")
                ),
            ]
        }
    )
    assert seen == ["BTCUSDT", "ETHUSDT"]


@pytest.mark.asyncio
async def test_market_feed_rejects_1m_kline_stream() -> None:
    received_bars: list[MarketState15s] = []

    feed = MarketDataFeed(
        symbols=["BTCUSDT"],
        on_market_state=received_bars.append,
    )

    sample_binance_msg = {
        "stream": "btcusdt@kline_1m",
        "data": {
            "e": "kline",
            "E": 1729252800000,
            "s": "BTCUSDT",
            "k": {
                "t": 1729252740000,
                "T": 1729252799999,
                "s": "BTCUSDT",
                "i": "1m",
                "o": "68000.10",
                "c": "68100.50",
                "h": "68150.00",
                "l": "67980.00",
                "v": "12.345",
            },
        },
    }

    await feed._dispatch_message(sample_binance_msg)

    # 1m kline must NOT be accepted as 15s bar!
    assert len(received_bars) == 0


@pytest.mark.asyncio
async def test_market_feed_hub_dispatch() -> None:
    received_bars: list[MarketState15s] = []

    feed = MarketDataFeed(
        symbols=["ETHUSDT"],
        on_market_state=received_bars.append,
    )

    market_state = replace(
        fixture_state("BTCUSDT", 0),
        symbol="ETHUSDT",
        open_price=Decimal("2600"),
        high_price=Decimal("2620"),
        low_price=Decimal("2595"),
        close_price=Decimal("2615.50"),
        trade_notional=Decimal("100.5"),
    )
    sample_hub_msg = {"states": [market_state_to_payload(market_state)]}

    await feed._dispatch_message(sample_hub_msg)

    assert len(received_bars) == 1
    bar = received_bars[0]
    assert bar.symbol == "ETHUSDT"
    assert bar.open_price == Decimal("2600.00")
    assert bar.high_price == Decimal("2620.00")
    assert bar.low_price == Decimal("2595.00")
    assert bar.close_price == Decimal("2615.50")
    assert bar.trade_notional == Decimal("100.5")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("url", "compression"),
    [
        ("ws://market-data:8766", None),
        ("ws://127.0.0.1:8766", None),
        ("wss://market-data.example.org", "deflate"),
    ],
)
async def test_market_feed_connection_and_dispatch(
    monkeypatch: pytest.MonkeyPatch, url: str, compression: str | None
) -> None:
    received_bars: list[MarketState15s] = []
    stop_event = asyncio.Event()

    class MockWSStream:
        def __init__(self) -> None:
            state = replace(fixture_state("BTCUSDT", 0), close_price=Decimal("65050"))
            self.messages = [json.dumps({"states": [market_state_to_payload(state)]})]

        async def send(self, message: str) -> None:
            assert json.loads(message)["type"] == "subscribe_market_states"

        async def recv(self) -> str:
            return json.dumps(
                {"type": "market_state_hub_ready", "environment": "research"}
            )

        def __aiter__(self) -> MockWSStream:
            return self

        async def __anext__(self) -> str:
            if self.messages:
                return self.messages.pop(0)
            stop_event.set()
            raise asyncio.CancelledError()

        async def close(self) -> None:
            pass

    connect = AsyncMock(return_value=MockWSStream())
    monkeypatch.setattr(
        "crypto_momentum_lab.next_gen.market_feed.websockets.connect", connect
    )

    feed = MarketDataFeed(
        symbols=["BTCUSDT"],
        on_market_state=received_bars.append,
        hub_url=url,
        initial_backoff=0.01,
    )

    await feed.run(stop_event=stop_event)

    connect.assert_awaited_once()
    assert connect.await_args.kwargs["compression"] == compression
    assert len(received_bars) == 1
    assert received_bars[0].close_price == Decimal("65050")
    await feed.close()
    assert feed.is_connected is False


@pytest.mark.asyncio
async def test_unexpected_state_handler_error_reconnects_market_feed() -> None:
    stop_event = asyncio.Event()
    state = fixture_state("BTCUSDT", 0)
    connector_calls = 0

    class MockWSStream:
        def __init__(self, *, send_state: bool) -> None:
            self.messages = (
                [json.dumps({"states": [market_state_to_payload(state)]})]
                if send_state
                else []
            )

        async def send(self, message: str) -> None:
            assert json.loads(message)["type"] == "subscribe_market_states"

        async def recv(self) -> str:
            return json.dumps(
                {"type": "market_state_hub_ready", "environment": "research"}
            )

        def __aiter__(self) -> MockWSStream:
            return self

        async def __anext__(self) -> str:
            if self.messages:
                return self.messages.pop(0)
            stop_event.set()
            raise asyncio.CancelledError

        async def close(self) -> None:
            pass

    async def mock_connector(url: str) -> MockWSStream:
        nonlocal connector_calls
        connector_calls += 1
        return MockWSStream(send_state=connector_calls == 1)

    async def fail_handler(market_state: MarketState15s) -> None:
        raise RuntimeError(f"failed {market_state.symbol}")

    feed = MarketDataFeed(
        symbols=["BTCUSDT"],
        on_market_state=fail_handler,
        ws_connector=mock_connector,
        initial_backoff=0,
    )

    await feed.run(stop_event=stop_event)

    assert connector_calls == 2
    assert feed.is_connected is False


@pytest.mark.asyncio
async def test_shared_bucket_preserves_prices_and_rejects_invalid_rows():
    received: list[MarketState15s] = []
    feed = MarketDataFeed(["BTCUSDT", "ETHUSDT"], received.append)
    row = market_state_to_payload(fixture_state("BTCUSDT", 0))
    await feed._dispatch_message(
        {
            "states": [
                {**row, "close_price": True},
                {**row, "bucket_end": "2026-07-03T00:00:15"},
                {**row, "close_price": "0.000", "trade_notional": 123},
                {
                    **row,
                    "symbol": "ETHUSDT",
                    "close_price": None,
                    "midpoint": 2.75,
                },
            ]
        }
    )
    btc, eth = received
    assert btc.bucket_end == eth.bucket_end
    assert str(btc.effective_price) == "0.000"
    assert btc.trade_notional == Decimal("123")
    assert eth.effective_price == Decimal("2.75")
    assert replace(eth, midpoint=None).effective_price == eth.mark_price
    assert replace(eth, midpoint=None, mark_price=None).effective_price is None
