from dataclasses import replace
from datetime import UTC, datetime, timedelta
from uuid import UUID

from crypto_momentum_lab.domain.market.models import (
    CaptureRoute,
    CaptureStream,
    ConnectionLifecycleEvent,
    QualityCategory,
    RawEnvelope,
)
from crypto_momentum_lab.market_data.quality.tracker import (
    StreamQualityTracker,
)


def test_duplicate_exchange_sequence_is_recorded(
    raw_envelope: RawEnvelope,
) -> None:
    tracker = StreamQualityTracker()

    assert tracker.observe(raw_envelope) == ()
    events = tracker.observe(raw_envelope)

    assert [event.category for event in events] == [QualityCategory.DUPLICATE]


def test_duplicate_matching_keeps_json_types_and_ignores_object_key_order(
    raw_envelope: RawEnvelope,
) -> None:
    tracker = StreamQualityTracker()
    tracker.observe(replace(raw_envelope, raw_payload={"a": True, "b": 2}))
    assert tracker.observe(replace(raw_envelope, raw_payload={"a": 1, "b": 2})) == ()
    events = tracker.observe(replace(raw_envelope, raw_payload={"b": 2, "a": 1}))
    assert [event.category for event in events] == [QualityCategory.DUPLICATE]


def test_numeric_sequence_gap_is_recorded(
    raw_envelope: RawEnvelope,
) -> None:
    assert raw_envelope.symbol is not None
    tracker = StreamQualityTracker()
    tracker.observe(replace(raw_envelope, exchange_sequence="10"))

    events = tracker.observe(
        replace(
            raw_envelope,
            local_sequence=2,
            exchange_sequence="12",
        )
    )

    assert events[0].category is QualityCategory.SEQUENCE_GAP
    assert events[0].details == {"previous": "10", "current": "12"}
    assert (
        tracker.known_gap_count(
            connection_session_id=raw_envelope.connection_session_id,
            stream=raw_envelope.stream,
            symbol=raw_envelope.symbol,
        )
        == 1
    )


def test_tracker_resets_symbol_after_intentional_unsubscribe(
    raw_envelope: RawEnvelope,
) -> None:
    assert raw_envelope.symbol is not None
    tracker = StreamQualityTracker()
    tracker.set_monitored_symbols(frozenset({raw_envelope.symbol}))
    tracker.observe(replace(raw_envelope, exchange_sequence="10"))

    tracker.set_monitored_symbols(frozenset())
    assert (
        tracker.observe(
            replace(
                raw_envelope,
                local_sequence=2,
                exchange_sequence="50",
            )
        )
        == ()
    )
    tracker.set_monitored_symbols(frozenset({raw_envelope.symbol}))

    assert (
        tracker.observe(
            replace(
                raw_envelope,
                local_sequence=3,
                exchange_sequence="100",
            )
        )
        == ()
    )
    assert (
        tracker.known_gap_count(
            connection_session_id=raw_envelope.connection_session_id,
            stream=raw_envelope.stream,
            symbol=raw_envelope.symbol,
        )
        == 0
    )


def test_tracker_preserves_continuity_for_symbols_still_monitored(
    raw_envelope: RawEnvelope,
) -> None:
    assert raw_envelope.symbol is not None
    tracker = StreamQualityTracker()
    tracker.set_monitored_symbols(frozenset({raw_envelope.symbol}))
    tracker.observe(replace(raw_envelope, exchange_sequence="10"))

    tracker.set_monitored_symbols(frozenset({raw_envelope.symbol, "ETHUSDT"}))
    events = tracker.observe(
        replace(
            raw_envelope,
            local_sequence=2,
            exchange_sequence="12",
        )
    )

    assert [event.category for event in events] == [QualityCategory.SEQUENCE_GAP]


def test_event_time_regression_is_recorded(
    raw_envelope: RawEnvelope,
) -> None:
    assert raw_envelope.exchange_event_at is not None
    tracker = StreamQualityTracker()
    tracker.observe(raw_envelope)

    regression = tracker.observe(
        replace(
            raw_envelope,
            local_sequence=2,
            exchange_event_at=raw_envelope.exchange_event_at - timedelta(seconds=1),
        )
    )
    assert regression[0].category is QualityCategory.EVENT_TIME_REGRESSION


def test_connection_lifecycle_events_are_recorded() -> None:
    tracker = StreamQualityTracker()
    opened = ConnectionLifecycleEvent(
        session_id=UUID(int=1),
        route=CaptureRoute.MARKET,
        stream=CaptureStream.AGG_TRADE,
        symbols=("BTCUSDT",),
        occurred_at=datetime(2026, 6, 15, 2, 0, tzinfo=UTC),
        opened=True,
        reason=None,
    )
    closed = replace(opened, opened=False, reason="closed")

    events = (
        *tracker.observe_lifecycle(opened),
        *tracker.observe_lifecycle(closed),
    )

    assert [event.category for event in events] == [
        QualityCategory.CONNECTION_OPENED,
        QualityCategory.CONNECTION_CLOSED,
    ]
    assert events[1].details["reason"] == "closed"


def test_closed_sessions_are_pruned_by_lifecycle_after_retention(
    raw_envelope: RawEnvelope,
) -> None:
    assert raw_envelope.symbol is not None
    tracker = StreamQualityTracker(closed_session_retention_seconds=10)
    tracker.observe(replace(raw_envelope, exchange_sequence="10"))
    tracker.observe(replace(raw_envelope, local_sequence=2, exchange_sequence="12"))
    closed_at = raw_envelope.received_at + timedelta(seconds=2)
    closed_event = ConnectionLifecycleEvent(
        session_id=raw_envelope.connection_session_id,
        route=raw_envelope.route,
        stream=raw_envelope.stream,
        symbols=(raw_envelope.symbol,),
        occurred_at=closed_at,
        opened=False,
        reason="closed",
    )
    tracker.observe_lifecycle(closed_event)

    tracker.observe_lifecycle(
        replace(
            closed_event,
            session_id=UUID(int=2),
            occurred_at=closed_at + timedelta(seconds=5),
            opened=True,
            reason=None,
        )
    )
    assert (
        tracker.known_gap_count(
            connection_session_id=raw_envelope.connection_session_id,
            stream=raw_envelope.stream,
            symbol=raw_envelope.symbol,
        )
        == 1
    )

    tracker.observe_lifecycle(
        replace(
            closed_event,
            session_id=UUID(int=3),
            occurred_at=closed_at + timedelta(seconds=11),
            opened=True,
            reason=None,
        )
    )
    assert (
        tracker.known_gap_count(
            connection_session_id=raw_envelope.connection_session_id,
            stream=raw_envelope.stream,
            symbol=raw_envelope.symbol,
        )
        == 0
    )
    assert (
        tracker.observe(
            replace(
                raw_envelope,
                local_sequence=3,
                exchange_sequence="12",
                received_at=closed_at + timedelta(seconds=11),
            )
        )
        == ()
    )
