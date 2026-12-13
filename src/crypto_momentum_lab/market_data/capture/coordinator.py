import asyncio
from collections.abc import Awaitable, Callable, Iterable
from datetime import UTC, datetime
from typing import Protocol

from crypto_momentum_lab.domain.market.models import (
    AggTradeGap,
    CaptureStream,
    ConnectionLifecycleEvent,
    DurableArchiveAcknowledgement,
    MarketDataState,
    QualityEvent,
    RawEnvelope,
)
from crypto_momentum_lab.domain.market.ports import RawArchive
from crypto_momentum_lab.market_data.capture.queue import (
    QUEUE_WARNING_UTILIZATION,
    BoundedEnvelopeQueue,
    EnvelopeBatch,
)


class QualityTracker(Protocol):
    def set_monitored_symbols(self, symbols: frozenset[str]) -> None: ...

    def observe(self, envelope: RawEnvelope) -> tuple[QualityEvent, ...]: ...

    def observe_lifecycle(
        self,
        event: ConnectionLifecycleEvent,
    ) -> tuple[QualityEvent, ...]: ...


class QualityRepository(Protocol):
    async def save_quality_events(self, events: Iterable[QualityEvent]) -> None: ...

    async def save_process_state(
        self,
        *,
        state: MarketDataState,
        occurred_at: datetime,
        reason: str | None,
    ) -> None: ...


type AcknowledgementSink = Callable[[DurableArchiveAcknowledgement], Awaitable[None]]
type EnvelopeSink = Callable[[RawEnvelope], Awaitable[None]]
type GapSink = Callable[[AggTradeGap], Awaitable[None]]


class EnvelopeRecovery(Protocol):
    def set_monitored_symbols(self, symbols: frozenset[str]) -> None: ...

    async def expand(
        self,
        batch: tuple[RawEnvelope, ...],
        *,
        bypass_network: bool = False,
    ) -> "EnvelopeRecoveryBatch": ...


class EnvelopeRecoveryBatch(Protocol):
    @property
    def envelopes(self) -> tuple[RawEnvelope, ...]: ...

    @property
    def unrecovered_gaps(self) -> tuple[AggTradeGap, ...]: ...


_DEFAULT_MAX_ARCHIVE_BATCH_SIZE = 1000
_DEFAULT_COOPERATIVE_YIELD_EVERY = 128


class CaptureCoordinator:
    def __init__(
        self,
        *,
        queue: BoundedEnvelopeQueue,
        archive: RawArchive,
        quality: QualityTracker,
        repository: QualityRepository,
        acknowledgement_sink: AcknowledgementSink | None = None,
        realtime_envelope_sink: EnvelopeSink | None = None,
        archived_envelope_sink: EnvelopeSink | None = None,
        envelope_recovery: EnvelopeRecovery | None = None,
        gap_sink: GapSink | None = None,
        archive_streams: frozenset[CaptureStream] | None = None,
        max_archive_batch_size: int = _DEFAULT_MAX_ARCHIVE_BATCH_SIZE,
        cooperative_yield_every: int = _DEFAULT_COOPERATIVE_YIELD_EVERY,
    ) -> None:
        if max_archive_batch_size <= 0:
            raise ValueError("max_archive_batch_size must be positive")
        if cooperative_yield_every <= 0:
            raise ValueError("cooperative_yield_every must be positive")
        self._queue = queue
        self._archive = archive
        self._quality = quality
        self._repository = repository
        self._acknowledgement_sink = acknowledgement_sink
        self._realtime_envelope_sink = realtime_envelope_sink
        self._archived_envelope_sink = archived_envelope_sink
        self._envelope_recovery = envelope_recovery
        self._gap_sink = gap_sink
        self._archive_streams = archive_streams
        self._max_archive_batch_size = max_archive_batch_size
        self._cooperative_yield_every = cooperative_yield_every
        self._warning_events = queue.max_events * QUEUE_WARNING_UTILIZATION
        self._warning_bytes = queue.max_bytes * QUEUE_WARNING_UTILIZATION
        self._stopping = False
        self._monitored_symbols: frozenset[str] | None = None
        self._filtered_book_ticker_events = 0

    @property
    def filtered_book_ticker_events(self) -> int:
        return self._filtered_book_ticker_events

    def set_monitored_symbols(self, symbols: frozenset[str]) -> None:
        """Bound ingress and continuity state to the active symbol set."""
        normalized = frozenset(symbol.upper() for symbol in symbols)
        self._monitored_symbols = normalized
        self._quality.set_monitored_symbols(normalized)
        if self._envelope_recovery is not None:
            self._envelope_recovery.set_monitored_symbols(normalized)

    def accepts_symbol(self, stream: CaptureStream, symbol: str) -> bool:
        if (
            self._monitored_symbols is not None
            and symbol.upper() not in self._monitored_symbols
        ):
            if stream is CaptureStream.BOOK_TICKER:
                self._filtered_book_ticker_events += 1
            return False
        return True

    async def submit(self, envelope: RawEnvelope) -> None:
        if envelope.symbol is not None and not self.accepts_symbol(
            envelope.stream, envelope.symbol
        ):
            return
        await self._queue.put(envelope)

    async def observe_lifecycle(
        self,
        event: ConnectionLifecycleEvent,
    ) -> None:
        await self._save_quality_events(self._quality.observe_lifecycle(event))

    async def run(self) -> None:
        while not self._stopping or self._queue.size:
            try:
                batch = await asyncio.wait_for(
                    self._queue.get_batch(self._max_archive_batch_size), timeout=0.1
                )
            except TimeoutError:
                continue
            await self._process_batch(batch)

    async def _process_batch(self, batch: EnvelopeBatch) -> None:
        try:
            processing_batch = batch.envelopes
            if self._envelope_recovery is not None:
                # A reconnect burst can exceed one batch with ample room left.
                bypass = (
                    self._queue.waiting_producers > 0
                    or self._queue.size >= self._warning_events
                    or self._queue.current_bytes >= self._warning_bytes
                )
                recovery = await self._envelope_recovery.expand(
                    batch.envelopes, bypass_network=bypass
                )
                processing_batch = recovery.envelopes
                await self._publish_gaps(recovery.unrecovered_gaps)

            await self._publish_batch(
                self._realtime_envelope_sink,
                processing_batch,
            )
            # Quality tracking is synchronous and ordered. Only actual I/O
            # needs a task. Keep archive acknowledgements tied to each append.
            archives: list[tuple[RawEnvelope, tuple[QualityEvent, ...]]] = []
            quality_events: list[QualityEvent] = []
            try:
                for envelope in processing_batch:
                    if (
                        self._archive_streams is None
                        or envelope.stream in self._archive_streams
                    ):
                        archives.append((envelope, self._quality.observe(envelope)))
                    elif envelope.stream is not CaptureStream.BOOK_TICKER:
                        quality_events.extend(self._quality.observe(envelope))
            except Exception as error:
                await self._halt(f"archive failure: {error}")
                raise
            tasks = [
                asyncio.create_task(self._archive_envelope(envelope, events))
                for envelope, events in archives
            ]
            if quality_events:
                tasks.append(
                    asyncio.create_task(
                        self._repository.save_quality_events(quality_events)
                    )
                )
            if tasks:
                results = await asyncio.gather(*tasks, return_exceptions=True)
                for result in results:
                    if isinstance(result, Exception):
                        await self._halt(f"archive failure: {result}")
                        raise result
            elif self._queue.size:
                # A backlogged queue can drain without any other suspension.
                await asyncio.sleep(0)

            await self._publish_batch(
                self._archived_envelope_sink,
                processing_batch,
            )
        finally:
            self._queue.batch_done(batch)

    async def _archive_envelope(
        self, envelope: RawEnvelope, quality_events: tuple[QualityEvent, ...]
    ) -> None:
        acknowledgement = await self._archive.append(envelope)
        await self._save_quality_events(quality_events)
        if acknowledgement is not None and self._acknowledgement_sink is not None:
            await self._acknowledgement_sink(acknowledgement)

    async def _save_quality_events(
        self,
        events: Iterable[QualityEvent],
    ) -> None:
        values = tuple(events)
        if not values:
            return
        await self._repository.save_quality_events(values)

    async def _publish_batch(
        self,
        sink: EnvelopeSink | None,
        batch: tuple[RawEnvelope, ...],
    ) -> None:
        if sink is None:
            return
        for index, envelope in enumerate(batch, start=1):
            await sink(envelope)
            if index % self._cooperative_yield_every == 0:
                await asyncio.sleep(0)

    async def _publish_gaps(self, gaps: tuple[AggTradeGap, ...]) -> None:
        if self._gap_sink is None:
            return
        for gap in gaps:
            await self._gap_sink(gap)

    async def stop(self) -> None:
        self._stopping = True
        await self._queue.close()
        await self._queue.join()
        await self._archive.close()

    async def _halt(self, reason: str) -> None:
        await self._repository.save_process_state(
            state=MarketDataState.HALTED,
            occurred_at=datetime.now(UTC),
            reason=reason,
        )
