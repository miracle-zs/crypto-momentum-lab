import asyncio
import json
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

import pytest
import zstandard

import crypto_momentum_lab.persistence.raw_files.recovery as recovery_module
from crypto_momentum_lab.domain.market.models import RawEnvelope
from crypto_momentum_lab.persistence.raw_files.archive import serialize_envelope
from crypto_momentum_lab.persistence.raw_files.recovery import (
    recover_archive_root,
    recover_temporary_archive,
)


async def test_recovery_preserves_complete_records_and_quarantines_source(
    tmp_path: Path,
    raw_envelope: RawEnvelope,
) -> None:
    temporary = write_truncated_archive(tmp_path, raw_envelope)

    result = await recover_temporary_archive(
        temporary,
        archive_root=tmp_path,
        environment="test",
        capture_version="test",
    )

    assert result.manifest.row_count == 1
    assert result.manifest.recovery_status == "recovered"
    assert result.discarded_bytes > 0
    assert result.quarantined_path.exists()
    assert result.quarantined_path.suffix == ".quarantined"
    assert not temporary.exists()


async def test_recovery_rejects_boolean_integer_fields(
    tmp_path: Path,
    raw_envelope: RawEnvelope,
) -> None:
    temporary = _temporary_path(tmp_path)
    temporary.parent.mkdir(parents=True)
    payload = json.loads(serialize_envelope(raw_envelope))
    payload["local_sequence"] = True
    temporary.write_bytes(
        zstandard.ZstdCompressor(level=1).compress(json.dumps(payload).encode())
    )

    with pytest.raises(ValueError, match="expected integer value"):
        await recover_temporary_archive(
            temporary,
            archive_root=tmp_path,
            environment="test",
            capture_version="test",
        )

    assert temporary.exists()


async def test_recovery_commits_multiple_batches_without_serial_timer_waits(
    tmp_path: Path,
    raw_envelope: RawEnvelope,
) -> None:
    temporary = _temporary_path(tmp_path)
    temporary.parent.mkdir(parents=True)
    rows = b"".join(
        serialize_envelope(replace(raw_envelope, local_sequence=index))
        for index in range(1, 252)
    )
    temporary.write_bytes(zstandard.ZstdCompressor(level=1).compress(rows))

    result = await asyncio.wait_for(
        recover_temporary_archive(
            temporary,
            archive_root=tmp_path,
            environment="test",
            capture_version="test",
        ),
        timeout=2,
    )

    assert result.manifest.row_count == 251


async def test_clean_shutdown_skips_only_one_scan(
    tmp_path: Path,
) -> None:
    marker = tmp_path / recovery_module.CLEAN_SHUTDOWN_MARKER
    marker.touch()
    with patch.object(recovery_module.os, "scandir") as scan:
        results = await recover_archive_root(
            tmp_path, environment="test", capture_version="test"
        )
        scan.assert_not_called()
    assert results == ()
    assert not marker.exists()

    # The following run crashes before close. Its temporary must be found.
    temporary = _temporary_path(tmp_path)
    temporary.parent.mkdir(parents=True)
    temporary.write_bytes(b"partial-frame")
    await recover_archive_root(tmp_path, environment="test", capture_version="test")
    assert not temporary.exists()
    assert tuple((tmp_path / ".recovery-quarantine").rglob("*.quarantined"))


async def test_recovery_quarantines_empty_temporary_and_continues(
    tmp_path: Path,
) -> None:
    temporary = _temporary_path(tmp_path)
    temporary.parent.mkdir(parents=True)
    temporary.write_bytes(b"partial-frame")

    results = await recover_archive_root(
        tmp_path,
        environment="test",
        capture_version="test",
    )

    assert results == ()
    assert not temporary.exists()
    assert tuple((tmp_path / ".recovery-quarantine").rglob("*.quarantined"))


async def test_root_recovery_runs_a_bounded_number_of_rebuilds_concurrently(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for symbol in ("AAAUSDT", "BBBUSDT", "CCCUSDT"):
        temporary = _temporary_path(tmp_path, symbol=symbol)
        temporary.parent.mkdir(parents=True, exist_ok=True)
        temporary.write_bytes(b"interrupted")

    active_rebuilds = 0
    maximum_active_rebuilds = 0

    async def rebuild(
        temporary: Path,
        **kwargs: object,
    ) -> recovery_module.RecoveryResult:
        nonlocal active_rebuilds, maximum_active_rebuilds
        del kwargs
        active_rebuilds += 1
        maximum_active_rebuilds = max(maximum_active_rebuilds, active_rebuilds)
        await asyncio.sleep(0)
        active_rebuilds -= 1
        return recovery_module.RecoveryResult(
            manifest=None,  # type: ignore[arg-type]
            quarantined_path=temporary,
            discarded_bytes=0,
        )

    monkeypatch.setattr(recovery_module, "recover_temporary_archive", rebuild)

    results = await recover_archive_root(
        tmp_path,
        environment="test",
        capture_version="test",
        max_concurrency=2,
    )

    assert maximum_active_rebuilds == 2
    assert [result.quarantined_path.parent.parent.name for result in results] == [
        "symbol=AAAUSDT",
        "symbol=BBBUSDT",
        "symbol=CCCUSDT",
    ]


async def test_recovery_keeps_source_when_rebuild_fails(
    tmp_path: Path,
    raw_envelope: RawEnvelope,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    temporary = write_truncated_archive(tmp_path, raw_envelope)

    async def fail_rebuild(*args: object, **kwargs: object) -> None:
        del args, kwargs
        raise RuntimeError("rebuild failed")

    monkeypatch.setattr(recovery_module, "_append_in_batches", fail_rebuild)
    with pytest.raises(RuntimeError, match="rebuild failed"):
        await recover_temporary_archive(
            temporary,
            archive_root=tmp_path,
            environment="test",
            capture_version="test",
        )

    assert temporary.exists()


def write_truncated_archive(
    tmp_path: Path,
    raw_envelope: RawEnvelope,
) -> Path:
    temporary = _temporary_path(tmp_path)
    temporary.parent.mkdir(parents=True)
    frame = zstandard.ZstdCompressor(level=1).compress(
        serialize_envelope(raw_envelope)
    )
    temporary.write_bytes(frame + b"partial-frame")
    return temporary


def _temporary_path(tmp_path: Path, *, symbol: str = "BTCUSDT") -> Path:
    return (
        tmp_path
        / "exchange=binance-usdm"
        / "date=2026-06-15"
        / "stream=aggTrade"
        / f"symbol={symbol}"
        / "hour=02"
        / (
            "00000000-0000-0000-0000-000000000001-"
            "00000000000000000001.jsonl.zst.tmp"
        )
    )
