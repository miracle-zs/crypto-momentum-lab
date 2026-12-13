import os
import pwd
import subprocess
import sys
from pathlib import Path

import yaml


def test_volume_init_reuses_only_successful_repairs(tmp_path: Path) -> None:
    service = yaml.safe_load(Path("compose.server.yaml").read_text())["services"][
        "volume-init"
    ]
    assert service["user"] == "root"
    assert service["command"] == ["cml", "/app/data", "/app/research-data"]
    script = Path("docker") / Path(service["entrypoint"][-1]).name
    assert (
        f"COPY {script} {service['entrypoint'][-1]}" in Path("Dockerfile").read_text()
    )
    volumes = [tmp_path / "data", tmp_path / "research-data"]
    for volume in volumes:
        volume.mkdir()
    user = pwd.getpwuid(os.getuid())
    command = [sys.executable, "-I", str(script), user.pw_name, *volumes]
    calls = tmp_path / "calls"
    chown = tmp_path / "chown"
    chown.write_text('#!/bin/sh\necho "$@" >> "$CALLS"\nexit "$STATUS"\n')
    chown.chmod(0o755)
    env = dict(os.environ, PATH=str(tmp_path), CALLS=str(calls), STATUS="0")
    for _ in range(2):
        subprocess.run(command, check=True, env=env)
    owner = f"{user.pw_uid}:{user.pw_gid}"
    assert calls.read_text().splitlines() == [f"-R {owner} {v}" for v in volumes]

    marker = volumes[1] / ".cml-volume-owner"
    marker.write_text("old-owner")
    failed = subprocess.run(command, env=env | {"STATUS": "1"}, check=False)
    assert failed.returncode != 0
    assert not marker.exists()
    subprocess.run(command, check=True, env=env)
    assert marker.read_text() == owner
    assert calls.read_text().splitlines()[2:] == [f"-R {owner} {volumes[1]}"] * 2
