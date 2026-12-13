"""Repair each volume once per service UID/GID. Remove its marker to force a rescan."""

import pwd
import subprocess
import sys
from pathlib import Path

user = pwd.getpwnam(sys.argv[1])
owner = f"{user.pw_uid}:{user.pw_gid}"
for volume in map(Path, sys.argv[2:]):
    marker = volume / ".cml-volume-owner"
    root = volume.stat()
    if (
        (root.st_uid, root.st_gid) == (user.pw_uid, user.pw_gid)
        and marker.is_file()
        and marker.read_text() == owner
    ):
        continue

    marker.unlink(missing_ok=True)
    subprocess.run(["chown", "-R", owner, str(volume)], check=True)
    with marker.open("x") as completed:
        completed.write(owner)
