"""Filesystem primitives shared by every writer.

The atomic-rename + ``fsync`` pattern is the bedrock of the
crash-consistency story (spec section 2.1 "Failure safety rule"). It lives
here so every output type uses the exact same code path.
"""

from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path


def atomic_write_text(target: Path, content: str) -> None:
    """Write ``content`` to ``target`` atomically.

    Steps: create a temp file in the same directory, write fully, ``flush``,
    ``fsync``, then ``os.replace`` over the final path. The same-directory
    constraint is what makes the rename atomic on POSIX filesystems.

    A crash at any point before the rename leaves only the temp file behind,
    which is harmless and overwritten on retry. The temp filename starts
    with ``.`` so it does not collide with the published artifact name.
    """
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        dir=str(target.parent),
        prefix=f".{target.name}.",
        suffix=".tmp",
    )
    try:
        with os.fdopen(fd, "w") as f:
            f.write(content)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_name, target)
    except Exception:
        Path(tmp_name).unlink(missing_ok=True)
        raise


def read_jsonl(path: Path) -> list[dict]:
    """Read a JSONL file into a list of dicts. Returns ``[]`` if missing."""
    if not path.exists():
        return []
    out: list[dict] = []
    with open(path) as f:
        for line in f:
            stripped = line.strip()
            if stripped:
                out.append(json.loads(stripped))
    return out
