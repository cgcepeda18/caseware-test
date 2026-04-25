"""Checkpoint domain: composite watermark per table (spec section 2.1).

A :class:`Watermark` is the per-table position; a :class:`Checkpoint`
groups them; a :class:`CheckpointStore` is the durable persistence layer.

Splitting the value object (Checkpoint) from the persistence (CheckpointStore)
makes the engine trivial to unit-test against an in-memory store.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Iterable

from interop_sync.io_utils import atomic_write_text


EPOCH = "1970-01-01T00:00:00Z"


@dataclass(frozen=True)
class Watermark:
    """Composite (updated_at, last_pk) watermark for one table."""

    updated_at: str = EPOCH
    last_pk: int = 0

    @classmethod
    def initial(cls) -> "Watermark":
        return cls()

    @classmethod
    def from_dict(cls, data: dict) -> "Watermark":
        return cls(
            updated_at=str(data.get("updated_at", EPOCH)),
            last_pk=int(data.get("last_pk", 0)),
        )

    def to_dict(self) -> dict:
        return {"updated_at": self.updated_at, "last_pk": self.last_pk}

    def advanced_to(self, row: dict, pk_field: str) -> "Watermark":
        """Return the watermark advanced to a specific row.

        ``row`` is the *last* delta row in (updated_at, pk) ASC order.
        """
        return replace(
            self,
            updated_at=row["updated_at"],
            last_pk=int(row[pk_field]),
        )


@dataclass(frozen=True)
class Checkpoint:
    """Per-table watermark bundle. Frozen value object."""

    watermarks: dict[str, Watermark] = field(default_factory=dict)

    @classmethod
    def initial(cls, table_names: Iterable[str]) -> "Checkpoint":
        return cls({name: Watermark.initial() for name in table_names})

    @classmethod
    def from_dict(cls, data: dict, table_names: Iterable[str]) -> "Checkpoint":
        """Build from a (possibly partial) on-disk dict.

        Missing tables are filled with the initial watermark; this keeps
        the engine robust against older or partial checkpoint files.
        """
        return cls(
            {name: Watermark.from_dict(data.get(name, {})) for name in table_names}
        )

    def for_table(self, name: str) -> Watermark:
        return self.watermarks[name]

    def to_dict(self) -> dict:
        return {name: w.to_dict() for name, w in self.watermarks.items()}

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), indent=2, sort_keys=True)

    def with_table_advanced(
        self, table: str, last_row: dict, pk_field: str
    ) -> "Checkpoint":
        new_watermarks = dict(self.watermarks)
        new_watermarks[table] = self.watermarks[table].advanced_to(last_row, pk_field)
        return Checkpoint(new_watermarks)


class CheckpointStore:
    """Durable, atomically-replaced checkpoint file.

    The store is the *single commit point* for an ingest run. The engine
    writes everything else (lake, share, events) before calling
    :meth:`save`, so a crash before save leaves the system at the previous
    logical version.
    """

    def __init__(self, path: Path, tables: Iterable[str]) -> None:
        self.path = Path(path)
        self.tables = tuple(tables)

    def load(self) -> Checkpoint:
        if not self.path.exists():
            return Checkpoint.initial(self.tables)
        with open(self.path) as f:
            return Checkpoint.from_dict(json.load(f), self.tables)

    def save(self, checkpoint: Checkpoint) -> None:
        atomic_write_text(self.path, checkpoint.to_json())
