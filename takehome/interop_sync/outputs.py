"""Filesystem writers for lake, share, and event artifacts.

Each writer is a small class with a clear single responsibility:

- :class:`LakeWriter` — append-only CDC log, partitioned by UTC date of
  ``updated_at`` (spec section 2.3). Performs (pk, updated_at) dedup on
  write to make retries idempotent without breaking the append-only
  contract.
- :class:`ShareWriter` — consumer-facing latest-batch artifact per table
  (spec section 2.6). Atomic full-replace; skipped for zero-delta tables.
- :class:`EventWriter` — per-run durable event file (spec section 2.5).
  Always one line per table, including zero-delta tables.

All three use :func:`atomic_write_text` so a crash mid-write cannot leave
a half-written published artifact behind.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Iterable

from interop_sync.checkpoint import Checkpoint
from interop_sync.io_utils import atomic_write_text, read_jsonl
from interop_sync.tables import TableSpec


def _utc_date(iso_ts: str) -> str:
    """``YYYY-MM-DDTHH:MM:SSZ`` -> ``YYYY-MM-DD``. Inputs are already UTC."""
    return iso_ts[:10]


def _dump_jsonl(records: Iterable[dict]) -> str:
    """Serialise an iterable of dicts as JSONL with sorted keys."""
    parts = [
        json.dumps(rec, separators=(",", ":"), sort_keys=True) + "\n" for rec in records
    ]
    return "".join(parts)


class LakeWriter:
    """Writes the partitioned, append-only CDC log."""

    def __init__(self, root: Path) -> None:
        self.root = Path(root)

    def partition_path(self, table: str, date: str) -> Path:
        return self.root / table / f"date={date}" / "data.jsonl"

    def partition_paths_for(self, spec: TableSpec, rows: list[dict]) -> list[str]:
        """Final target paths for the partitions touched by ``rows``.

        Used both at write time and at manifest-build time (including
        dry-run). Returns absolute path strings, sorted for stability.
        """
        if not rows:
            return []
        dates = {_utc_date(r["updated_at"]) for r in rows}
        return sorted(str(self.partition_path(spec.name, d).resolve()) for d in dates)

    def write(self, spec: TableSpec, rows: list[dict]) -> None:
        """Write the delta into its partitions, retry-safe.

        For each touched partition: read existing rows, dedup new rows on
        ``(pk, updated_at)``, sort the merged set, atomically replace the
        partition file. The rewrite-merge-replace pattern keeps the lake
        idempotent under partial-commit retries.
        """
        if not rows:
            return
        by_date: dict[str, list[dict]] = {}
        for row in rows:
            by_date.setdefault(_utc_date(row["updated_at"]), []).append(row)

        for date, new_rows in by_date.items():
            target = self.partition_path(spec.name, date)
            existing = read_jsonl(target)
            seen = {(r[spec.pk], r["updated_at"]) for r in existing}
            additions = [
                r for r in new_rows if (r[spec.pk], r["updated_at"]) not in seen
            ]
            merged = existing + additions
            merged.sort(key=lambda r: (r["updated_at"], r[spec.pk]))
            atomic_write_text(target, _dump_jsonl(merged))


class ShareWriter:
    """Writes the per-table consumer-facing change feed (spec 2.6)."""

    def __init__(self, root: Path) -> None:
        self.root = Path(root)

    def path_for(self, spec: TableSpec) -> Path:
        return self.root / spec.name / "changes.jsonl"

    def manifest_path_for(self, spec: TableSpec, rows: list[dict]) -> str | None:
        """Path that should appear in the manifest. ``None`` for zero delta."""
        if not rows:
            return None
        return str(self.path_for(spec).resolve())

    def write(
        self,
        spec: TableSpec,
        rows: list[dict],
        run_id: str,
        checkpoint_after: Checkpoint,
    ) -> Path | None:
        """Replace the share artifact for this table.

        Skipped (no file written, no file modified) when ``rows`` is empty,
        matching the zero-delta rule in spec 2.6.
        """
        if not rows:
            return None
        target = self.path_for(spec)
        body = _dump_jsonl(
            self._make_record(spec, row, run_id, checkpoint_after) for row in rows
        )
        atomic_write_text(target, body)
        return target

    @staticmethod
    def _make_record(
        spec: TableSpec,
        row: dict,
        run_id: str,
        checkpoint_after: Checkpoint,
    ) -> dict:
        return {
            "table": spec.name,
            "op": "upsert",
            spec.pk: row[spec.pk],
            "updated_at": row["updated_at"],
            "run_id": run_id,
            "schema_fingerprint": spec.fingerprint(),
            "checkpoint_after": checkpoint_after.to_dict(),
            "record": row,
        }


class EventWriter:
    """Writes the per-run durable event file at events/<run_id>.jsonl."""

    def __init__(self, root: Path, stdout=sys.stdout) -> None:
        self.root = Path(root)
        self._stdout = stdout

    def path_for(self, run_id: str) -> Path:
        return self.root / f"{run_id}.jsonl"

    def write(self, run_id: str, events: list[dict]) -> Path:
        target = self.path_for(run_id)
        atomic_write_text(target, _dump_jsonl(events))
        return target

    def mirror_to_stdout(self, events: list[dict]) -> None:
        """Best-effort mirror; not part of the crash-consistency boundary."""
        for event in events:
            try:
                self._stdout.write(
                    json.dumps(event, separators=(",", ":"), sort_keys=True) + "\n"
                )
                self._stdout.flush()
            except Exception:
                # Spec 2.5: stdout failure must not fail the run.
                pass
