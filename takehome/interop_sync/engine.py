"""Ingestion engine — orchestrates a single ``/ingest`` run.

This is the only module that knows about the *commit order* of side
effects (spec section 2.1 "Failure safety rule"):

    lake -> share -> events -> stdout mirror -> checkpoint (last)

Each individual write is atomic. The checkpoint is the single commit
point: a crash before it leaves the system at the previous logical
version, and the next run re-derives the same delta and run_id.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Iterable

from interop_sync.checkpoint import Checkpoint, CheckpointStore
from interop_sync.db import DeltaReader, PostgresDeltaReader
from interop_sync.outputs import EventWriter, LakeWriter, ShareWriter
from interop_sync.runid import RunIdComputer
from interop_sync.tables import TABLES, TableSpec


def now_iso() -> str:
    """Wall-clock UTC, millisecond precision, trailing Z."""
    dt = datetime.now(timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


@dataclass(frozen=True)
class IngestionPaths:
    """All filesystem roots for the engine. One object => easy to swap."""

    state: Path
    lake: Path
    events: Path
    share: Path

    @classmethod
    def under(cls, root: Path) -> "IngestionPaths":
        root = Path(root)
        return cls(
            state=root / "state",
            lake=root / "lake",
            events=root / "events",
            share=root / "share",
        )

    @property
    def checkpoint_file(self) -> Path:
        return self.state / "checkpoint.json"


@dataclass
class IngestionEngine:
    """Single-run ingestion orchestrator.

    The engine is constructed with all of its collaborators (reader,
    writers, store, clock). Tests substitute fakes for any of them; the
    FastAPI app uses :meth:`from_paths` to wire up the production
    Postgres-backed configuration.
    """

    tables: tuple[TableSpec, ...]
    reader: DeltaReader
    checkpoint_store: CheckpointStore
    lake_writer: LakeWriter
    share_writer: ShareWriter
    event_writer: EventWriter
    clock: Callable[[], str] = field(default=now_iso)

    @classmethod
    def from_paths(
        cls,
        dsn: str,
        paths: IngestionPaths,
        tables: Iterable[TableSpec] = TABLES,
    ) -> "IngestionEngine":
        tables_tuple = tuple(tables)
        return cls(
            tables=tables_tuple,
            reader=PostgresDeltaReader(dsn),
            checkpoint_store=CheckpointStore(
                paths.checkpoint_file,
                [t.name for t in tables_tuple],
            ),
            lake_writer=LakeWriter(paths.lake),
            share_writer=ShareWriter(paths.share),
            event_writer=EventWriter(paths.events),
        )

    # ---- public API -------------------------------------------------------

    def run(self, dry_run: bool) -> dict:
        started_at = self.clock()
        cp_before = self.checkpoint_store.load()
        deltas = self.reader.fetch_all(self.tables, cp_before)

        run_id = RunIdComputer.compute(cp_before, deltas, self.tables)
        cp_after = self._predict_checkpoint_after(cp_before, deltas)

        manifest = self._build_manifest(
            run_id=run_id,
            started_at=started_at,
            dry_run=dry_run,
            cp_before=cp_before,
            cp_after=cp_after,
            deltas=deltas,
        )

        if not dry_run:
            self._commit(run_id, deltas, cp_after, manifest)

        manifest["finished_at"] = self.clock()
        return manifest

    # ---- internal commit pipeline ----------------------------------------

    def _commit(
        self,
        run_id: str,
        deltas: dict[str, list[dict]],
        cp_after: Checkpoint,
        manifest: dict,
    ) -> None:
        # 1. Lake partitions (per spec 2.3, retry-safe via dedup).
        for spec in self.tables:
            self.lake_writer.write(spec, deltas[spec.name])

        # 2. Share artifacts (spec 2.6; skipped for zero-delta tables).
        for spec in self.tables:
            self.share_writer.write(spec, deltas[spec.name], run_id, cp_after)

        # 3. Durable events (spec 2.5; one line per table, even zero-delta).
        events = self._build_events(run_id, deltas, cp_after, manifest)
        self.event_writer.write(run_id, events)

        # 4. Stdout mirror (best-effort; spec 2.5).
        self.event_writer.mirror_to_stdout(events)

        # 5. Final commit point.
        self.checkpoint_store.save(cp_after)

    # ---- pure helpers ----------------------------------------------------

    def _predict_checkpoint_after(
        self,
        cp_before: Checkpoint,
        deltas: dict[str, list[dict]],
    ) -> Checkpoint:
        """Compute what the checkpoint *would* be after a successful run."""
        cp_after = cp_before
        for spec in self.tables:
            rows = deltas[spec.name]
            if rows:
                cp_after = cp_after.with_table_advanced(spec.name, rows[-1], spec.pk)
        return cp_after

    def _build_manifest(
        self,
        run_id: str,
        started_at: str,
        dry_run: bool,
        cp_before: Checkpoint,
        cp_after: Checkpoint,
        deltas: dict[str, list[dict]],
    ) -> dict:
        return {
            "run_id": run_id,
            "started_at": started_at,
            "finished_at": started_at,  # overwritten right before return
            "dry_run": dry_run,
            "checkpoint_before": cp_before.to_dict(),
            "checkpoint_after": cp_after.to_dict(),
            "tables": {
                spec.name: self._table_manifest(spec, deltas[spec.name])
                for spec in self.tables
            },
        }

    def _table_manifest(self, spec: TableSpec, rows: list[dict]) -> dict:
        return {
            "delta_row_count": len(rows),
            "lake_paths": self.lake_writer.partition_paths_for(spec, rows),
            "share_path": self.share_writer.manifest_path_for(spec, rows),
            "schema_fingerprint": spec.fingerprint(),
        }

    def _build_events(
        self,
        run_id: str,
        deltas: dict[str, list[dict]],
        cp_after: Checkpoint,
        manifest: dict,
    ) -> list[dict]:
        return [
            {
                "table": spec.name,
                "run_id": run_id,
                "schema_fingerprint": spec.fingerprint(),
                "delta_row_count": len(deltas[spec.name]),
                "lake_paths": manifest["tables"][spec.name]["lake_paths"],
                "share_path": manifest["tables"][spec.name]["share_path"],
                "checkpoint_after": cp_after.to_dict(),
            }
            for spec in self.tables
        ]
