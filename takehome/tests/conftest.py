"""Shared pytest fixtures.

Tests are deliberately self-contained: no live Postgres is required.
The :class:`FakeDeltaReader` plays the role of the database for
engine-level tests, which lets us exercise every contract in spec
sections 2.1–2.6 with deterministic inputs.
"""

from __future__ import annotations

import io
from pathlib import Path
from typing import Iterable

import pytest

from interop_sync.checkpoint import Checkpoint, CheckpointStore
from interop_sync.engine import IngestionEngine, IngestionPaths
from interop_sync.outputs import EventWriter, LakeWriter, ShareWriter
from interop_sync.tables import CASES, CUSTOMERS, TABLES, TableSpec


CUSTOMER_1 = {
    "customer_id": 1,
    "name": "Customer 1",
    "email": "c1@example.com",
    "country": "US",
    "updated_at": "2026-03-01T00:00:00Z",
}
CUSTOMER_2 = {
    "customer_id": 2,
    "name": "Customer 2",
    "email": "c2@example.com",
    "country": "GB",
    "updated_at": "2026-03-02T00:00:00Z",
}
CASE_1 = {
    "case_id": 1,
    "customer_id": 1,
    "title": "billing case #1",
    "description": "first",
    "status": "open",
    "updated_at": "2026-03-01T01:00:00Z",
}
CASE_2 = {
    "case_id": 2,
    "customer_id": 2,
    "title": "audit case #2",
    "description": "second",
    "status": "open",
    "updated_at": "2026-03-01T01:00:00Z",
}


class FakeDeltaReader:
    """In-memory DeltaReader. Returns whatever you hand it on each call."""

    def __init__(self, scripted: Iterable[dict[str, list[dict]]]) -> None:
        self._scripted = list(scripted)
        self.calls: list[Checkpoint] = []

    def fetch_all(
        self, specs: Iterable[TableSpec], checkpoint: Checkpoint
    ) -> dict[str, list[dict]]:
        self.calls.append(checkpoint)
        if not self._scripted:
            return {spec.name: [] for spec in specs}
        return self._scripted.pop(0)


class FrozenClock:
    """Deterministic clock for engine tests."""

    def __init__(self, ticks: Iterable[str]) -> None:
        self._ticks = list(ticks)

    def __call__(self) -> str:
        if len(self._ticks) == 1:
            return self._ticks[0]
        return self._ticks.pop(0)


@pytest.fixture
def paths(tmp_path: Path) -> IngestionPaths:
    return IngestionPaths.under(tmp_path)


@pytest.fixture
def stdout_buffer() -> io.StringIO:
    return io.StringIO()


@pytest.fixture
def make_engine(paths: IngestionPaths, stdout_buffer: io.StringIO):
    """Factory: build an engine wired to fakes you control per-test."""

    def _build(
        scripted: Iterable[dict[str, list[dict]]] = (),
        tables: tuple[TableSpec, ...] = TABLES,
        clock_ticks: Iterable[str] = ("2026-04-25T00:00:00.000Z",),
    ) -> tuple[IngestionEngine, FakeDeltaReader]:
        reader = FakeDeltaReader(scripted)
        engine = IngestionEngine(
            tables=tables,
            reader=reader,
            checkpoint_store=CheckpointStore(
                paths.checkpoint_file, [t.name for t in tables]
            ),
            lake_writer=LakeWriter(paths.lake),
            share_writer=ShareWriter(paths.share),
            event_writer=EventWriter(paths.events, stdout=stdout_buffer),
            clock=FrozenClock(clock_ticks),
        )
        return engine, reader

    return _build


@pytest.fixture
def sample_customer():
    return dict(CUSTOMER_1)


@pytest.fixture
def sample_case():
    return dict(CASE_1)


@pytest.fixture
def two_customers():
    return [dict(CUSTOMER_1), dict(CUSTOMER_2)]


@pytest.fixture
def two_cases_same_timestamp():
    return [dict(CASE_1), dict(CASE_2)]


@pytest.fixture
def all_specs():
    return (CUSTOMERS, CASES)
