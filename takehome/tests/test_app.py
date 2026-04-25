"""HTTP surface: ``/health`` and ``/ingest`` (spec 2 endpoint contract)."""

from __future__ import annotations

import io
from pathlib import Path

from fastapi.testclient import TestClient

from interop_sync.app import create_app
from interop_sync.checkpoint import CheckpointStore
from interop_sync.engine import IngestionEngine, IngestionPaths
from interop_sync.outputs import EventWriter, LakeWriter, ShareWriter
from interop_sync.tables import TABLES

from tests.conftest import CUSTOMER_1, FakeDeltaReader, FrozenClock


def _build_engine_factory(tmp_path: Path, deltas):
    paths = IngestionPaths.under(tmp_path)

    def _factory():
        return IngestionEngine(
            tables=TABLES,
            reader=FakeDeltaReader([deltas]),
            checkpoint_store=CheckpointStore(
                paths.checkpoint_file, [t.name for t in TABLES]
            ),
            lake_writer=LakeWriter(paths.lake),
            share_writer=ShareWriter(paths.share),
            event_writer=EventWriter(paths.events, stdout=io.StringIO()),
            clock=FrozenClock(("2026-04-25T00:00:00.000Z",)),
        )

    return _factory, paths


def test_health_endpoint_is_ok():
    client = TestClient(create_app(engine_factory=lambda: None))
    resp = client.get("/health")
    assert resp.status_code == 200
    assert resp.json() == {"ok": True}


def test_ingest_dry_run_returns_manifest_without_side_effects(tmp_path: Path):
    factory, paths = _build_engine_factory(
        tmp_path, {"customers": [CUSTOMER_1], "cases": []}
    )
    client = TestClient(create_app(engine_factory=factory))

    resp = client.post("/ingest?dry_run=true")
    assert resp.status_code == 200
    body = resp.json()
    assert body["dry_run"] is True
    assert body["tables"]["customers"]["delta_row_count"] == 1
    assert not paths.checkpoint_file.exists()


def test_ingest_real_run_persists_outputs(tmp_path: Path):
    factory, paths = _build_engine_factory(
        tmp_path, {"customers": [CUSTOMER_1], "cases": []}
    )
    client = TestClient(create_app(engine_factory=factory))

    resp = client.post("/ingest?dry_run=false")
    assert resp.status_code == 200
    body = resp.json()
    assert body["dry_run"] is False
    assert paths.checkpoint_file.exists()
    assert (paths.events / f"{body['run_id']}.jsonl").exists()
