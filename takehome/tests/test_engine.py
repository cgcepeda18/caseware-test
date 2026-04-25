"""Engine end-to-end (spec 2.1 dry/non-dry, 2.2, 2.4, 2.5, 2.6)."""

from __future__ import annotations

import json
from pathlib import Path

from interop_sync.checkpoint import EPOCH
from interop_sync.io_utils import read_jsonl


# ---- dry run -------------------------------------------------------------


def test_dry_run_does_not_create_any_directories(make_engine, paths, two_customers):
    engine, _ = make_engine(scripted=[{"customers": two_customers, "cases": []}])
    manifest = engine.run(dry_run=True)

    assert manifest["dry_run"] is True
    assert not paths.state.exists()
    assert not paths.lake.exists()
    assert not paths.share.exists()
    assert not paths.events.exists()


def test_dry_run_predicts_checkpoint_after_without_persisting(
    make_engine, paths, two_customers
):
    engine, _ = make_engine(scripted=[{"customers": two_customers, "cases": []}])
    manifest = engine.run(dry_run=True)

    assert manifest["checkpoint_after"]["customers"]["last_pk"] == 2
    assert not paths.checkpoint_file.exists()


def test_dry_run_and_real_run_share_runid(make_engine, two_customers):
    """Same source state + same checkpoint -> same run_id (spec 2.2)."""
    deltas = {"customers": two_customers, "cases": []}

    e1, _ = make_engine(scripted=[deltas])
    e2, _ = make_engine(scripted=[deltas])
    rid_dry = e1.run(dry_run=True)["run_id"]
    rid_real = e2.run(dry_run=False)["run_id"]
    assert rid_dry == rid_real


# ---- real run ------------------------------------------------------------


def test_real_run_writes_lake_share_events_checkpoint(
    make_engine, paths, two_customers
):
    engine, _ = make_engine(scripted=[{"customers": two_customers, "cases": []}])
    manifest = engine.run(dry_run=False)

    # checkpoint advanced and persisted
    assert paths.checkpoint_file.exists()
    persisted = json.loads(paths.checkpoint_file.read_text())
    assert persisted["customers"]["last_pk"] == 2

    # lake partitions exist for each row's date
    assert (paths.lake / "customers" / "date=2026-03-01" / "data.jsonl").exists()
    assert (paths.lake / "customers" / "date=2026-03-02" / "data.jsonl").exists()

    # share file exists for customers, NOT for cases (zero delta)
    assert (paths.share / "customers" / "changes.jsonl").exists()
    assert not (paths.share / "cases" / "changes.jsonl").exists()

    # events file written, two lines (one per table)
    event_file = paths.events / f"{manifest['run_id']}.jsonl"
    assert event_file.exists()
    lines = read_jsonl(event_file)
    assert [e["table"] for e in lines] == ["customers", "cases"]


def test_real_run_manifest_contains_required_fields(make_engine, two_customers):
    engine, _ = make_engine(scripted=[{"customers": two_customers, "cases": []}])
    manifest = engine.run(dry_run=False)

    for key in (
        "run_id",
        "started_at",
        "finished_at",
        "dry_run",
        "checkpoint_before",
        "checkpoint_after",
        "tables",
    ):
        assert key in manifest
    for table in ("customers", "cases"):
        for key in (
            "delta_row_count",
            "lake_paths",
            "share_path",
            "schema_fingerprint",
        ):
            assert key in manifest["tables"][table]


# ---- zero-delta rule (spec 2.6) -----------------------------------------


def test_zero_delta_table_reports_null_share_and_empty_lake_paths(make_engine):
    engine, _ = make_engine(scripted=[{"customers": [], "cases": []}])
    manifest = engine.run(dry_run=False)

    assert manifest["tables"]["customers"]["share_path"] is None
    assert manifest["tables"]["cases"]["share_path"] is None
    assert manifest["tables"]["customers"]["lake_paths"] == []
    assert manifest["tables"]["cases"]["lake_paths"] == []


def test_zero_delta_run_still_writes_event_file_with_zero_counts(make_engine, paths):
    engine, _ = make_engine(scripted=[{"customers": [], "cases": []}])
    manifest = engine.run(dry_run=False)

    event_file = paths.events / f"{manifest['run_id']}.jsonl"
    assert event_file.exists()
    events = read_jsonl(event_file)
    assert all(e["delta_row_count"] == 0 for e in events)
    assert all(e["share_path"] is None for e in events)


def test_zero_delta_run_does_not_modify_existing_share_artifact(
    make_engine, paths, two_customers
):
    engine_a, _ = make_engine(scripted=[{"customers": two_customers, "cases": []}])
    engine_a.run(dry_run=False)
    share_bytes_before = (paths.share / "customers" / "changes.jsonl").read_bytes()

    # Second run, no source changes -> zero delta -> share file untouched.
    engine_b, _ = make_engine(scripted=[{"customers": [], "cases": []}])
    engine_b.run(dry_run=False)
    share_bytes_after = (paths.share / "customers" / "changes.jsonl").read_bytes()

    assert share_bytes_before == share_bytes_after


# ---- checkpoint semantics ------------------------------------------------


def test_checkpoint_before_is_initial_when_no_state(make_engine, two_customers):
    engine, _ = make_engine(scripted=[{"customers": two_customers, "cases": []}])
    manifest = engine.run(dry_run=True)
    assert manifest["checkpoint_before"]["customers"]["updated_at"] == EPOCH
    assert manifest["checkpoint_before"]["customers"]["last_pk"] == 0


def test_checkpoint_after_holds_unchanged_for_zero_delta_table(
    make_engine, two_customers
):
    engine, _ = make_engine(scripted=[{"customers": two_customers, "cases": []}])
    manifest = engine.run(dry_run=False)
    # cases had zero delta so its watermark stayed at the initial epoch.
    assert manifest["checkpoint_after"]["cases"]["updated_at"] == EPOCH
    assert manifest["checkpoint_after"]["cases"]["last_pk"] == 0


# ---- determinism + retry idempotency ------------------------------------


def test_lake_bytes_byte_identical_across_retries_with_same_checkpoint(
    paths, make_engine, two_customers
):
    """Roll the checkpoint back, re-run -> lake bytes unchanged (dedup)."""
    deltas = {"customers": two_customers, "cases": []}

    engine_a, _ = make_engine(scripted=[deltas])
    engine_a.run(dry_run=False)
    snapshot = {p: p.read_bytes() for p in (paths.lake / "customers").rglob("*.jsonl")}

    # Manually roll the checkpoint back to "before" by deleting the file.
    paths.checkpoint_file.unlink()

    engine_b, _ = make_engine(scripted=[deltas])
    engine_b.run(dry_run=False)
    after = {p: p.read_bytes() for p in (paths.lake / "customers").rglob("*.jsonl")}
    assert snapshot == after


def test_share_bytes_byte_identical_across_retries(paths, make_engine, two_customers):
    deltas = {"customers": two_customers, "cases": []}
    engine_a, _ = make_engine(scripted=[deltas])
    engine_a.run(dry_run=False)
    before = (paths.share / "customers" / "changes.jsonl").read_bytes()

    paths.checkpoint_file.unlink()

    engine_b, _ = make_engine(scripted=[deltas])
    engine_b.run(dry_run=False)
    after = (paths.share / "customers" / "changes.jsonl").read_bytes()
    assert before == after


# ---- composite watermark advancement (spec 2.1) -------------------------


def test_watermark_advances_to_last_row_in_sort_order(make_engine):
    """Two rows tied on updated_at -> watermark goes to the higher pk."""
    deltas = {
        "customers": [],
        "cases": [
            {
                "case_id": 1,
                "customer_id": 1,
                "title": "t",
                "description": "d",
                "status": "open",
                "updated_at": "2026-03-01T01:00:00Z",
            },
            {
                "case_id": 2,
                "customer_id": 1,
                "title": "t",
                "description": "d",
                "status": "open",
                "updated_at": "2026-03-01T01:00:00Z",
            },
        ],
    }
    engine, _ = make_engine(scripted=[deltas])
    manifest = engine.run(dry_run=False)
    assert manifest["checkpoint_after"]["cases"] == {
        "updated_at": "2026-03-01T01:00:00Z",
        "last_pk": 2,
    }


# ---- stdout mirror (spec 2.5) -------------------------------------------


def test_stdout_mirror_emits_one_line_per_table(
    make_engine, stdout_buffer, two_customers
):
    engine, _ = make_engine(scripted=[{"customers": two_customers, "cases": []}])
    engine.run(dry_run=False)
    lines = [line for line in stdout_buffer.getvalue().splitlines() if line]
    assert len(lines) == 2
    parsed = [json.loads(l) for l in lines]
    assert {p["table"] for p in parsed} == {"customers", "cases"}


def test_stdout_mirror_silent_on_dry_run(make_engine, stdout_buffer, two_customers):
    engine, _ = make_engine(scripted=[{"customers": two_customers, "cases": []}])
    engine.run(dry_run=True)
    assert stdout_buffer.getvalue() == ""
