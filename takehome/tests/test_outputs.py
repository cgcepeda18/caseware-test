"""LakeWriter / ShareWriter / EventWriter (spec 2.3, 2.5, 2.6)."""

from __future__ import annotations

import io
import json
from pathlib import Path

from interop_sync.checkpoint import Checkpoint
from interop_sync.io_utils import read_jsonl
from interop_sync.outputs import EventWriter, LakeWriter, ShareWriter
from interop_sync.tables import CASES, CUSTOMERS


# ---- LakeWriter ----------------------------------------------------------


def test_lake_writer_partitions_by_utc_date(tmp_path: Path, two_customers):
    writer = LakeWriter(tmp_path)
    paths = writer.partition_paths_for(CUSTOMERS, two_customers)
    assert len(paths) == 2
    assert any("date=2026-03-01" in p for p in paths)
    assert any("date=2026-03-02" in p for p in paths)


def test_lake_writer_no_paths_for_empty_delta(tmp_path: Path):
    writer = LakeWriter(tmp_path)
    assert writer.partition_paths_for(CUSTOMERS, []) == []


def test_lake_writer_writes_jsonl_sorted_by_updated_at_then_pk(
    tmp_path: Path, two_cases_same_timestamp
):
    writer = LakeWriter(tmp_path)
    # Reverse the input order; the writer must still emit (updated_at, pk) ASC.
    writer.write(CASES, list(reversed(two_cases_same_timestamp)))
    partition = tmp_path / "cases" / "date=2026-03-01" / "data.jsonl"
    rows = read_jsonl(partition)
    assert [r["case_id"] for r in rows] == [1, 2]


def test_lake_writer_dedupes_on_pk_and_updated_at(tmp_path: Path, sample_case):
    writer = LakeWriter(tmp_path)
    # First write, then a retry of the same row -> still 1 row.
    writer.write(CASES, [sample_case])
    writer.write(CASES, [sample_case])
    partition = tmp_path / "cases" / "date=2026-03-01" / "data.jsonl"
    rows = read_jsonl(partition)
    assert len(rows) == 1
    assert rows[0]["case_id"] == sample_case["case_id"]


def test_lake_writer_appends_new_rows_alongside_existing(tmp_path: Path):
    writer = LakeWriter(tmp_path)
    first = {
        "case_id": 1,
        "customer_id": 1,
        "title": "t",
        "description": "d",
        "status": "open",
        "updated_at": "2026-03-01T00:00:00Z",
    }
    second = {
        "case_id": 2,
        "customer_id": 1,
        "title": "t2",
        "description": "d2",
        "status": "open",
        "updated_at": "2026-03-01T01:00:00Z",
    }
    writer.write(CASES, [first])
    writer.write(CASES, [second])
    partition = tmp_path / "cases" / "date=2026-03-01" / "data.jsonl"
    rows = read_jsonl(partition)
    assert [r["case_id"] for r in rows] == [1, 2]


def test_lake_writer_groups_rows_into_their_own_date_partitions(
    tmp_path: Path, two_customers
):
    writer = LakeWriter(tmp_path)
    writer.write(CUSTOMERS, two_customers)
    p1 = tmp_path / "customers" / "date=2026-03-01" / "data.jsonl"
    p2 = tmp_path / "customers" / "date=2026-03-02" / "data.jsonl"
    assert read_jsonl(p1) == [two_customers[0]]
    assert read_jsonl(p2) == [two_customers[1]]


def test_lake_writer_no_op_for_empty_delta(tmp_path: Path):
    writer = LakeWriter(tmp_path)
    writer.write(CUSTOMERS, [])
    assert list(tmp_path.iterdir()) == []


# ---- ShareWriter ---------------------------------------------------------


def test_share_writer_skips_zero_delta(tmp_path: Path):
    writer = ShareWriter(tmp_path)
    cp = Checkpoint.initial(["customers", "cases"])
    assert writer.write(CUSTOMERS, [], "rid", cp) is None
    assert writer.manifest_path_for(CUSTOMERS, []) is None
    assert list(tmp_path.iterdir()) == []


def test_share_writer_emits_required_record_fields(tmp_path: Path, sample_case):
    writer = ShareWriter(tmp_path)
    cp = Checkpoint.initial(["customers", "cases"])
    writer.write(CASES, [sample_case], "rid-1", cp)
    rows = read_jsonl(tmp_path / "cases" / "changes.jsonl")
    assert len(rows) == 1
    rec = rows[0]
    # Spec 2.6 required fields.
    for key in (
        "table",
        "op",
        "case_id",
        "updated_at",
        "run_id",
        "schema_fingerprint",
        "checkpoint_after",
        "record",
    ):
        assert key in rec
    assert rec["op"] == "upsert"
    assert rec["run_id"] == "rid-1"
    assert rec["table"] == "cases"


def test_share_writer_replaces_atomically_no_temp_left(tmp_path: Path, sample_case):
    writer = ShareWriter(tmp_path)
    cp = Checkpoint.initial(["customers", "cases"])
    writer.write(CASES, [sample_case], "rid-1", cp)
    folder = tmp_path / "cases"
    assert {p.name for p in folder.iterdir()} == {"changes.jsonl"}


def test_share_writer_byte_identical_for_same_inputs(tmp_path: Path, sample_case):
    """Spec 2.6 determinism: same inputs -> byte-identical artifact."""
    cp = Checkpoint.initial(["customers", "cases"])

    a_root = tmp_path / "a"
    b_root = tmp_path / "b"
    ShareWriter(a_root).write(CASES, [sample_case], "rid-1", cp)
    ShareWriter(b_root).write(CASES, [sample_case], "rid-1", cp)

    assert (a_root / "cases" / "changes.jsonl").read_bytes() == (
        b_root / "cases" / "changes.jsonl"
    ).read_bytes()


# ---- EventWriter ---------------------------------------------------------


def test_event_writer_writes_one_line_per_event(tmp_path: Path):
    writer = EventWriter(tmp_path, stdout=io.StringIO())
    events = [
        {"table": "customers", "delta_row_count": 0},
        {"table": "cases", "delta_row_count": 5},
    ]
    target = writer.write("rid-x", events)
    assert target.name == "rid-x.jsonl"
    rows = read_jsonl(target)
    assert rows == [
        {"table": "customers", "delta_row_count": 0},
        {"table": "cases", "delta_row_count": 5},
    ]


def test_event_writer_stdout_mirror_is_one_json_per_line(tmp_path: Path):
    buf = io.StringIO()
    writer = EventWriter(tmp_path, stdout=buf)
    writer.mirror_to_stdout([{"table": "customers"}, {"table": "cases"}])
    lines = [json.loads(line) for line in buf.getvalue().splitlines() if line]
    assert lines == [{"table": "customers"}, {"table": "cases"}]


def test_event_writer_stdout_mirror_swallows_exceptions(tmp_path: Path):
    """Spec 2.5: stdout failure must not propagate."""

    class BrokenStream:
        def write(self, _):
            raise RuntimeError("printer on fire")

        def flush(self):
            pass

    writer = EventWriter(tmp_path, stdout=BrokenStream())
    writer.mirror_to_stdout([{"table": "customers"}])  # must not raise
