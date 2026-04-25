"""Checkpoint, Watermark, CheckpointStore (spec 2.1)."""

from __future__ import annotations

import json
from pathlib import Path

from interop_sync.checkpoint import EPOCH, Checkpoint, CheckpointStore, Watermark


def test_initial_watermark_uses_epoch():
    w = Watermark.initial()
    assert w.updated_at == EPOCH
    assert w.last_pk == 0


def test_watermark_round_trips_through_dict():
    w = Watermark(updated_at="2026-03-01T00:00:00Z", last_pk=42)
    assert Watermark.from_dict(w.to_dict()) == w


def test_watermark_advanced_to_picks_row_values():
    base = Watermark.initial()
    advanced = base.advanced_to(
        {"customer_id": 5, "updated_at": "2026-03-01T00:00:00Z"},
        pk_field="customer_id",
    )
    assert advanced.updated_at == "2026-03-01T00:00:00Z"
    assert advanced.last_pk == 5


def test_initial_checkpoint_seeds_every_table():
    cp = Checkpoint.initial(["customers", "cases"])
    assert cp.for_table("customers") == Watermark.initial()
    assert cp.for_table("cases") == Watermark.initial()


def test_checkpoint_from_dict_fills_missing_tables_with_initial():
    cp = Checkpoint.from_dict(
        {"customers": {"updated_at": "2026-03-01T00:00:00Z", "last_pk": 7}},
        ["customers", "cases"],
    )
    assert cp.for_table("customers").last_pk == 7
    assert cp.for_table("cases") == Watermark.initial()


def test_with_table_advanced_returns_new_instance_only_touching_one_table():
    cp = Checkpoint.initial(["customers", "cases"])
    advanced = cp.with_table_advanced(
        "customers",
        {"customer_id": 3, "updated_at": "2026-03-01T00:00:00Z"},
        pk_field="customer_id",
    )
    assert advanced.for_table("customers").last_pk == 3
    assert advanced.for_table("cases") == Watermark.initial()
    # Original is untouched.
    assert cp.for_table("customers") == Watermark.initial()


def test_to_json_is_indented_and_sorted_so_diffs_are_clean():
    cp = Checkpoint.initial(["b", "a"])
    payload = cp.to_json()
    parsed = json.loads(payload)
    keys = list(parsed.keys())
    assert keys == sorted(keys)
    assert "\n  " in payload  # indented


def test_checkpoint_store_returns_initial_when_file_missing(tmp_path: Path):
    store = CheckpointStore(tmp_path / "checkpoint.json", ["customers", "cases"])
    assert store.load() == Checkpoint.initial(["customers", "cases"])


def test_checkpoint_store_save_then_load_round_trips(tmp_path: Path):
    store = CheckpointStore(tmp_path / "checkpoint.json", ["customers", "cases"])
    cp = Checkpoint.initial(["customers", "cases"]).with_table_advanced(
        "customers",
        {"customer_id": 30, "updated_at": "2026-03-26T17:00:00Z"},
        pk_field="customer_id",
    )
    store.save(cp)
    assert store.load() == cp


def test_checkpoint_store_save_is_atomic_no_temp_file_left_behind(tmp_path: Path):
    target = tmp_path / "checkpoint.json"
    store = CheckpointStore(target, ["customers", "cases"])
    store.save(Checkpoint.initial(["customers", "cases"]))
    leftovers = [p.name for p in target.parent.iterdir() if p.name != target.name]
    assert leftovers == []
