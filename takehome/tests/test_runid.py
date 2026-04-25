"""Deterministic run_id (spec 2.2)."""

from __future__ import annotations

from interop_sync.checkpoint import Checkpoint
from interop_sync.runid import RunIdComputer
from interop_sync.tables import CASES, CUSTOMERS


def _initial_cp():
    return Checkpoint.initial(["customers", "cases"])


def test_runid_is_64_hex_chars():
    rid = RunIdComputer.compute(
        _initial_cp(),
        {"customers": [], "cases": []},
        [CUSTOMERS, CASES],
    )
    assert len(rid) == 64
    assert set(rid) <= set("0123456789abcdef")


def test_same_inputs_yield_same_runid(sample_customer):
    deltas = {"customers": [sample_customer], "cases": []}
    a = RunIdComputer.compute(_initial_cp(), deltas, [CUSTOMERS, CASES])
    b = RunIdComputer.compute(_initial_cp(), deltas, [CUSTOMERS, CASES])
    assert a == b


def test_runid_changes_when_checkpoint_changes(sample_customer):
    deltas = {"customers": [sample_customer], "cases": []}
    initial = RunIdComputer.compute(_initial_cp(), deltas, [CUSTOMERS, CASES])
    advanced = RunIdComputer.compute(
        _initial_cp().with_table_advanced(
            "customers", sample_customer, pk_field="customer_id"
        ),
        deltas,
        [CUSTOMERS, CASES],
    )
    assert initial != advanced


def test_runid_changes_when_delta_changes(sample_customer, sample_case):
    a = RunIdComputer.compute(
        _initial_cp(),
        {"customers": [sample_customer], "cases": []},
        [CUSTOMERS, CASES],
    )
    b = RunIdComputer.compute(
        _initial_cp(),
        {"customers": [sample_customer], "cases": [sample_case]},
        [CUSTOMERS, CASES],
    )
    assert a != b


def test_runid_uses_only_pk_and_updated_at_from_each_row(sample_customer):
    """run_id is built from row identities, not full payloads.

    Mutating any non-key field must NOT change the run_id, because the
    incremental query already selected exactly that row.
    """
    enriched = dict(sample_customer)
    enriched["name"] = "Some Other Name"
    enriched["country"] = "ZZ"

    a = RunIdComputer.compute(
        _initial_cp(),
        {"customers": [sample_customer], "cases": []},
        [CUSTOMERS, CASES],
    )
    b = RunIdComputer.compute(
        _initial_cp(),
        {"customers": [enriched], "cases": []},
        [CUSTOMERS, CASES],
    )
    assert a == b
