"""Schema fingerprint stability and TableSpec basics (spec 2.4)."""

from __future__ import annotations

from interop_sync.tables import CASES, CUSTOMERS, TABLES, Column, TableSpec


def test_customers_fingerprint_is_stable():
    assert CUSTOMERS.fingerprint() == "sha256:6a81ed31b9a32a5f"


def test_cases_fingerprint_is_stable():
    assert CASES.fingerprint() == "sha256:24b29557c4cc3cbf"


def test_fingerprint_changes_when_columns_change():
    extended = TableSpec(
        name="customers",
        pk="customer_id",
        columns=CUSTOMERS.columns + (Column("phone", "TEXT"),),
    )
    assert extended.fingerprint() != CUSTOMERS.fingerprint()


def test_select_list_preserves_column_order():
    assert CUSTOMERS.select_list() == "customer_id, name, email, country, updated_at"


def test_table_registry_order_is_customers_then_cases():
    assert [t.name for t in TABLES] == ["customers", "cases"]
