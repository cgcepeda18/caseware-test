"""Schema contract objects (spec section 1).

A :class:`TableSpec` is the single source of truth for a table's column
ordering, primary-key field, and schema fingerprint. Every other module
takes a :class:`TableSpec` rather than hard-coding column lists.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass


@dataclass(frozen=True)
class Column:
    """A single column declaration: name and SQL type."""

    name: str
    sql_type: str


@dataclass(frozen=True)
class TableSpec:
    """Immutable description of a source table.

    The ``columns`` tuple is order-significant: it defines both the SELECT
    column list and the layout used by :meth:`fingerprint`. Two specs that
    differ only in column order will produce different fingerprints.
    """

    name: str
    pk: str
    columns: tuple[Column, ...]

    def column_names(self) -> list[str]:
        return [c.name for c in self.columns]

    def select_list(self) -> str:
        return ", ".join(c.name for c in self.columns)

    def fingerprint(self) -> str:
        """Stable hash of (name, type) pairs (spec section 2.4).

        Returned as ``sha256:<16 hex chars>`` so it is human-readable and
        easy to grep for in logs.
        """
        canonical = json.dumps(
            [[c.name, c.sql_type] for c in self.columns],
            separators=(",", ":"),
        )
        digest = hashlib.sha256(canonical.encode()).hexdigest()
        return f"sha256:{digest[:16]}"


CUSTOMERS = TableSpec(
    name="customers",
    pk="customer_id",
    columns=(
        Column("customer_id", "BIGINT"),
        Column("name", "TEXT"),
        Column("email", "TEXT"),
        Column("country", "TEXT"),
        Column("updated_at", "TIMESTAMPTZ"),
    ),
)

CASES = TableSpec(
    name="cases",
    pk="case_id",
    columns=(
        Column("case_id", "BIGINT"),
        Column("customer_id", "BIGINT"),
        Column("title", "TEXT"),
        Column("description", "TEXT"),
        Column("status", "TEXT"),
        Column("updated_at", "TIMESTAMPTZ"),
    ),
)

# The deterministic ingest order. Must match the order used by the engine
# when building manifests, run_id payloads, and durable events.
TABLES: tuple[TableSpec, ...] = (CUSTOMERS, CASES)
