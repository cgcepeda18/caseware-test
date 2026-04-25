"""Database access layer (spec section 2.1 incremental query semantics).

The :class:`DeltaReader` Protocol is what the engine depends on. The
production implementation is :class:`PostgresDeltaReader`; tests inject
an in-memory fake.

The single ``fetch_all`` entry point opens one connection for the whole
run, reading every table inside it. That gives us a stable read view per
run, which is sufficient under the "no concurrent source mutation"
assumption in spec 2.1.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Iterable, Protocol

import psycopg

from interop_sync.checkpoint import Checkpoint, Watermark
from interop_sync.tables import TableSpec


def _serialize_value(value):
    """Make a DB value JSON-safe.

    Datetimes -> ISO-8601 UTC with trailing ``Z``. Everything else passes
    through; Postgres types we use (BIGINT, TEXT) round-trip cleanly.
    """
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return value


def serialize_row(spec: TableSpec, row: dict) -> dict:
    """Project a DB row dict onto the spec's column list (in order)."""
    return {col.name: _serialize_value(row[col.name]) for col in spec.columns}


class DeltaReader(Protocol):
    """Anything the engine needs from the source DB."""

    def fetch_all(
        self,
        specs: Iterable[TableSpec],
        checkpoint: Checkpoint,
    ) -> dict[str, list[dict]]: ...


class PostgresDeltaReader:
    """Production reader. Opens one connection per ``fetch_all`` call."""

    INCREMENTAL_QUERY = """
        SELECT {cols}
        FROM {table}
        WHERE updated_at >  %(ts)s::timestamptz
           OR (updated_at = %(ts)s::timestamptz AND {pk} > %(pk)s)
        ORDER BY updated_at ASC, {pk} ASC
    """

    def __init__(self, dsn: str) -> None:
        self.dsn = dsn

    def fetch_all(
        self,
        specs: Iterable[TableSpec],
        checkpoint: Checkpoint,
    ) -> dict[str, list[dict]]:
        deltas: dict[str, list[dict]] = {}
        with psycopg.connect(self.dsn) as conn:
            for spec in specs:
                deltas[spec.name] = self._fetch_one(
                    conn, spec, checkpoint.for_table(spec.name)
                )
        return deltas

    def _fetch_one(
        self,
        conn: psycopg.Connection,
        spec: TableSpec,
        watermark: Watermark,
    ) -> list[dict]:
        sql = self.INCREMENTAL_QUERY.format(
            cols=spec.select_list(),
            table=spec.name,
            pk=spec.pk,
        )
        with conn.cursor() as cur:
            cur.execute(
                sql,
                {"ts": watermark.updated_at, "pk": watermark.last_pk},
            )
            col_names = [d.name for d in cur.description]
            return [
                serialize_row(spec, dict(zip(col_names, row))) for row in cur.fetchall()
            ]
