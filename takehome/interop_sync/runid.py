"""Deterministic run_id (spec section 2.2).

The hash inputs are exactly:
    - the checkpoint we read (``checkpoint_before``)
    - the ordered list of (table, pk, updated_at) row identities for each
      table's delta, in incremental-query order

Same source state + same checkpoint => same run_id, byte-for-byte.
"""

from __future__ import annotations

import hashlib
import json
from typing import Iterable

from interop_sync.checkpoint import Checkpoint
from interop_sync.tables import TableSpec


class RunIdComputer:
    """Pure function packaged as a class for cohesion with the spec.

    Kept as a class (not a free function) because callers occasionally
    swap implementations in tests; it's easier to reason about an
    interface than a global function.
    """

    @staticmethod
    def compute(
        checkpoint_before: Checkpoint,
        deltas: dict[str, list[dict]],
        tables: Iterable[TableSpec],
    ) -> str:
        payload = {
            "checkpoint_before": checkpoint_before.to_dict(),
            "tables": {
                spec.name: [
                    {
                        "table": spec.name,
                        "pk": row[spec.pk],
                        "updated_at": row["updated_at"],
                    }
                    for row in deltas.get(spec.name, [])
                ]
                for spec in tables
            },
        }
        canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(canonical.encode()).hexdigest()
