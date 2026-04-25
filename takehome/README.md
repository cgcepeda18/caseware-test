# Mini Incremental Sync + Data Sharing — Solution

> Solution to the Senior Software Developer / Data Engineer take-home test in
> `Senior Data Developer Take-Home Mini Incremental Sync + Data Sharing.pdf`.

This document is the entry point. It maps each piece of the implementation
back to the section of the spec it satisfies, lists every command you need
to run it locally (with Poetry), and shows real example outputs.

---

## 1. Repo layout (covers spec section 0 "Deliverables")

```
takehome/
├── docker-compose.yml          # Postgres 16, port 5432, env per spec §1
├── pyproject.toml              # Poetry config, black + pytest config
├── poetry.lock
├── db/
│   ├── init.sql                # Schema, indexes, deterministic seed (§1)
│   └── changes.sql             # 5 case updates + 2 customers + 10 cases (§1)
├── interop_sync/               # Service package (§2)
│   ├── __init__.py
│   ├── app.py                  #   FastAPI surface (factory + run())
│   ├── engine.py               #   IngestionEngine — orchestration + commit order
│   ├── tables.py               #   TableSpec, Column, schema registry (§2.4)
│   ├── checkpoint.py           #   Watermark, Checkpoint, CheckpointStore (§2.1)
│   ├── runid.py                #   RunIdComputer (§2.2)
│   ├── outputs.py              #   LakeWriter, ShareWriter, EventWriter (§2.3, §2.5, §2.6)
│   ├── db.py                   #   DeltaReader Protocol + Postgres impl (§2.1)
│   └── io_utils.py             #   atomic_write_text, read_jsonl
├── tests/                      # 59 unit + HTTP-level tests, no live DB needed
│   ├── conftest.py             #   FakeDeltaReader, FrozenClock, fixtures
│   ├── test_tables.py
│   ├── test_checkpoint.py
│   ├── test_runid.py
│   ├── test_io_utils.py
│   ├── test_outputs.py
│   ├── test_engine.py
│   └── test_app.py
├── README.md                   # this file (§3.1)
├── AI_USAGE.md                 # bonus (§3.2)
└── ARCHITECTURE_AWS.md         # optional 1-page production design (§4)
```

Runtime-only directories (created by the service, intentionally not committed):

```
state/checkpoint.json           # composite watermark (§2.1)
lake/<table>/date=YYYY-MM-DD/data.jsonl   # CDC log, partitioned by UTC date (§2.3)
events/<run_id>.jsonl           # one durable event per run (§2.5)
share/<table>/changes.jsonl     # consumer-facing latest-batch artifact (§2.6)
```

---

## 2. Prerequisites

- **Docker** (Compose v2). Used to bring up Postgres only.
- **Python ≥ 3.11**. The service runs on the host.
- **Poetry ≥ 2.0** ([install instructions](https://python-poetry.org/docs/#installation)).
- `curl` (for the example calls below).

The service does **not** need to run inside Docker. Postgres is the only
container.

---

## 3. How to run (spec §3.1: "how to run the DB and service")

### 3.1 Install dependencies

```bash
cd takehome
poetry install
# Creates .venv/ in the project, installs runtime + dev deps.
```

### 3.2 Start the database

```bash
docker compose up -d
# Postgres 16 listens on localhost:5432.
# db/init.sql is auto-applied on first boot (mounted into
# /docker-entrypoint-initdb.d). The volume `pgdata` persists data across
# container restarts; use `docker compose down -v` to re-seed cleanly.
```

Verify the seed:

```bash
docker exec interop-postgres psql -U interop -d interop -c \
  "SELECT count(*) AS customers FROM customers;
   SELECT count(*) AS cases FROM cases;"
# → 30 customers, 200 cases
```

### 3.3 Start the service

```bash
APP_ROOT=. poetry run interop-serve
# → uvicorn on http://127.0.0.1:8000
```

`APP_ROOT` controls where `state/`, `lake/`, `events/`, `share/` are
written. Default is the current dir. `DATABASE_URL` defaults to the
docker-compose DSN (`postgresql://interop:interop@localhost:5432/interop`).

Health check: `curl -s http://127.0.0.1:8000/health` → `{"ok":true}`

### 3.4 Run the tests (spec §3.1: example outputs are validated by these)

```bash
poetry run pytest                      # 59 tests, ~1s, no live DB needed
poetry run pytest -k engine            # subset
poetry run pytest --tb=short -q        # quieter output
```

### 3.5 Format check

```bash
poetry run black --check interop_sync tests   # CI-safe
poetry run black interop_sync tests           # auto-fix
```

### 3.6 Apply the change script (between two ingest runs)

```bash
docker cp db/changes.sql interop-postgres:/tmp/changes.sql
docker exec interop-postgres psql -U interop -d interop -f /tmp/changes.sql
```

### 3.7 Stop everything

```bash
# Stop the service: Ctrl+C in its terminal
docker compose down            # keeps the volume
docker compose down -v         # also drops the volume (so init.sql re-runs next time)
```

---

## 4. End-to-end example (covers spec §3.1: "example call to /ingest" and "example outputs")

A full happy-path that exercises every spec section. Each block is
copy-pasteable; the trimmed outputs shown match what runs locally on a
clean DB.

### 4.1 Dry run from the empty checkpoint (spec §2.1, §2.4)

```bash
curl -s -X POST 'http://127.0.0.1:8000/ingest?dry_run=true' | python3 -m json.tool
```

Trimmed manifest (spec §2.4 fields shown — `dry_run=true` so no files written, §2.1 dry-run rule):

```json
{
  "run_id": "ec91ea3ae0675b8688e6a450b9afd40b76f9649696483f3c7a88479ac535a49e",
  "started_at": "...",
  "finished_at": "...",
  "dry_run": true,
  "checkpoint_before": {
    "customers": {"updated_at": "1970-01-01T00:00:00Z", "last_pk": 0},
    "cases":     {"updated_at": "1970-01-01T00:00:00Z", "last_pk": 0}
  },
  "checkpoint_after":  {
    "customers": {"updated_at": "2026-03-26T17:00:00Z", "last_pk": 30},
    "cases":     {"updated_at": "2026-03-28T03:19:00Z", "last_pk": 199}
  },
  "tables": {
    "customers": {"delta_row_count": 30,  "lake_paths": [".../lake/customers/date=2026-03-01/data.jsonl", "..."], "share_path": ".../share/customers/changes.jsonl", "schema_fingerprint": "sha256:6a81ed31b9a32a5f"},
    "cases":     {"delta_row_count": 200, "lake_paths": [".../lake/cases/date=2026-03-01/data.jsonl",     "..."], "share_path": ".../share/cases/changes.jsonl",     "schema_fingerprint": "sha256:24b29557c4cc3cbf"}
  }
}
```

Confirm nothing was written (spec §2.1 "the on-disk `./state/checkpoint.json` must remain unchanged during dry run"):

```bash
ls state lake events share 2>/dev/null || echo "no runtime dirs (correct)"
```

### 4.2 Real ingest #1 (spec §2.1, §2.3, §2.5, §2.6)

```bash
curl -s -X POST 'http://127.0.0.1:8000/ingest?dry_run=false' | python3 -m json.tool
```

`run_id` matches the dry-run `run_id` byte-for-byte (spec §2.2 determinism).

Resulting on-disk artifacts:

```bash
cat state/checkpoint.json
# {
#   "cases":     {"last_pk": 199, "updated_at": "2026-03-28T03:19:00Z"},
#   "customers": {"last_pk": 30,  "updated_at": "2026-03-26T17:00:00Z"}
# }

# Lake (CDC, partitioned by UTC date(updated_at)) — example partition:
head -1 lake/cases/date=2026-03-01/data.jsonl
# {"case_id":10,"customer_id":10,"description":"Investigation regarding audit issue 10","status":"in_progress","title":"audit case #10","updated_at":"2026-03-01T00:10:00Z"}

# Share (consumer-facing latest batch, spec §2.6 contents):
head -1 share/customers/changes.jsonl
# {"checkpoint_after":{...},"customer_id":1,"op":"upsert","record":{...},"run_id":"ec91ea...","schema_fingerprint":"sha256:6a81ed31b9a32a5f","table":"customers","updated_at":"..."}

# Events (one file per run, one line per table, spec §2.5):
ls events/
# ec91ea3ae0675b8688e6a450b9afd40b76f9649696483f3c7a88479ac535a49e.jsonl
wc -l events/*.jsonl
# 2 lines (customers + cases)
```

### 4.3 Re-run with no source change — no-op (spec §2.3 "no duplicates", §2.6 zero-delta rule)

```bash
curl -s -X POST 'http://127.0.0.1:8000/ingest?dry_run=false' | python3 -m json.tool
```

Manifest reports `delta_row_count: 0`, `lake_paths: []`, `share_path: null`
for both tables. On disk:

- `lake/` is byte-identical (no append happened).
- `share/customers/changes.jsonl` and `share/cases/changes.jsonl` are
  **untouched** (zero-delta rule).
- A new `events/<run_id>.jsonl` *is* written with `delta_row_count: 0` and
  `share_path: null` per table (spec §2.6 "Relationship to events").
- `checkpoint.json` is byte-identical.

### 4.4 Apply the change script (spec §1) and ingest again

```bash
docker cp db/changes.sql interop-postgres:/tmp/changes.sql
docker exec interop-postgres psql -U interop -d interop -f /tmp/changes.sql
# UPDATE 5 / INSERT 0 2 / INSERT 0 10

curl -s -X POST 'http://127.0.0.1:8000/ingest?dry_run=false' | python3 -m json.tool
```

Manifest now shows:

```json
{
  "run_id": "ef83ba6af1eeccd9c74bea13a96e6222e2745323aadeab4e2f32b56c3fef4975",
  "checkpoint_after": {
    "customers": {"updated_at": "2026-04-15T12:00:00Z", "last_pk": 32},
    "cases":     {"updated_at": "2026-04-15T12:00:00Z", "last_pk": 210}
  },
  "tables": {
    "customers": {"delta_row_count": 2,  "lake_paths": [".../lake/customers/date=2026-04-15/data.jsonl"], "share_path": ".../share/customers/changes.jsonl", ...},
    "cases":     {"delta_row_count": 15, "lake_paths": [".../lake/cases/date=2026-04-15/data.jsonl"],     "share_path": ".../share/cases/changes.jsonl",     ...}
  }
}
```

Verify exact deltas:

```bash
wc -l share/cases/changes.jsonl share/customers/changes.jsonl
# 15 share/cases/changes.jsonl   (5 updates + 10 inserts)
#  2 share/customers/changes.jsonl (2 inserts)
wc -l lake/cases/date=2026-04-15/data.jsonl
# 15
```

### 4.5 Idempotency on retry (spec §2.3, §2.6 determinism rule)

```bash
shasum share/*/changes.jsonl
shasum lake/cases/date=2026-04-15/data.jsonl

# Roll the checkpoint back to "before run 4.4"
cat > state/checkpoint.json <<'EOF'
{"cases":{"last_pk":199,"updated_at":"2026-03-28T03:19:00Z"},"customers":{"last_pk":30,"updated_at":"2026-03-26T17:00:00Z"}}
EOF

curl -s -X POST 'http://127.0.0.1:8000/ingest?dry_run=false' | python3 -c "import sys,json; print('run_id:', json.load(sys.stdin)['run_id'])"
# run_id: ef83ba6af1eeccd9c74bea13a96e6222e2745323aadeab4e2f32b56c3fef4975  (same!)

shasum share/*/changes.jsonl                        # identical
shasum lake/cases/date=2026-04-15/data.jsonl        # identical
wc -l lake/cases/date=2026-04-15/data.jsonl         # still 15, not 30
```

The lake stays at 15 rows because `LakeWriter` dedupes new rows on
`(primary_key, updated_at)` against the existing partition before
rewriting it atomically. That property is what makes a retry after a
mid-run crash safe without breaking the append-only CDC contract.

This exact behavior is asserted by `tests/test_engine.py::
test_lake_bytes_byte_identical_across_retries_with_same_checkpoint`.

---

## 5. Tests (spec §3.1: example outputs validated)

The test suite covers every contract from spec §2 against in-memory
fakes — no live Postgres needed.

```bash
poetry run pytest                                # all 59 tests
poetry run pytest tests/test_engine.py -v        # full engine flow
poetry run pytest tests/test_runid.py            # determinism
poetry run pytest tests/test_outputs.py          # writer behavior
poetry run pytest -k zero_delta                  # zero-delta rule (§2.6)
poetry run pytest -k retry                       # retry idempotency
```

What each file covers:

| File | Spec coverage |
|---|---|
| `tests/test_tables.py` | Schema fingerprint stability, column ordering. (§2.4) |
| `tests/test_checkpoint.py` | Watermark serde, initial state, advancement, atomic store. (§2.1) |
| `tests/test_runid.py` | run_id determinism, sensitivity to inputs, insensitivity to non-key fields. (§2.2) |
| `tests/test_io_utils.py` | atomic_write_text correctness, fsync, error cleanup, JSONL reader. (§2.1) |
| `tests/test_outputs.py` | LakeWriter dedup + ordering + partitioning, ShareWriter zero-delta + byte-identity, EventWriter stdout mirror. (§2.3, §2.5, §2.6) |
| `tests/test_engine.py` | End-to-end flow with fakes: dry run isolation, manifest fields, zero-delta rule, retry idempotency, composite watermark advancement. (§2.1–§2.6) |
| `tests/test_app.py` | FastAPI `/health` + `/ingest` over `TestClient`. |

Tests use two fakes (defined in `tests/conftest.py`):

- `FakeDeltaReader` — implements the `DeltaReader` Protocol with scripted
  return values. Lets us drive the engine through every code path without
  starting a database.
- `FrozenClock` — deterministic timestamp source for repeatable assertions.

This combination is what enables tests like
`test_lake_bytes_byte_identical_across_retries_with_same_checkpoint`,
where we run the same engine twice, roll the checkpoint back, and assert
that all on-disk bytes are identical.

---

## 6. Mapping spec → implementation

| Spec section | Where it lives |
|---|---|
| §1 Postgres runtime contract        | [docker-compose.yml](docker-compose.yml) |
| §1 Schema + indexes + seed          | [db/init.sql](db/init.sql) |
| §1 Change script                    | [db/changes.sql](db/changes.sql) |
| §2.1 Composite watermark + query    | `Watermark`, `Checkpoint`, `PostgresDeltaReader` in [interop_sync/checkpoint.py](interop_sync/checkpoint.py), [interop_sync/db.py](interop_sync/db.py) |
| §2.1 Dry-run / non-dry-run rules    | `IngestionEngine.run` / `_commit` in [interop_sync/engine.py](interop_sync/engine.py) |
| §2.1 Failure-safety / commit order  | `atomic_write_text` ([io_utils.py](interop_sync/io_utils.py)) + ordered writes (lake → share → events → checkpoint) in `IngestionEngine._commit` |
| §2.2 Deterministic run_id           | `RunIdComputer` in [interop_sync/runid.py](interop_sync/runid.py) |
| §2.3 JSONL lake, partitioned        | `LakeWriter` in [interop_sync/outputs.py](interop_sync/outputs.py) |
| §2.4 Manifest                       | `IngestionEngine._build_manifest` in [interop_sync/engine.py](interop_sync/engine.py) |
| §2.5 Durable events + stdout mirror | `EventWriter` in [interop_sync/outputs.py](interop_sync/outputs.py) |
| §2.6 Share artifact                 | `ShareWriter` in [interop_sync/outputs.py](interop_sync/outputs.py) |
| HTTP surface                        | `create_app`, `run` in [interop_sync/app.py](interop_sync/app.py) |

---

## 7. Important assumptions (spec §3.1: "important assumptions")

- **Service runs on the host, not in Compose.** Compose only owns the
  database. This keeps the iteration loop fast and matches "small service"
  framing in §2.
- **`APP_ROOT=.`** is the default. Outputs land under the current working
  directory. Pass `APP_ROOT=/some/path` to relocate them.
- **Initial empty watermark** is encoded as
  `{"updated_at": "1970-01-01T00:00:00Z", "last_pk": 0}` (spec §2.1
  "treat that as an initial empty watermark").
- **`updated_at` precision:** the source schema uses `TIMESTAMPTZ`; the
  service serialises to second-precision ISO-8601 with a trailing `Z`.
  The composite watermark protects against missed rows that share a
  timestamp (the whole point of §2.1).
- **`run_id` width:** the full 64-character SHA-256 hex digest is used as
  `run_id`, matching "use the hex digest, or a stable prefix" in §2.2.
- **`schema_fingerprint`** is `sha256:<first 16 hex chars>` of the canonical
  column-list JSON for that table — sufficient per §2.4 and small enough to
  read at a glance.
- **Concurrent source mutations during /ingest are out of scope** per §2.1.
  `PostgresDeltaReader` opens a single connection for the whole run;
  cross-table source-snapshot consistency beyond that is intentionally not
  implemented.
- **Stdout** mirrors the durable event but is best-effort. A failure to
  print does not fail the run, per §2.5 (`EventWriter.mirror_to_stdout`
  swallows exceptions).
- **Compose volume.** `pgdata` persists between `docker compose up/down`.
  To re-seed from a clean slate, run `docker compose down -v`.

---

## 8. Local crash-consistency strategy (spec §3.1, §2.1 "Failure safety rule")

The single commit point is `state/checkpoint.json`. A run is "successful"
iff the checkpoint file has been atomically replaced. Everything before
that is staging.

`IngestionEngine._commit` runs the writes in this order on every non-dry
run:

1. **Lake partitions** (`LakeWriter.write`). For each touched UTC date:
   read the existing partition, dedup new rows on `(pk, updated_at)`,
   sort, write to a sibling tempfile, `fsync`, `os.replace` over the
   final path.
2. **Share artifacts** (`ShareWriter.write`). One per non-zero-delta
   table; full-replace via the same atomic-rename pattern.
3. **Durable event file** `events/<run_id>.jsonl` (`EventWriter.write`).
   Always one line per table (including zero-delta tables).
4. **Stdout mirror** (`EventWriter.mirror_to_stdout`) — best-effort,
   exceptions swallowed.
5. **Checkpoint** (`CheckpointStore.save`) — last, atomic-replace.

A crash anywhere in steps 1–3 leaves the checkpoint untouched. The next
run re-derives the *same* delta and *same* `run_id` from the same source
state + checkpoint. The lake dedup pass in step 1 prevents the rewrite
from creating duplicate CDC rows. Share and event files are overwritten
atomically, so a partial earlier write is harmless.

What this **does not** implement, and why that's acceptable here:

- True multi-file atomic commit across the filesystem. Spec §2.1 ("you
  are not required to implement true multi-file atomic commit semantics")
  explicitly relaxes this.
- A two-phase "run-completed" marker. The dedup-on-retry property makes
  it unnecessary at this scale.

The retry idempotency property is asserted by the test
`test_lake_bytes_byte_identical_across_retries_with_same_checkpoint`.

---

## 9. Replay strategy and idempotency expectations for downstream consumers (spec §3.1)

Two artifacts together describe what changed in a run:

- `events/<run_id>.jsonl` — the durable per-run summary. Contains
  `run_id`, `delta_row_count`, `lake_paths`, `share_path`,
  `checkpoint_after`. This is what an event-driven consumer subscribes to.
- `share/<table>/changes.jsonl` — the latest-batch change feed itself.
  Contains the actual records.

**Consumer replay model.**

1. The consumer remembers the last `run_id` (or `checkpoint_after`) it
   has already applied.
2. On a new event, if the event's `run_id` matches the consumer's last
   processed `run_id`, it skips — already applied this batch.
3. Otherwise it reads `share/<table>/changes.jsonl`, applies each record
   as `op="upsert"` keyed on the table's primary key, and persists the
   new `run_id` at the end.

Because each share record carries the run's `checkpoint_after`, a
consumer that lost its bookmark can also seed itself from the latest
share file by adopting `checkpoint_after` as "what state I am now caught
up to" without scanning history.

**Idempotency expectations.**

- Applying the same share record twice must be a no-op. That holds
  because every record uses `op="upsert"`, primary keys are stable, and
  `record` carries the full row payload.
- The producer side is also idempotent: spec §2.6 determinism rule means
  the same source state + checkpoint produces byte-identical share
  output (asserted by `test_share_bytes_byte_identical_across_retries`).
- A no-op run does not modify the share file (zero-delta rule), so a
  consumer that re-reads after a no-op event sees the previously
  processed batch — by checking `run_id`, it correctly skips.

The lake is the long-term, append-only history. A consumer can replay
arbitrary windows of time from the lake by listing
`lake/<table>/date=YYYY-MM-DD/data.jsonl` partitions; per-row dedup is on
`(primary_key, updated_at)`.

---

## 10. Schema evolution in production (spec §3.1)

The local prototype hardcodes the column list per table inside
`interop_sync.tables` to keep the contract simple. In production this
becomes:

- **Source-aware ingestion.** Read column metadata from
  `information_schema.columns` at the start of each run instead of a
  literal. The `schema_fingerprint` then becomes a real signal that the
  source schema changed.
- **Backwards-compatible additions are auto-propagated.** New nullable
  columns flow through to the lake and share artifact unchanged. The
  fingerprint changes; the consumer sees a new fingerprint in the
  event/share record and can choose to start consuming the new column or
  ignore it. Old records keep their old fingerprint and remain readable.
- **Backwards-incompatible changes (rename, type change, drop) are
  versioned.** They produce a new fingerprint *and* are gated through a
  compatibility table that maps old → new column names. The lake keeps
  the old partitions intact; new partitions use the new layout.
- **Open-table format on the consumer-facing path.** In production this
  becomes Apache Iceberg with column-level schema evolution — same
  table, schema versioning baked in, time-travel reads — instead of a
  single `share/<table>/changes.jsonl` file. See
  [ARCHITECTURE_AWS.md](ARCHITECTURE_AWS.md) for the production design.

---

## 11. Quick reference — run all the verification steps in sequence

```bash
cd takehome

# 1. Install deps
poetry install

# 2. DB up
docker compose up -d
docker exec interop-postgres psql -U interop -d interop -c \
  "SELECT count(*) FROM customers; SELECT count(*) FROM cases;"

# 3. Run the test suite (no live DB required)
poetry run pytest

# 4. Check formatting
poetry run black --check interop_sync tests

# 5. Service up
APP_ROOT=. poetry run interop-serve &
SVC_PID=$!
sleep 2

# 6. Dry run
curl -s -X POST 'http://127.0.0.1:8000/ingest?dry_run=true' | python3 -m json.tool | head -20

# 7. Real run #1
curl -s -X POST 'http://127.0.0.1:8000/ingest?dry_run=false' | python3 -m json.tool | head -20

# 8. No-op rerun
curl -s -X POST 'http://127.0.0.1:8000/ingest?dry_run=false' | python3 -c "import sys,json; m=json.load(sys.stdin); print({k: v['delta_row_count'] for k,v in m['tables'].items()})"

# 9. Apply changes
docker cp db/changes.sql interop-postgres:/tmp/changes.sql
docker exec interop-postgres psql -U interop -d interop -f /tmp/changes.sql

# 10. Incremental run
curl -s -X POST 'http://127.0.0.1:8000/ingest?dry_run=false' | python3 -m json.tool

# Stop
kill $SVC_PID
docker compose down
```
