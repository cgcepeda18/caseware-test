# Production Architecture on AWS (spec §4)

Production-grade architecture for the same problem domain (incremental
customer/case sync, durable lake, event-driven propagation, consumer-facing
incremental sharing). This is **not** a lift-and-shift of the local toy
service — it is the version that meets the listed NFRs.

## Diagram

```
                                                        ┌────────────────────────┐
                                                        │  Consumer apps         │
                                                        │  (per-tenant clients)  │
                                                        └──────────┬─────────────┘
                                                                   │ Iceberg reads
                                                                   │ + signed deltas
                                                                   ▼
┌───────────────┐    ┌──────────┐    ┌────────────┐   ┌─────────────────────────┐
│ Source        │    │ DMS CDC  │    │ Kinesis    │   │ Glue Iceberg tables     │
│ Postgres      │───▶│ (logical │───▶│ Data       │──▶│  s3://lake/customers/   │
│ (Aurora PG)   │    │  decoder)│    │ Streams    │   │  s3://lake/cases/       │
│ per-tenant    │    └──────────┘    └─────┬──────┘   │  partitioned by tenant_ │
└───────────────┘                          │          │  id, event_date         │
                                           │          └──────────┬──────────────┘
                                           │                     │
                                           ▼                     ▼
                          ┌───────────────────────┐   ┌────────────────────────┐
                          │ Ingest workers        │   │ Eventing               │
                          │ (Lambda / ECS Fargate)│   │ EventBridge → SQS      │
                          │ idempotent commit     │──▶│ per-tenant subscribers │
                          │ Glue commit + DDB     │   │ (1 SQS queue / tenant) │
                          │ checkpoint            │   └────────────────────────┘
                          └─────────┬─────────────┘
                                    │
                                    ▼
                        ┌─────────────────────────┐
                        │ DynamoDB: per-tenant    │
                        │ checkpoint + run_id ledger
                        │ + idempotency keys      │
                        └─────────────────────────┘
```

## Data flow

1. **Source of truth**: per-tenant Aurora Postgres with logical replication
   enabled. AWS DMS task per tenant writes the WAL stream to a tenant-keyed
   shard in **Kinesis Data Streams** (5-minute retention bumped to 24h for
   replay).
2. **Ingest workers** (Lambda for steady state, autoscaling ECS Fargate for
   burst). Each worker:
   - reads its DDB checkpoint (composite watermark: `lsn`, `updated_at`,
     `last_pk` — same shape as the local prototype, plus an `lsn` since
     logical replication makes that the canonical position),
   - groups events into micro-batches (≤ 30s or 100k rows),
   - writes Parquet data files to S3, then commits to **Glue Iceberg tables**
     `customers` and `cases`, partitioned by `(tenant_id, event_date)`,
   - advances the DDB checkpoint atomically with a conditional write keyed
     on `run_id`.
3. **Eventing**: each successful Iceberg commit emits an EventBridge event
   `{tenant_id, table, run_id, snapshot_id, lake_paths, share_path}`,
   fanned out to **per-tenant SQS** queues. SQS subscribers replicate the
   share artifact (Iceberg metadata + Parquet) to the consumer-facing
   bucket.
4. **Consumer-facing sharing** uses two surfaces:
   - **Iceberg** as the open table standard. Consumers query directly via
     Athena/Spark/Trino with snapshot pinning (`AS OF VERSION snapshot_id`)
     for replay.
   - **Companion change feed** at `s3://share/<table>/<tenant>/changes/<run_id>.jsonl`
     for the simple "give me only what changed since X" pattern. Pre-signed
     URLs via API Gateway + Lambda, 300 RPS steady / 1000 RPS burst.

## Service choices and reasoning

| Layer | Service | Why |
|---|---|---|
| Source CDC | Aurora PG logical replication + DMS | Captures every change with an `lsn`; works without app code changes; backpressure handled by Kinesis. |
| Stream | Kinesis Data Streams (per-tenant shard key) | Ordered, replayable, 24h retention, predictable cost vs MSK at 5k/sec. |
| Ingest | Lambda + Fargate autoscale | Lambda for steady state under sustained 1k/s; Fargate kicks in for the 5k/s peak so we keep <10min freshness without over-provisioning. |
| Lake | S3 + Glue Iceberg | Open table standard (spec §4 calls it out); time travel covers replay; column-level schema evolution covers §3 schema-evolution doc. |
| Checkpoints + idempotency | DynamoDB | Single-digit-ms conditional writes keyed on `(tenant_id, table, run_id)`; atomic checkpoint-advance + run-ledger insert in one TransactWriteItems. |
| Eventing | EventBridge → SQS per tenant | Fan-out + per-tenant ordering + DLQs, no shared blast radius. |
| Consumer API | API Gateway + Lambda | Bursty 1000 RPS, p95 < 300ms with provisioned concurrency on hot Lambdas; signed S3 URLs avoid bytes through Lambda. |

## NFR coverage

- **Freshness ≤ 10 min p95**: DMS lag (≤ 30s) + Kinesis (≤ 5s) + ingest
  micro-batch (30s) + Iceberg commit (5s) + SQS notify (1s) ≈ 1 min p50,
  comfortable headroom on the 10 min p95.
- **Throughput**: at 5,000 cases/s peak, partitioning the Kinesis stream by
  `tenant_id` plus 16 shards keeps per-shard at the 1MB/s ceiling. Ingest
  workers shard 1:1 with Kinesis shards.
- **300 RPS / 1k burst, p95 < 300ms**: the consumer path returns pre-signed
  S3 URLs to Iceberg metadata or to the changes feed file. The actual data
  read is consumer-side from S3, so latency is bounded by API Gateway +
  Lambda overhead (typically < 80 ms with provisioned concurrency).
- **99.9% monthly**: multi-AZ for every stateful piece (Aurora, DDB, S3
  is regional); Lambda + API GW are inherently multi-AZ. Quarterly DR drill
  to a second region.
- **RPO ≤ 5 min**: Kinesis 24h retention + DDB PITR backups every 5 min.
  A region-wide loss is recoverable from cross-region S3 replication of
  the lake plus DDB global tables.
- **RTO ≤ 30 min APIs**: stateless API path can be rebuilt in another
  region from CDK in < 10 min; data plane lag dominates.
- **Lake durability "effectively zero loss"**: S3 standard (eleven 9s) +
  cross-region replication on lake/ + share/ buckets + Iceberg snapshot
  immutability (snapshots are append-only and never rewrite history).
- **Security**: VPC endpoints for S3/Kinesis/DDB; KMS CMKs per tenant;
  IAM roles per worker; bucket policies enforce TLS 1.2+; CloudTrail data
  events for the lake/share buckets; row-level tenant isolation enforced
  by Lake Formation policies on Iceberg tables. PII columns get separate
  CMKs and Lake Formation column-level masking. Hard deletes (GDPR) drop
  rows in a tombstone Iceberg commit; the next compaction expires the
  files.

## Reliability and replay strategy

- **Idempotency** is anchored on `run_id`. Every write into S3, Iceberg,
  DDB, and SQS carries it. The DDB ledger row `(tenant_id, table, run_id)`
  is the gate: a worker that crashes mid-commit and retries finds the
  ledger row already present and short-circuits.
- **Replay**: the operator (or a downstream that asks for it) can replay
  from any `run_id` by re-reading `s3://share/.../changes/<run_id>.jsonl`,
  or query Iceberg `AS OF VERSION snapshot_id`. No special "replay job"
  needed.
- **DLQ**: every SQS subscriber has a DLQ. EventBridge failures route to
  a per-tenant archive bucket so events are never lost.
- **Backfill**: rebuild a tenant from Aurora point-in-time → re-run the
  whole DMS task → ingest workers see a higher `lsn` checkpoint than
  current and idempotently re-commit. Atomic Iceberg commits prevent
  half-states.

## Idempotency strategy

- Producer-side: `run_id` is deterministic (same hash inputs as the local
  prototype, plus tenant + lsn) and is the natural key in the DDB ledger
  + Iceberg commit metadata.
- Consumer-side: the share artifact records carry `run_id` + primary key
  + `op`. A consumer that has already applied the run skips. A consumer
  that lost its bookmark replays from the Iceberg snapshot at `checkpoint_after`.

## Top 3 cost drivers and how I'd control them

1. **Ingest compute** (Lambda + Fargate). Control: bigger micro-batches at
   off-peak (cuts invocations), Graviton workers, S3 multipart uploads,
   compaction job that turns many small Parquet files into fewer big ones
   (saves both storage + Athena scan cost downstream).
2. **Cross-region replication of the lake**. Control: CRR only on the
   `share/` and Iceberg metadata buckets, not on raw landing buckets;
   lifecycle hot → infrequent-access at 30 days, Glacier Instant at 180.
3. **Consumer query cost (Athena scans)**. Control: enforce partition
   pruning by exposing only `WHERE tenant_id = ? AND event_date BETWEEN…`
   patterns in the public API; Iceberg row-group level statistics enable
   Athena to skip files; pre-aggregate hot views.

## Key tradeoffs and assumptions

- **Iceberg over Delta/Hudi**: cleanest open spec, native Glue + Athena
  support, straightforward column-level evolution.
- **Per-tenant Kinesis shard key, not per-tenant stream**: one stream is
  cheaper at 5k tenants and Kinesis ordering is per shard, not per stream.
  Multi-tenant isolation lives in the IAM/Lake Formation layer.
- **DDB rather than RDS for checkpoints**: TransactWriteItems gives the
  atomic "advance checkpoint AND insert ledger row" we need; no relational
  joins needed at runtime.
- **No Kafka / MSK**: Kinesis is the cheaper option at this throughput
  with first-party AWS integrations everywhere we need them.
- **No Snowflake / external warehouse in this picture**: out of scope for
  the consumer-facing path. If a tenant wants warehouse-side reads, they
  point Snowflake at the Iceberg tables (external table) — no extra
  infrastructure on our side.
- **Companion change feed kept alongside Iceberg**: paying a small storage
  cost (it duplicates one batch's data) for a much simpler downstream
  consumer model than forcing every consumer to integrate Iceberg
  directly.
