# Architecture and design decisions

## Medallion layers

| Layer | Written by | Contents | Retention |
| --- | --- | --- | --- |
| Bronze | `bronze_ingest` (streaming) | Raw Kafka payload as string, topic, partition, offset, Kafka timestamp, ingest time | Long. Moves to S3 Standard-IA after 30 days |
| Silver | `silver_stream` (streaming) | Typed and validated events, deduplicated on `event_id` | Long |
| Quarantine | `silver_stream` | Records that broke a rule, with the rule name | 90 days is typical |
| Gold | `gold_batch`, `customer_dim_scd2` (hourly) | Business aggregates and dimensions | Long |

Bronze stores the payload untouched on purpose. If a parsing bug ships, it can be fixed and silver rebuilt from bronze without asking the source team to replay Kafka.

## Streaming flow

```mermaid
sequenceDiagram
    participant K as Kafka
    participant B as Bronze job
    participant D as Delta (S3)
    participant S as Silver job

    K->>B: micro-batch (max 50k offsets)
    B->>D: append to bronze/events (checkpoint offsets)
    D-->>S: Delta change stream
    S->>S: from_json, typing, dq rules
    S->>S: watermark 10 min + dedup on event_id
    S->>D: foreachBatch: silver (txnVersion = batchId)
    S->>D: foreachBatch: quarantine (txnVersion = batchId)
```

### Why `foreachBatch`

One micro-batch has to land in two tables (silver and quarantine). `foreachBatch` gives a normal DataFrame per batch, and Delta's `txnAppId` / `txnVersion` options make each write idempotent. If the job dies after writing silver but before committing the checkpoint, the replayed batch is skipped by Delta instead of being written twice.

### Late and duplicate events

The producer uses at-least-once delivery, so duplicates are expected. `dropDuplicatesWithinWatermark(["event_id"])` keeps dedup state only for the watermark window (10 minutes by default), which bounds memory. Gold recomputes the last `GOLD_LOOKBACK_DAYS` days on every run, so events that arrive late but inside the window are still counted.

## SCD Type 2 in one MERGE

`prepare_scd2_updates` builds a staged DataFrame:

- a changed customer appears twice: once with `merge_key = customer_id` (matches the current row, which gets closed) and once with `merge_key = null` (never matches, so the new version is inserted)
- a new customer appears once with `merge_key = null`
- unchanged customers and stale updates (older than the current version) are dropped

A single Delta MERGE then closes and inserts atomically, so readers never see a customer with zero or two current rows.

## Data quality

Two levels:

1. **Row level, in the stream.** Each event gets the first rule it breaks (`missing_event_id`, `bad_timestamp`, `unknown_event_type`, `missing_user_id`, `invalid_order`). Bad rows go to quarantine and never block the stream.
2. **Dataset level, before gold.** A Great Expectations suite checks nulls, uniqueness, allowed values and ranges on the last day of silver. A failure fails the Airflow task, so gold keeps its last good state.

## Security

- All buckets encrypted with a customer managed KMS key (rotation on), public access blocked
- EMR job role scoped to the lakehouse bucket, the KMS key and `lakehouse_*` Glue databases only
- Athena workgroup enforces encrypted results and a 10 GB scan limit per query
- MSK (optional) uses IAM authentication, no shared passwords

## Scaling notes

- Kafka partitions (3 locally) set the upper bound on read parallelism. In production size partitions to peak throughput.
- `maxOffsetsPerTrigger` keeps micro-batches predictable after downtime.
- Gold tables are compacted with `OPTIMIZE` after each run to keep file counts low for Athena.
