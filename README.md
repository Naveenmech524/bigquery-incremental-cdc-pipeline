# BigQuery Incremental Load & CDC Pipeline

A reproducible portfolio demonstration of applying synthetic change data capture (CDC) events to a current-state order table. This is a batch application of pre-generated CDC events, **not** actual database log capture, a managed Datastream deployment, or a client production project.

![Architecture](architecture.png)

## Business objective

Apply only new changes to an existing dataset. Preserve the latest version per order, prevent duplicate application after retry, and ensure stale messages cannot revive deleted records. Use a soft-delete tombstone rather than physically deleting the last sequence watermark.

## Change format

| Field | Meaning |
|---|---|
| order_id | Order business key |
| seq | Positive, per-order, source-assigned sequence |
| op | I = insert, U = update, D = delete |
| customer_id | Full after-image field for I/U; NULL/blank for D |
| amount_cents | Integer USD cents, positive for I/U; NULL/blank for D |

I and U are both full-image upserts. D stores a tombstone (including an unknown key). A later higher-sequence I/U can legitimately recreate a key. Replaying an equal event or receiving an older sequence does not change stored state. Identical duplicates are collapsed within each batch; conflicting payloads for the same key and sequence fail validation before changes. Equal sequences conflicting with the current target also fail. Historical conflicts older than the persisted current sequence are not detectable unless an event history is retained separately.

The design assumes a reliable monotonic sequence per business key. It never compares sequences between different keys. It does not assign sequences using arrival timestamps.

## File guide

All files are in the repository root so GitHub browser upload is straightforward.

| File | Purpose |
|---|---|
| cdc_engine.py | CSV parsing, deduplication and transactional SQLite upsert |
| run_local.py | Persistent local runner, audit and current-state exports |
| batch_01.csv | Initial insert events |
| batch_02.csv | Updates, deletes, duplicate and stale events |
| batch_03_late.csv | Late arrivals, legitimate new changes |
| batch_conflict.csv | Intentional conflicting payload |
| create_tables.sql | BigQuery staging, state table and active view |
| merge_incremental.sql | SQL prechecks and atomic MERGE |
| validation_queries.sql | Quality and audit queries |
| sample_audit.json | Actual local metrics from all sample runs |
| sample_state.json / sample_active_orders.csv | Actual final state and active snapshot |
| test_cdc.py | 11 automated tests |
| architecture.png / architecture.dot | Diagram and editable Graphviz source |
| requirements.txt | Local dependency notes |

## Local execution (no Google Cloud credentials)

Use Python 3.10+. Open a terminal inside the extracted directory.

```bash
python -m unittest -v
python run_local.py --db cdc_demo.sqlite --output output batch_01.csv batch_02.csv batch_02.csv batch_03_late.csv
```

The database is persistent. For a fresh demonstration use a new database filename. Previous successful batches stay committed if a subsequent batch fails; atomicity is per batch, not across the whole CLI invocation. The export files are written after all requested batches succeed. Do not rely on old export files after a failed run.

### Tested sample outcomes

| Stage | Incoming events | Active orders | Tombstones |
|---|---:|---:|---:|
| Initial load | 4 | 4 | 0 |
| Incremental load | 8 | 4 | 2 |
| Replay of batch 2 | 8 | 4 | 2 |
| Late events + new changes | 4 | 5 | 2 |

Batch 2 includes one identical duplicate and one lower-sequence event superseded within the batch. The latest key-level outcomes include 2 new state keys (one is a tombstone), 2 updated existing keys, 2 applied deletes, and 2 stale/replay keys. Counts for new/updated/delete overlap; they are not disjoint measures. Replaying batch 2 creates or updates zero keys.

The final state contains 7 key records: 5 active, 2 tombstones. To verify rejection of conflicting replay after the sequence above, run:

```bash
python run_local.py --db cdc_demo.sqlite --output output batch_conflict.csv
```

Expected: a nonzero error; the batch transaction leaves the state unchanged. This sample is designed to reject ambiguity, rather than silently choosing conflicting payloads.

## BigQuery cloud demonstration (optional, not executed)

Use a dedicated billing-enabled sandbox GCP project with BigQuery API and scoped read/write/query permissions. Create the isolated dataset/tables with create_tables.sql after replacing YOUR_PROJECT_ID. The dataset is in US. Use matching location throughout.

Example Bash / Cloud Shell commands (replace placeholder):

```bash
PROJECT_ID=your-project-id
sed "s/YOUR_PROJECT_ID/$PROJECT_ID/g" create_tables.sql | bq --project_id="$PROJECT_ID" --location=US query --use_legacy_sql=false
for BATCH in batch_01.csv batch_02.csv batch_02.csv batch_03_late.csv; do
  bq --project_id="$PROJECT_ID" --location=US load --replace --source_format=CSV --skip_leading_rows=1 "$PROJECT_ID:cdc_portfolio_demo.stage_changes" "$BATCH" || exit 1
  sed "s/YOUR_PROJECT_ID/$PROJECT_ID/g" merge_incremental.sql | bq --project_id="$PROJECT_ID" --location=US query --use_legacy_sql=false || exit 1
  sed "s/YOUR_PROJECT_ID/$PROJECT_ID/g" validation_queries.sql | bq --project_id="$PROJECT_ID" --location=US query --use_legacy_sql=false || exit 1
done
```

Cloud stage tables use a typed schema; blank delete customer/amount fields must become NULL during CSV loading. Invalid numeric values may fail ingestion rather than reach SQL prechecks. Python trims CSV values and additionally enforces textual formats; the SQL expects canonical staging data with correct casing and no whitespace. Therefore local and cloud validation are not byte-for-byte equivalent on arbitrary raw data.

**Important:** --replace overwrites only the dedicated staging table. Do not use a real shared dataset. MERGE updates the persistent state table, not the staging table. Run the prechecks and MERGE together, with one writer and stable staging data throughout. The MERGE statement itself is atomic; the preceding assertions and MERGE are not wrapped in a shared transaction, so concurrent writes are unsupported by this demo. Use an isolated writer or stronger transactional orchestration in production.

After each run, query the active_orders view (soft deletes excluded) and inspect validation_queries.sql. The expected active/tombstone counts match the local example for the supplied canonical inputs. Cleanup only resources you created for the demonstration; cloud usage may incur charges.

## Why tombstones?

If a delete simply removes the target row, a delayed older insert could match no target row and revive the order. Retaining sequence + deletion state protects against that. Tombstones must be retained for the permitted lateness and replay horizon. This simple demo retains them indefinitely; production retention, secure deletion, reconciliation and compaction policies require explicit design.

## Verification and limitations

- 11 local automated tests passed, including duplicate replay, late records after delete, re-creation with a higher sequence, conflicting source payloads, malformed input and batch-atomic rejection.
- The example output is from a real local SQLite simulation; the BigQuery SQL was authored but not executed on GCP.
- No live CDC capture, network, IAM, schema evolution, exactly-once transport, streaming, or pipeline orchestration is implemented. The mechanism here provides idempotent state application under stated sequence and single-writer assumptions.
- All rows are synthetic; never upload actual customer data, secrets or employer source code.
- BigQuery MERGE reference: https://docs.cloud.google.com/bigquery/docs/reference/standard-sql/dml-syntax
