# Architecture and Incremental Processing

![AWS platform architecture](architecture.png)

The design uses a daily batch workflow rather than a streaming pipeline. SQL Server is the source. AWS Glue performs extraction and business transformations, Amazon S3 stores the medallion layers, and Redshift serves the published analytics.

## Data flow

| Stage | Job / service | Output |
|---|---|---|
| Source | RDS SQL Server, GlobalPartners.dbo | order_items, order_item_options, date_dim |
| Bronze | gp-bronze-ingestion | Immutable batch snapshots, Delta tables, current Parquet compatibility exports |
| Silver | gp-silver-transformation | Valid facts/dimensions, quarantine, DQ report, Delta state |
| Gold | gp-gold-analytics | PySpark business metrics, Delta tables and Redshift Parquet staging |
| Serving | Redshift Serverless | core and analytics schemas; publication audit |
| Consumption | Streamlit | Read-only published analytics |

## Storage layout

```text
s3://global-partners-dea-analytics/
├── bronze-snapshots/date=<UTC-date>/batch=<id>/<table>/
├── bronze/delta/<table>/
├── bronze/<table>/                      # current Parquet export
├── bronze-control/
├── silver/delta/<fact-or-dimension>/
├── silver/<fact-or-dimension>/
├── silver/data_quality_summary/
├── silver-control/
├── quarantine/
├── gold/delta/<metric>/
├── gold-staging/<run-id>/<schema>/<table>/
├── gold-control/
├── scripts/
└── temp/
```

Each control folder contains a latest_completed.json marker and per-batch records. The Gold marker is written only after Redshift publication succeeds.

## Incremental strategy

The supplied source tables have no reliable last-modified column or declared primary key in the current SQL Server setup. creation_time_utc is the transaction creation time, not a safe update watermark. Therefore the design intentionally performs a full source scan and uses snapshot comparison to identify changes.

| Layer | Incremental behavior | What still runs in full |
|---|---|---|
| Bronze | Stable logical keys and SHA-256 row hashes; Delta updates only changed/new rows, reconciles missing records | JDBC source extraction, archived snapshots, current Parquet export |
| Silver | Cleaned business keys, row hashes and Delta MERGE on facts/dimensions | Snapshot cleansing and compatibility Parquet exports |
| Gold | Recompute business metrics, compare logical-key/content hashes; Delta MERGE changed results | Metrics recalculation, including global CLV tiers and historic dates |
| Redshift | Stage snapshot; EXCEPT selects changed rows; DELETE disappeared keys; MERGE changes | Source staging transfer |
| Streamlit | Read published warehouse tables; refresh cache | Dashboard queries, not a separate ETL |

Bronze option records lack stable identity. A full-row hash plus occurrence index retains duplicate multiplicity; a corrected option becomes an old-row removal and new-row insertion. Silver removes exact duplicates and keeps distinct legitimate modifiers. An order line uses order_id + lineitem_id; invalid keys can fall back to a raw-row hash in Bronze, then be quarantined in Silver.

The source-deletion guard is count-based in Bronze: a lower count is blocked unless explicitly allowed, but missing records may still be removed if total count stays the same or grows. Silver's valid order-line merge fails on missing existing valid keys unless explicitly authorized. Verify authoritative complete snapshots before allowing deletions. No guarantee of cross-table database snapshot isolation exists; avoid concurrent source changes during extraction.

## Batch watermark and atomicity

Batch ID and completion UTC timestamp record a successfully processed snapshot, not the maximum source update timestamp. Bronze records its completed batch after all three source outputs. Silver reads the latest Bronze marker, validates counts and records the same batch after processing. Gold validates upstream alignment and publishes all Redshift table mutations in a stored-procedure transaction, then records the batch in S3. Verify the live Gold transaction before relying on this contract.

S3 Delta atomicity is per table, not across all layers. Partial staging or Delta versions can remain after a failed attempt; no overlapping jobs are allowed. On a Gold retry the script compares against the actual Redshift state instead of skipping records solely because the prior Gold Delta update succeeded.

## Orchestration and alerts

Glue Workflow starts Bronze on demand for testing. Bronze success starts Silver; Silver success starts Gold. Planned daily schedule: 02:00 UTC, 07:30 IST. Activate only after validation. EventBridge matches FAILED, TIMEOUT and STOPPED state-change events for the three jobs and targets SNS email. CloudWatch provides logs. Confirm subscription and actual test message; EventBridge event delivery is not an absolute guarantee, so also monitor workflow history.

## Design alternatives

- Timestamp watermark: rejected because updates to old orders cannot be identified reliably.
- SQL Server Change Tracking / DMS CDC: appropriate with source keys, permissions and operational requirements, but unnecessary complexity for this static-to-batch dataset.
- Athena: not required because the warehouse is Redshift; S3 paths are directly read by Spark.
- Separate orchestration platform: unnecessary for a simple three-stage Glue chain.
- Full overwrite everywhere: simpler but loses incremental persistence and can expose partial refreshes; selected architecture demonstrates change-aware writes and warehouse transaction boundaries.
