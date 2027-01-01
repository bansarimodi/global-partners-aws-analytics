# Solution Design Document — Global Partners

| Document control | Value |
|---|---|
| Version | 1.0 — implementation review draft |
| Date | 1 January 2027 |
| Owner | Bansari Modi |
| Review | SME approval pending / not documented |
| Deployment status | All three jobs succeeded individually; 26 warehouse tables confirmed; key metrics and CLV reconcile; full acceptance pending |

## 1. Purpose and scope

Global Partners requires a unified analytical view across restaurant locations and ordering platforms. The primary goal is historical daily customer lifetime revenue and high/medium/low tiers. Secondary goals include customer segmentation, churn indicators, trend monitoring, loyalty comparisons, top locations and pricing analysis. The platform must use SQL Server as source, AWS services for infrastructure, PySpark for business logic, daily batch orchestration, encryption, failure recovery, and Streamlit.

Out of scope without new source data: future CLV prediction, causal customer churn prediction, promotion uplift, profitability and holiday flags for dates outside the supplied 2023 calendar.

## 2. Functional requirements and traceability

| Requirement | Implementation | Acceptance |
|---|---|---|
| Source integrity | Source profiler, Bronze validation, raw snapshots | Local counts reproduced; live unchanged counts to verify |
| Daily CLV history | Gold customer_clv_daily and customer_clv_current | Validate history grain and cumulative sums |
| RFM and churn | Gold 90-day windows, percent-rank scores, >45-day rule | Validate anchor and expected cohort counts |
| Sales and seasonality | Gold daily/weekly/monthly marts, known holiday comparison | Validate reconciliation and unknown holiday coverage |
| Loyalty and locations | Gold status and location marts | Check non-overlapping latest cohort vs transaction cohorts |
| Pricing/discount | Recorded option charges and discount indicator | No fabricated discounts/profit; communicate limits |
| AWS pipeline | RDS, Glue, S3 Delta, Redshift | Bronze, Silver and Gold succeeded individually; 7 core and 19 analytics tables confirmed |
| Daily scheduling | Glue Workflow schedule after validation | Confirm end-to-end run and daily schedule |
| Monitoring and recovery | EventBridge/SNS, CloudWatch, batch markers, retry | Test alert email and failed-job replay |
| Interactive dashboard | Seven-view Streamlit over Redshift Data API | Verify live access |
| GitHub CI/CD | CI static checks in repo | Configure reviewed OIDC deployment |
| SME approval and walkthrough | Documentation package | Collect actual approval and recorded video |

## 3. Component design

![Global Partners architecture](architecture.png)

The solution is organized as a daily batch pipeline. Each stage has one responsibility and writes a defined output before the next stage begins.

| Stage | What happens | Output |
| --- | --- | --- |
| Source | Extract three SQL Server tables through JDBC | Order items, order options and calendar |
| Bronze | Archive complete source extracts; compare logical keys and row hashes | Raw Parquet snapshots and Bronze Delta tables |
| Silver | Standardize types, check keys, remove duplicate options, quarantine invalid data | Seven clean facts/dimensions, DQ summary and Delta tables |
| Gold | Calculate CLV, RFM, churn, sales, loyalty, pricing and location metrics | Curated Delta tables and Redshift staging files |
| Redshift | COPY staged data, compare rows and MERGE changes; record completed publication | 7 core tables, 19 analytics tables and publication log |
| Streamlit | Query the latest published warehouse results | Seven interactive dashboard pages |

### Source and model

| Source | Original records | Clean output |
| --- | ---: | --- |
| order_items | 203,519 | 202,692 valid order lines |
| order_item_options | 193,017 | 190,424 matched option records |
| date_dim | 365 | 1,402 dates covering all valid orders |

Orders are stored separately from individual item lines and options. This prevents counting an order multiple times or multiplying its revenue when it contains more than one item or option. Guests are retained in orders and sales, but customer-level analysis uses identified users only.


The architecture uses a small batch pipeline and three Glue jobs, one per medallion layer. Bronze extracts and archives a full SQL Server snapshot, preserving duplicate multiplicity; Silver normalizes values, validates fact grains and publishes cleaned datasets; Gold computes metrics and persists them via Delta MERGE and transactional Redshift staging. Streamlit uses published warehouse data.

See [architecture](architecture.md), [data quality](data_quality_report.md), [data model](data_model.md), [dictionary](data_dictionary.md) and [metrics](metric_definitions.md).

## 4. Incremental and idempotent processing

A timestamp-watermark extraction cannot guarantee detection of updates because creation_time_utc does not change when a historical line is edited. No source key modification was required. The design compares complete snapshots with row hashes and logical keys. Delta merges update only changed rows and insert new rows; validated snapshot removals are handled according to the layer-specific deletion policy. Redshift stages all rows, compares with the current warehouse using EXCEPT, then merges changed rows.

Rerunning a batch with unchanged business data should not duplicate facts. Quality counts and operational batch IDs can legitimately differ. Gold uses a full metric recalculation to account for historical changes, customer tiers and moving windows. This is not incremental extraction or CDC. No concurrent source modifications or overlapping workflows during a batch.

### Pipeline execution and recovery

1. The initial Glue Workflow trigger starts Bronze.
2. Bronze writes its completed batch marker after processing all three source tables.
3. The Bronze success trigger starts Silver; Silver validates its inputs and records the completed batch.
4. The Silver success trigger starts Gold; Gold verifies counts, computes metrics and publishes Redshift changes within a transaction.
5. The dashboard refreshes using the published run ID. CloudWatch logs job activity, and EventBridge routes failure events to SNS.

If an upstream stage fails, the success-dependent next stage should not start. Inspect the logs, confirm the completed batch markers, correct the cause and retry the failed stage without overlapping another run. Failed intermediate writes can remain in S3; treat batch markers and warehouse publication records as completion evidence.

## 5. Security design and validation

- IAM: Glue, warehouse COPY and dashboard have separate least-privilege scopes; GitHub deploy role pending OIDC review.
- Secrets: keep passwords in Secrets Manager/Glue connection as appropriate; do not commit secret values. Use separate read-only dashboard database access.
- Network: Glue JDBC connection uses the same VPC as RDS and a self-referencing TCP security group. Local SQL Server access should be restricted to the authorized client IP; remove obsolete open or unnecessary rules. Public RDS access for initial loading should be removed if no longer required.
- Encryption: verify actual encryption at rest for S3, RDS and Redshift and TLS in transit. Document chosen key configuration after verification; neither the source files nor this repo prove encryption is enabled. Use scoped key access if using a customer-managed KMS key.
- Private data: raw retains source fields for restricted audit; downstream excludes printed card number; limit access and retention of raw snapshots, quarantine and customer identifiers.

## 6. Operational requirements

| Area | Design |
|---|---|
| Frequency | Daily batch, 02:00 UTC planned |
| Concurrency | One workflow and job run at a time |
| Freshness | After successful Gold publication; dashboard cache refresh available |
| Recoverability | Retained raw snapshots, Delta history and markers; retry from failed stage after checks |
| Observability | CloudWatch logs, per-table counts, DQ outputs, Redshift audit, SNS failure notification |
| Availability | Batch platform for learning/analytics; no formal SLA or RTO/RPO committed |
| Cost | Tune Glue workers and Redshift capacity after measured executions; S3 lifecycle for old snapshots/staging subject to recovery requirements |

## 7. Risks and decisions

Known limitations are documented instead of inventing data. Full snapshots are practical for about 397,000 source order/option rows, but would become expensive at higher volumes. Daily customer-date history grows with customer lifetime; monitor compute, query and storage growth. Redshift uses transaction-scoped publication, while S3 updates are per table; batch markers and no-overlap constraints reduce inconsistency. A CDC design with stable keys and reliable change metadata is a future option.

## 8. Validation and acceptance

| Check | Evidence or status |
| --- | --- |
| Source counts and cleaning rules | Original CSV profile reproduced |
| Three individual Glue job runs | All succeeded; corrected Gold succeeded after the Boolean cast issue |
| Warehouse publication | Redshift confirmed 7 core and 19 analytics tables |
| Business totals | 130,587 orders; 20,059 identified customers; $1,771,507.60 observed revenue |
| Unchanged Silver rerun | 202,692 unchanged lines; zero inserted, updated or deleted lines |
| Actual insert/update and deletion behavior | Controlled test pending |
| Workflow run, schedule and alert delivery | Verify end-to-end |
| Dashboard | Offline tests passed; live Redshift access and pages to verify |
| CI | Automated validation configured locally; verify GitHub run |
| CI/CD deployment | Not enabled; requires reviewed deployment role and configuration |

Read the [validation plan](validation_plan.md) for detailed test steps and expected results. The observed revenue uses the documented item-price assumption; refer to [data limitations](data_limitations.md).

## 9. Sign-off

This document is a review draft. Obtain SME's actual written approval and record the reviewer, date, and any conditions before marking this project approved.
