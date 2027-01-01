# Global Partners – Restaurant Business Analytics

**End-to-End Data Engineering Project | AWS · PySpark · Delta Lake · Redshift · Streamlit**

## Contents

- [Objective](#objective)
- [Architecture](#end-to-end-system-design--global-partners-analytics-platform)
- [Source data](#source-data)
- [Project phases](#project-phases)
- [Data lake and warehouse design](#data-lake-and-warehouse-design)
- [Incremental processing](#incremental-processing)
- [Data quality and business assumptions](#data-quality--business-assumptions)
- [Warehouse validation results](#warehouse-validation-results)
- [Streamlit dashboard](#business-analytics-visualization)
- [Orchestration and monitoring](#orchestration-and-monitoring)
- [Engineering decisions](#key-engineering-decisions)
- [Repository structure](#repository-structure)
- [Implementation status](#implementation-status)

## Objective

Build a cloud-based restaurant analytics platform that collects, processes, transforms and visualizes Alltown Fresh transaction data using AWS services. The platform helps business teams understand customer lifetime value, purchasing behavior, loyalty, restaurant performance and sales trends.

## Core Objective

The core objective of this project is to create an end-to-end data engineering solution that:

- Extracts transaction data from Amazon RDS for SQL Server using AWS Glue JDBC.
- Stores raw, cleaned and curated data in Amazon S3 using the Medallion Architecture.
- Performs data validation, cleansing and business transformations using AWS Glue PySpark.
- Implements change-aware processing using row hashes and Delta Lake MERGE.
- Publishes analytical tables incrementally to Amazon Redshift Serverless.
- Orchestrates jobs using AWS Glue Workflow, with CloudWatch monitoring and EventBridge/SNS failure notifications.
- Visualizes published business metrics using an interactive Streamlit dashboard.

## Project Goal

The platform is designed to help Global Partners analyze:

- Customer Lifetime Value (CLV) and customer segmentation.
- Recency, Frequency and Monetary (RFM) behavior.
- Customer inactivity and potential churn.
- Loyalty program participation and repeat purchasing.
- Sales performance across restaurants, products and ordering channels.
- Pricing, paid add-ons and seasonal trends.

The project demonstrates a practical, automated batch analytics pipeline with data quality controls, incremental persistence and a dedicated analytical warehouse.

## Abstract

Restaurant transaction data contains valuable insights into customer behavior, but inconsistent records, duplicate options and incomplete calendar information need to be addressed before reliable reporting is possible.

This project implements a three-layer AWS data pipeline. AWS Glue extracts SQL Server data into Amazon S3, cleans and validates it in the Silver layer, and produces business-ready analytical datasets in the Gold layer. Delta Lake maintains change-aware tables. Amazon Redshift provides the SQL serving layer, while Streamlit presents business insights through interactive dashboards.

AWS Glue Workflow coordinates the pipeline. CloudWatch captures execution logs, and EventBridge with Amazon SNS provides the failure notification design.

## End-to-End System Design – Global Partners Analytics Platform

<p align="center">
<<<<<<< HEAD
  <img src="docs/architecture.png" width="1100"/>
=======
  <img src="docs/architecture.png" alt="Global Partners end-to-end AWS data engineering architecture" width="1100"/>
>>>>>>> 14f3596 (added architcture)
</p>

## Architecture Components

| Component | Purpose |
| --- | --- |
| Amazon RDS for SQL Server | Source database containing order items, order options and calendar data |
| AWS Glue JDBC | Extracts source tables into the Bronze layer |
| Amazon S3 | Stores raw snapshots, Bronze/Silver/Gold Delta tables, quarantine and staging data |
| AWS Glue PySpark | Data cleansing, validation, modeling and analytical transformations |
| Delta Lake | Row-hash change detection, MERGE and versioned table storage |
| Amazon Redshift Serverless | Analytical data warehouse; staging, incremental MERGE and publication tracking |
| AWS Glue Workflow | Manages job dependencies and planned daily batch scheduling |
| Amazon CloudWatch | Job execution logs and troubleshooting |
| Amazon EventBridge | Routes Glue failure, timeout and stopped events |
| Amazon SNS | Sends pipeline failure notifications to email subscribers |
| AWS IAM & Secrets Manager | Access control and database credential management |
| Streamlit & Plotly | Interactive business dashboards |
| GitHub Actions | Repository validation through automated tests; AWS deployment is not enabled |

## Source Data

| Source Table | Records | Description |
| --- | ---: | --- |
| `order_items` | 203,519 | Restaurant transaction line items |
| `order_item_options` | 193,017 | Order customizations and paid add-ons |
| `date_dim` | 365 | Calendar and holiday information for 2023 |

The full valid transaction history is retained, from **21 April 2020 to 21 February 2024**. The 2023 calendar is extended to the complete transaction date range without inventing holiday values.

[Source data dictionary](docs/data_dictionary.md) · [Data limitations](docs/data_limitations.md)

## Key Metrics

| Metric | Description |
| --- | --- |
| Customer Lifetime Value (CLV) | Observed cumulative customer revenue, current lifetime value and tier distribution |
| RFM Segmentation | Segments identified customers by recency, frequency and monetary value |
| Churn Indicators | Flags inactivity and possible churn risk using historical ordering patterns |
| Revenue | Recorded sales value, with the revenue assumption documented below |
| Total Orders | Number of valid distinct orders |
| Average Order Value | Recorded revenue divided by valid orders |
| Loyalty Performance | Membership cohorts, purchasing behavior and repeat orders |
| Location Performance | Restaurant-level revenue, order volume and repeat purchasing |
| Product & Pricing Analysis | Product performance, effective prices and paid options |
| Seasonality | Sales trends over time and holiday comparisons where calendar data is available |
| Data Quality | Source reconciliation, duplicate handling, invalid records and incremental change counts |

## Project Phases

### Phase 1 – AWS Infrastructure Setup

Configure RDS SQL Server, S3, Glue, IAM, Redshift Serverless and connectivity.

- [AWS setup and operational runbook](docs/runbook.md)
- [Infrastructure configuration](infrastructure/README.md)

### Phase 2 – Source Analysis and Data Modeling

Profile the CSV files, identify logical keys, document data quality issues and design the analytical model.

- [Data quality report](docs/data_quality_report.md)
- [Data dictionary](docs/data_dictionary.md)
- [Analytical data model](docs/data_model.md)

### Phase 3 – Bronze Data Ingestion

Extract full snapshots through JDBC, archive source data in S3, calculate row hashes and merge changes into Bronze Delta tables.

- [Bronze ingestion job](glue_jobs/gp_bronze_ingestion.py)

### Phase 4 – Silver Data Transformation

Clean records, handle duplicates and missing values, quarantine invalid records and prepare facts and dimensions.

- [Silver transformation job](glue_jobs/gp_silver_transformation.py)

### Phase 5 – Gold Analytics and Redshift

Calculate business metrics, merge curated Gold tables and publish changes to Redshift using staging tables and SQL MERGE.

- [Gold analytics job](glue_jobs/gp_gold_analytics.py)
- [Redshift validation queries](sql/redshift_validation.sql)
- [Business metric definitions](docs/metric_definitions.md)

### Phase 6 – Workflow Orchestration and Monitoring

Run Bronze → Silver → Gold using success-based Glue triggers. Configure a daily schedule after full-chain validation and route failure events to SNS.

- [Glue workflow configuration](infrastructure/glue_workflow.json)
- [Failure event configuration](infrastructure/eventbridge_rule.json)

### Phase 7 – Streamlit Dashboard

Connect to the published Redshift tables with read-only credentials and develop interactive business visualizations.

- [Streamlit application](dashboard/app.py)
- [Dashboard setup and configuration](docs/dashboard.md)

### Phase 8 – Testing and Validation

Validate data quality, rerun behavior, incremental changes, warehouse publication and operational monitoring.

- [Validation plan](docs/validation_plan.md)
- [Automated tests](tests/)
- [GitHub Actions validation](.github/workflows/ci_cd.yml)

## Data Lake and Warehouse Design

The S3 lake uses Delta tables for change-aware processing and Parquet for source snapshots, compatibility exports and Redshift staging.

| Storage area | Format | Purpose |
| --- | --- | --- |
| bronze-snapshots/ | Parquet | Retain original extracts by batch |
| bronze/delta/ | Delta Lake | Maintain source-aligned records |
| bronze/ | Parquet | Current snapshot for compatibility |
| silver/delta/ | Delta Lake | Maintain clean facts and dimensions |
| silver/ | Parquet | Current cleaned outputs and data quality summary |
| quarantine/ | Parquet | Keep excluded and invalid records for review |
| gold/delta/ | Delta Lake | Maintain business-ready analytical outputs |
| gold-staging/ | Parquet | Isolated staging files for Redshift COPY |
| bronze-control/, silver-control/, gold-control/ | JSON | Completed batch markers and run tracking |

### Core data model

| Table | Grain |
| --- | --- |
| fact_orders | One valid order |
| fact_order_items | One valid order line |
| fact_order_item_options | One distinct matched option |
| dim_customer | One identified customer |
| dim_product | One product/category combination |
| dim_restaurant | One restaurant |
| dim_date | One calendar date |

The `core` schema contains these seven tables. The `analytics` schema contains 19 analytical tables for CLV, RFM, churn, sales, loyalty, location, pricing, holiday analysis, quality and metric definitions. The `pipeline_control.publications` table records completed warehouse publications.

[Detailed model](docs/data_model.md) · [Business metric definitions](docs/metric_definitions.md)

## Incremental Processing

| Layer | Strategy |
| --- | --- |
| Bronze | Full JDBC snapshot; logical key and row-hash comparison; Delta MERGE |
| Silver | Reclean source snapshot; merge changed facts and dimensions into Delta tables |
| Gold | Recalculate analytics; merge changed business metrics into Gold Delta tables |
| Redshift | Stage results; compare rows; reconcile missing keys and MERGE changes |
| Streamlit | Read the latest published warehouse results and refresh cached queries |

The source does not have a reliable last-modified timestamp. Therefore, a full source extraction is performed each run, while writes are incremental. Batch IDs and completion timestamps track successful processing; they are not a source extraction watermark. This is snapshot-based change detection, not CDC.

[Detailed architecture and incremental strategy](docs/architecture.md)

## Data Quality & Business Assumptions

| Data quality finding | Original count | Action |
| --- | ---: | --- |
| Missing customer IDs | 17,808 | Retain guest sales, exclude from individual customer analytics |
| Duplicate option rows | 2,299 | Remove exact copies in Silver |
| Development rows | 826 | Exclude from business reporting |
| Invalid order lines | 1 | Quarantine |
| Unmatched or excluded options | 294 | Quarantine |
| Bulk order lines | 11 | Flag and retain |
| Dates with known holiday status | 365 | Retain full sales history; compare holidays only where known |

The data quality summary is available in Redshift under `analytics.data_quality_summary`.


- Exclude development restaurant records and quarantine invalid order lines.
- Keep guest orders in sales metrics but exclude unidentified guests from customer-level CLV and RFM.
- Remove exact duplicate option records in Silver; preserve distinct legitimate modifiers.
- Generate a calendar covering the full transaction history. Holiday status outside 2023 remains unknown.
- Treat recorded `item_price` as extended line revenue based on observed CSV pricing patterns, although the supplied dictionary labels it unit price. Confirm this assumption with the business before financial use.
- Report option charges separately to avoid possible double counting.
- Do not infer promotional discounts from free items or low prices. Reliable promotion and cost data are unavailable.

See the [data quality report](docs/data_quality_report.md) for exact source and cleaned row counts, and [data limitations](docs/data_limitations.md) for metric interpretation.

## Warehouse Validation Results

The successful Redshift validation queries for the original source dataset produced:

| Metric | Result |
| --- | ---: |
| Valid order items | 202,692 |
| Total orders | 130,587 |
| Identified customers | 20,059 |
| Guest orders | 12,405 |
| Observed revenue | $1,771,507.60 |
| Identified customer lifetime revenue | $1,607,553.59 |
| Core tables | 7 |
| Analytics tables | 19 |

Data through **21 February 2024** was published to Redshift. The observed Silver rerun recorded 202,692 unchanged order-item rows with zero inserts, updates or deletes.

## Business Analytics Visualization

The Streamlit dashboard includes:

- Business Overview
- CLV & RFM
- Churn Indicators
- Loyalty Performance
- Location Performance
- Pricing & Seasonality
- Data Quality & Lineage

<!-- Add the actual dashboard screenshots after live validation, using relative paths:
![Business Overview](docs/assets/dashboard/business_overview.png)
![CLV and RFM](docs/assets/dashboard/clv_rfm.png)
![Churn Indicators](docs/assets/dashboard/churn_analysis.png)
![Loyalty Performance](docs/assets/dashboard/loyalty_performance.png)
![Location Performance](docs/assets/dashboard/location_performance.png)
![Pricing and Seasonality](docs/assets/dashboard/pricing_seasonality.png)
![Data Quality](docs/assets/dashboard/data_quality.png)
-->

Run locally with an authorized AWS profile and a read-only Redshift secret configured in the local `.env` file:

```powershell
python -m pip install -r requirements.txt
python -m streamlit run dashboard/app.py
```

Never commit credentials, `.env`, customer-level data or private source files.

## Orchestration and Monitoring

- Glue Workflow starts Bronze, then starts Silver only when Bronze succeeds. Gold runs after Silver succeeds.
- CloudWatch records job logs and supports troubleshooting.
- EventBridge is used for monitoring Glue job state changes, not for scheduling the pipeline.
- SNS is the email notification target for failed, timed-out and stopped jobs.
- The workflow is designed for one concurrent run to avoid overlapping changes.

The Glue Workflow and SNS subscription exist. Full workflow execution, schedule activation and actual failure alert delivery still need verification.

## GitHub Actions

The repository includes a CI validation workflow that runs automated Python tests on pushes, pull requests and manual dispatch. Glue scripts are currently managed separately in AWS; automatic deployment is not enabled. A scoped GitHub OIDC deployment role is a possible future improvement.

## Key Engineering Decisions

| Decision | Reason |
| --- | --- |
| Glue Workflow instead of Step Functions | All three processing stages are Glue jobs, so native success triggers are sufficient. |
| Full JDBC extraction instead of a timestamp watermark | The source lacks a reliable last-modified field. A creation timestamp would miss updates to older orders. |
| Delta Lake instead of overwrite-only storage | Logical keys and row hashes allow new and changed records to be merged while preserving table transaction history. |
| Redshift instead of Athena or direct S3 dashboard reads | Redshift provides the SQL serving layer and a warehouse publication boundary for business dashboards. |
| Full historical dates instead of filtering to 2023 | Customer lifetime analysis needs the full available customer history. Only holiday comparisons are restricted to known dates. |
| Latest customer loyalty status | The customer dimension holds latest observed status; transaction loyalty flags remain in the fact. SCD Type 2 is not implemented. |
| Separate option charges | Avoid double counting or inventing revenue when the source semantics are uncertain. |

## Repository Structure

```text
GlobalPartners/
├── .github/workflows/ci_cd.yml
├── dashboard/app.py
├── docs/
│   ├── architecture.png
│   ├── data_dictionary.md
│   ├── data_limitations.md
│   ├── data_quality_report.md
│   ├── architecture.md
│   ├── data_model.md
│   ├── metric_definitions.md
│   ├── SDD.md
│   ├── dashboard.md
│   ├── runbook.md
│   └── validation_plan.md
├── glue_jobs/
│   ├── gp_bronze_ingestion.py
│   ├── gp_silver_transformation.py
│   └── gp_gold_analytics.py
├── infrastructure/
├── scripts/profile_sources.py
├── sql/
├── tests/
├── requirements.txt
└── README.md
```

## Implementation Status

Bronze, Silver and Gold jobs have succeeded individually. Redshift table counts and the warehouse validation results above have been confirmed. Glue Workflow and the SNS subscription have been created. The planned schedule is 02:00 UTC daily (07:30 IST).

Before final acceptance, verify the full workflow run, an actual insert/update, schedule activation, failure notification delivery, the live dashboard and GitHub Actions execution. The dashboard currently has offline automated tests; live access is dependent on successful IAM and Secrets Manager authorization.

## Additional Documentation

- [Solution Design Document (SDD)](docs/SDD.md)
- [Architecture and incremental processing](docs/architecture.md)
- [Data quality report](docs/data_quality_report.md)
- [Data dictionary](docs/data_dictionary.md)
- [Data limitations](docs/data_limitations.md)
- [Validation and acceptance plan](docs/validation_plan.md)
