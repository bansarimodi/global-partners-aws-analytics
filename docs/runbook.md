# Deployment and Operations Runbook

## Existing service identifiers

| Resource | Value |
|---|---|
| Region | us-east-1 |
| RDS database | GlobalPartners |
| JDBC connection | global-partners-sqlserver-connection |
| S3 bucket | global-partners-dea-analytics |
| Glue role | AWSGlueServiceRole-GlobalPartners |
| Glue jobs | gp-bronze-ingestion, gp-silver-transformation, gp-gold-analytics |
| Redshift | global-partners-wg / dev |
| Workflow | global-partners-daily-workflow |
| SNS topic | global-partners-pipeline-alerts |
| EventBridge rule (intended name) | global-partners-glue-failure-alert |

## Deploy / verify

1. Validate source counts using sql/source_validation.sql.
2. Confirm Glue JDBC credentials, VPC connectivity, S3 access and role trust. SQL Server uses TCP 1433, limited to authorized clients or the Glue security group.
3. Configure Glue 5.0 Spark jobs with the repository scripts and common Delta parameters in infrastructure/job_parameters.json. Disable bookmarks for this snapshot approach. Use the JDBC connection on Bronze only. Set max concurrent job runs to 1.
4. Bronze and Silver deletion flags remain false unless a lower or missing authoritative source snapshot has been verified and approved. Gold uses the ETL Redshift secret, default COPY role and AS_OF_DATE=AUTO for historical data.
5. Create or confirm Redshift core, analytics, gp_stage and pipeline_control permissions. The Gold job creates these schemas/tables via the Data API.
6. Verify Glue Workflow graph and SUCCESS conditions. Start on demand from the workflow—not individual Bronze—when testing the chain. Once validated, replace start trigger with schedule cron(0 2 * * ? *) (UTC). Do not enable both paths concurrently.
7. Verify SNS subscription is confirmed and EventBridge rule uses the pattern in infrastructure/eventbridge_rule.json. Verify permission to publish to SNS. Confirm the rule and actual delivery using a controlled failure.

## Run monitoring

- Glue → Workflows → History: check all stages.
- Glue jobs → Runs → Logs: identify specific failed operation.
- S3 bronze-control, silver-control, gold-control: compare batch IDs and completion times.
- Redshift: run sql/redshift_validation.sql and inspect pipeline_control.publications.
- Streamlit: refresh and verify published timestamp. Dashboard is read-only.

## Failure matrix

| Symptom | Action |
|---|---|
| Bronze JDBC/network failure | Check SQL Server availability, role, VPC/subnet, SG, endpoint and credentials. Do not launch Silver. |
| Bronze source count lower than baseline | Inspect SQL Server counts and load status. Never force deletion simply to clear an error. |
| Silver key conflict or revenue mismatch | Inspect source/quarantine output; resolve ambiguous data before rerun. |
| Silver stopped/partial writes | Ensure no run active, rerun using the same completed Bronze batch. Check marker and reconciliation. |
| Gold Boolean cast error | Use the corrected Gold script that handles nullable Boolean fields separately. Retry only Gold if Silver and Bronze markers still align. |
| Gold staging/COPY failure | Check Redshift default COPY role, S3 paths/manifest, data types and region. Inspect staging logs. |
| Gold publication failure | Redshift transaction should roll back; verify publication table and fact counts. Rerun Gold after resolving the SQL error. Partial Gold Delta or staging may remain. |
| SNS email not received | Verify confirmed subscription, EventBridge enabled state, permissions, target invocation metrics and SNS delivery. Also check spam. |
| Dashboard stale/not accessible | Verify Gold publication, configured read-only secret and AWS Data API permissions; clear cache/refresh. |

## Safe retry

1. Record failed job/run ID, error message and batch ID.
2. Stop or wait for any overlapping run. Keep schedule disabled during debugging.
3. Confirm prerequisites completed and remain unchanged.
4. Fix the cause, retain raw snapshots for audit, and resume the failed workflow node or rerun the failed job as appropriate. A manually started job does not automatically continue trigger-dependent successors.
5. Reconcile counts, business keys and revenue before declaring success. Verify batch markers and warehouse audit.

## Retention and costs

Review S3 lifecycle for old staging, logs and raw snapshots; choose retention based on recovery and audit requirements. Failed staging tables can accumulate; after diagnosing, remove only run-specific staging tables known to be abandoned. Never drop core/analytics or blindly delete Delta transaction logs. Monitor Glue DPU-hours and Redshift RPU usage, and stop test schedules when no longer needed. Resource pricing and retention durations are deliberately not assumed.

## GitHub CI and deployment

The included workflow runs automated tests on push/pull request, including Python syntax, data reconciliation, orchestration JSON and simulated dashboard queries. Configure AWS OIDC trust scoped to your repository and protected branch, an approved deployment environment, narrowly scoped S3/Glue permissions, and environment variables for existing resource names. Only then add a deployment step to upload versioned scripts and update Glue job ScriptLocation. Avoid hardcoded permanent access keys. Review the actual deployment diff and perform post-deployment integration validation.
