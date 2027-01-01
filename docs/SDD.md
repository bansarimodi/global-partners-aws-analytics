# Solution design document — working draft
## Objective
Analyze restaurant transactions, customer lifetime revenue, RFM, churn, sales, loyalty, location and pricing on AWS.

## Data quality
Remove exact duplicates at the appropriate grain; quarantine invalid identifiers, dates, quantities and development records; retain guest sales; exclude guests from customer-specific metrics. Preserve unknown holiday flags outside 2023. Retain large valid orders with a bulk flag.

## Scheduling and recovery
Use an on-demand Glue Workflow for testing and a daily 02:00 UTC schedule after validation. Conditional triggers require upstream success. EventBridge routes failure/timeout/stopped events to SNS. Re-run the failed job only when prerequisites are complete and no other run is active. Inspect CloudWatch logs and batch markers. The source tables are read independently; avoid concurrent source modifications during extraction.

## Security
Use scoped IAM roles, Secrets Manager, encrypted S3/RDS/Redshift resources, and restricted database network access. Verify the actual AWS configuration before claiming compliance.

## Validation still required
- Confirm corrected Gold job publishes successfully.
- Verify Redshift counts and revenue against Silver.
- Test new and updated source records and repeat unchanged run.
- Confirm failure-email delivery and enable scheduled trigger.
- Configure dashboard read-only credentials.
- Configure GitHub deployment only after AWS OIDC role approval.
