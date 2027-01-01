# AWS infrastructure
The existing resources are configured in AWS Console. These files record the intended settings; they are not a deployment template or proof of a successful run.

- Region: us-east-1
- SQL Server database: GlobalPartners
- S3: global-partners-dea-analytics
- Glue role: AWSGlueServiceRole-GlobalPartners
- Redshift Serverless: global-partners-wg / dev
- SNS: global-partners-pipeline-alerts
- EventBridge rule: global-partners-glue-failure-alert

The Glue job role needs the AWS Glue service permissions plus scoped project-bucket access. Gold also needs the Redshift Data API and its ETL database secret. Redshift COPY uses the workgroup namespace's authorized default IAM role. Do not use service-linked roles as COPY access roles. Dashboard access should use a separate read-only DB user secret, plus permission to execute, describe and retrieve Data API queries. Review policies in IAM; do not put secrets or access keys into Git.
