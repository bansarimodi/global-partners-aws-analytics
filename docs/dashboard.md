# Streamlit Dashboard

## Connect to Redshift

Use Query Editor v2 in us-east-1, workgroup `global-partners-wg`, database `dev`. The federated connection reported an unsupported session-tag identity. Connect using a database username/password or existing Redshift secret instead. The successful metadata query confirms warehouse connectivity; run the validation SQL before relying on the data.

For Streamlit, use a separate read-only database user. In a private admin session, create the user with a strong password (replace the placeholder; never commit the password). If the user already exists, do not recreate it.

```sql
CREATE USER gp_dashboard PASSWORD '<strong-password>';
GRANT USAGE ON SCHEMA core TO gp_dashboard;
GRANT USAGE ON SCHEMA analytics TO gp_dashboard;
GRANT USAGE ON SCHEMA pipeline_control TO gp_dashboard;
GRANT SELECT ON ALL TABLES IN SCHEMA core TO gp_dashboard;
GRANT SELECT ON ALL TABLES IN SCHEMA analytics TO gp_dashboard;
GRANT SELECT ON ALL TABLES IN SCHEMA pipeline_control TO gp_dashboard;
```

Create a Secrets Manager database credential secret with the username and password for this user. Use the secret ARN in .env, never the password. Grant the local AWS identity only the required Redshift Data API actions (ExecuteStatement, DescribeStatement, GetStatementResult, CancelStatement) and access to this secret (GetSecretValue; KMS decrypt if a customer-managed key requires it). Scope permissions where supported. Follow your organization's IAM policies. Existing grants apply to current tables; review privileges if the pipeline creates new tables later.

## Start locally (PowerShell)

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
if (!(Test-Path .env)) { Copy-Item .env.example .env }
aws sts get-caller-identity
python -m streamlit run dashboard/app.py
```

Fill REDSHIFT_SECRET_ARN in .env; optionally set AWS_PROFILE. Use an authorized AWS CLI profile or short-lived credentials. The HTTPS Data API does not require inbound public database port access.

## Refresh and security

Gold publishes a run ID and anchor date in pipeline_control.publications. The dashboard checks publication metadata every 30 seconds when the page reruns, and caches results for up to five minutes keyed by publication run ID. Click Refresh published data to clear caches and re-query. The dashboard is read-only and not a streaming pipeline. Use it on a trusted local machine; before sharing beyond authorized users, implement authentication, authorization and remove individual-customer access if not needed. The database user must never be an ETL administrator. Do not expose credentials or customer identifiers in screenshots or public GitHub.

## Tests

Run `python -m unittest discover -s tests`. Offline fixtures verify the seven page flows without contacting AWS. Live data, IAM permissions and actual SQL runtime still need to be verified in the account.
