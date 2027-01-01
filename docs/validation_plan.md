# Validation and Acceptance Plan

## Status evidence

- Source profiling performed locally on the three supplied files.
- Bronze and Silver AWS run screenshots show successful execution.
- Workflow graph and SNS subscription were created; email delivery is not verified.
- Gold initially failed on a Boolean-to-VARCHAR cast; the corrected run succeeded. Query Editor successfully returned 7 core and 19 analytics tables on 1 January 2027. Order count, identified customers, total recorded revenue, CLV tiers, visible DQ counts and latest publication audit record match the supplied source baseline. Full table-by-table checks remain pending.
- Local syntax/configuration checks passed. They do not execute Glue or validate Redshift SQL.
- Dashboard launches locally and implements seven metric views; authorized live query execution and deployment remain pending. CI is configured for local checks and offline dashboard tests.

## Test matrix

| Test | Steps | Expected result |
|---|---|---|
| T01 Source baseline | Run source_validation.sql and local profiler | 203,519 / 193,017 / 365 |
| T02 Bronze initial run | Run extraction and inspect marker/Delta | All three source counts preserved; raw snapshots retained |
| T03 Silver cleaning | Compare DQ report with supplied baseline | 202,692 lines; 190,424 options; 130,587 orders |
| T04 Revenue reconciliation | Sum line and order revenue | Both $1,771,507.60 under documented assumption |
| T05 Guest handling | Compare guest plus identified CLV totals | $163,954.01 + $1,607,553.59 = $1,771,507.60 |
| T06 Keys | Check duplicate order_id/lineitem_id and options | Zero duplicate valid line keys |
| T07 Calendar | Check date min/max and holiday_known | 1,402 dates; 365 known flags |
| T08 Gold | Execute corrected Gold; run Redshift validation | All 7 core + 19 analytics tables, audit entry |
| T09 Unchanged rerun | Repeat with identical source and AUTO anchor | No duplicate facts; unchanged business rows remain unchanged |
| T10 New record | Insert a controlled valid row in a test copy | New keys propagate exactly once; expected revenue changes |
| T11 Historical update | Change known test line price in test copy | Updated hash/line and impacted metrics propagate; no duplicate key |
| T12 Deletion guard | Simulate incomplete or reduced test snapshot | Guard blocks unsafe lower count/missing lines; no publish until reviewed |
| T13 Failure gating | Stop a controlled test job or raise a deliberate test error in isolated job | Success-dependent downstream job does not execute |
| T14 Alert | Trigger controlled FAILED/TIMEOUT/STOPPED event | EventBridge target succeeds; confirmed SNS email received |
| T15 Recovery | Re-run failed stage after fixing failure | Completes without duplicate published business keys |
| T16 Dashboard | Refresh after successful publication | Read-only warehouse data and publication date visible |
| T17 Scheduling | Enable after all validation | Daily run at 02:00 UTC with max concurrency 1 |
| T18 CI/CD | Push branch, verify CI; configure OIDC deployment separately | Static checks pass; separately approved deployment test succeeds |

Do not deliberately edit original production/source data just to demonstrate an update test. Use a controlled copy or a documented reversible test change with explicit approval. Capture actual before/after counts, changed rows and publication timestamps; restore test data afterward. Never claim tests passed until evidence exists.

## Release acceptance

- [x] Corrected Gold succeeds; 7 core and 19 analytics tables exist.
- [x] Order count, customer count, revenue and CLV totals reconcile to baseline.
- [ ] Remaining table-by-table warehouse checks.
- [x] Silver unchanged rerun reports 202,692 unchanged lines and zero insert/update/delete.
- [ ] Controlled incremental insert/update demonstrated.
- [ ] Controlled failure alert and recovery verified.
- [ ] Schedule activated only after test.
- [ ] Streamlit full metric pages completed and tested.
- [ ] AWS encryption and IAM reviewed.
- [ ] CI/CD deployment tested with scoped OIDC role.
- [ ] SME written approval and walkthrough captured.
