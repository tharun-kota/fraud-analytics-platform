# Runbook: fraud analytics pipeline

What to do when an alert fires. Alerts arrive by **email** and in Slack **#fraud-pipeline-alerts**.

## Alerts

| Alert | Fires when | Severity |
|---|---|---|
| **ADF pipeline failed** | A Data Factory pipeline run fails after all activity retries (checked every 5 minutes over the last 15 minutes) | 1 (Error) |
| Databricks job failure email | A task in `job_paysim_medallion` fails after its own retries | Email only |
| Budget alert | Monthly spend passes €5 or €10 (actual) or is forecast to pass €10 | Email only |

## First steps for any pipeline alert

1. Open the **Failed runs** link in the Slack message, or run
   `docs/monitoring/05_alert_failed_pipeline_runs.kql` in Log Analytics (`log-fraud-dev-neu`).
2. Read **FailedActivity** and **ErrorMessage**.
3. For every attempt of the failing step, run `docs/monitoring/03_activity_failures.kql`.
4. Find the matching scenario below.

Reruns are always safe: bronze uses Auto Loader (already-loaded files are skipped) and silver uses
MERGE on a deterministic `transaction_id`, so nothing is loaded twice.

## Scenario 1: source file missing

**Signs:** FailedActivity = `Copy day to bronze`, ErrorCode = `UserErrorFileNotFound`,
message contains `PathNotFound` and the path, e.g. `landing/paysim/day=03/paysim_day03.csv`.

**Cause:** the day's file was not delivered to the `landing` container.

**Fix:**
1. Check what is there:
   `az storage blob list --account-name stfrauddevneustpu --auth-mode login --container-name landing --prefix paysim/day=03/ -o table`
2. Upload or re-deliver the file:
   `az storage blob upload --account-name stfrauddevneustpu --auth-mode login --container-name landing --name "paysim/day=03/paysim_day03.csv" --file "data/landing/paysim/day=03/paysim_day03.csv"`
3. In ADF, trigger `pl_ingest_paysim` with `day` = the affected day. Confirm it succeeds.

*Tested on 2026-12-10: alert reached email and Slack about 10 minutes after the failure.*

## Scenario 2: Databricks job step failed

**Signs:** FailedActivity = `Run medallion job` (activity type `DatabricksJob`).

**Cause:** a task in `job_paysim_medallion` (bronze, silver or gold) failed after its retries.
Common reasons: a code error, a permission change, or a **gold reconciliation check failing**
(the gold notebook raises an exception listing the failed checks).

**Fix:**
1. In the ADF run, open the `Run medallion job` activity output and follow the **Databricks run link**,
   or in Databricks open **Jobs & Pipelines → job_paysim_medallion → Runs**.
2. Open the red task and read its error.
   - **Reconciliation failure** (`Gold reconciliation failed: [...]`): compare counts with
     `fraud_dev.silver.transactions`; do not publish gold until the counts agree.
   - **Code error:** fix it on a feature branch, merge through a pull request (CI runs tests),
     then `databricks bundle deploy` from `databricks/`.
   - **Permission error:** check the role assignments in `infra/main.bicep` and redeploy.
3. Rerun: trigger `pl_ingest_paysim` again, or run the job alone with
   `databricks bundle run job_paysim_medallion`.

Databricks diagnostic logs are not available for this workspace, so Log Analytics sees Databricks
through the ADF activity (`docs/monitoring/04_databricks_job_step.kql`) and the job's failure emails.

## Scenario 3: rows quarantined

**Signs:** `fraud_dev.silver.transactions_quarantine` gains rows (no alert yet; check after loads).

**Fix:**
```sql
SELECT dq_rule_failed, COUNT(*) FROM fraud_dev.silver.transactions_quarantine GROUP BY dq_rule_failed;
```
Investigate the source file for the failing rule, correct and re-deliver it, then rerun the pipeline.

## Scenario 4: an alert did not reach Slack

1. Logic App `logic-fraud-slack-dev-neu` → **Run history** → open the latest run.
2. `Get_Slack_webhook` failed with 403: the Logic App's Key Vault role is missing; redeploy `infra/main.bicep`.
3. `Post_to_Slack` failed: the webhook may have been revoked in Slack. Create a new one and update
   Key Vault secret `slack-alerts-webhook-url`.
4. Test with **Monitor → Alerts → Action groups → ag-fraud-dev-neu → Test action group**.

## Useful links

- KQL queries: `docs/monitoring/`
- Alert rule and action group: `infra/modules/monitoring.bicep`
- Databricks job: `databricks/databricks.yml`