-- One-time Unity Catalog setup for the fraud project (run as workspace admin).
-- Safe to rerun: every statement uses IF NOT EXISTS.
--
-- Prerequisite (UI only, not supported in SQL for managed identities):
--   Catalog > Credentials > Create credential
--   name: cred_fraud_dev, type: Azure Managed Identity,
--   access connector: dbac-fraud-dev-neu (created by infra/main.bicep)
--
-- File events were deliberately not enabled: with ~30 daily files, directory listing
-- is sufficient, and the access connector keeps least-privilege permissions.

CREATE EXTERNAL LOCATION IF NOT EXISTS el_fraud_uc_root
  URL 'abfss://uc-root@stfrauddevneustpu.dfs.core.windows.net/'
  WITH (STORAGE CREDENTIAL cred_fraud_dev)
  COMMENT 'Managed storage for catalog fraud_dev';

CREATE EXTERNAL LOCATION IF NOT EXISTS el_fraud_bronze
  URL 'abfss://bronze@stfrauddevneustpu.dfs.core.windows.net/'
  WITH (STORAGE CREDENTIAL cred_fraud_dev)
  COMMENT 'Raw files copied by ADF; read by Auto Loader';

CREATE CATALOG IF NOT EXISTS fraud_dev
  MANAGED LOCATION 'abfss://uc-root@stfrauddevneustpu.dfs.core.windows.net/'
  COMMENT 'PaySim fraud analytics project (dev)';

CREATE SCHEMA IF NOT EXISTS fraud_dev.bronze COMMENT 'Raw PaySim rows with lineage columns';
CREATE SCHEMA IF NOT EXISTS fraud_dev.silver COMMENT 'Cleaned, typed transactions with fraud signals and rule v1';
CREATE SCHEMA IF NOT EXISTS fraud_dev.gold COMMENT 'Star schema and aggregates for Power BI';

CREATE VOLUME IF NOT EXISTS fraud_dev.bronze.checkpoints COMMENT 'Auto Loader checkpoints';
-- The CD service principal (sc-fraud-dev) runs job_paysim_medallion. Its privileges, granted once:
GRANT USE CATALOG, USE SCHEMA, SELECT, MODIFY, CREATE TABLE, CREATE VOLUME, READ VOLUME, WRITE VOLUME
  ON CATALOG fraud_dev TO `f4bf8fb9-708f-41a3-8d41-6b8fc818d1e6`;

GRANT READ FILES ON EXTERNAL LOCATION el_fraud_bronze TO `f4bf8fb9-708f-41a3-8d41-6b8fc818d1e6`;