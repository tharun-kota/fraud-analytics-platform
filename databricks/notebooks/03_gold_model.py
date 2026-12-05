# Databricks notebook source
# MAGIC %md
# MAGIC # 03 Gold model
# MAGIC Star schema (4 dimensions + fact) and 3 aggregate tables for Power BI,
# MAGIC followed by reconciliation checks. Any failed check fails the run.

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))

from pyspark.sql import functions as F
from transforms.gold import (
    build_agg_account_risk, build_agg_fraud_daily, build_agg_rule_performance,
    build_dim_account, build_dim_date, build_dim_time,
    build_dim_transaction_type, build_fact_transactions,
)

# COMMAND ----------

CATALOG = "fraud_dev"
SILVER = f"{CATALOG}.silver.transactions"
GOLD = f"{CATALOG}.gold"


def write_table(df, name):
    full_name = f"{GOLD}.{name}"
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(full_name)
    return spark.table(full_name)


def total(df, column):
    return df.agg(F.sum(column)).first()[0]

# COMMAND ----------

silver = spark.table(SILVER)

dim_type = write_table(build_dim_transaction_type(spark), "dim_transaction_type")
tables = {
    "dim_date": write_table(build_dim_date(silver), "dim_date"),
    "dim_time": write_table(build_dim_time(spark), "dim_time"),
    "dim_transaction_type": dim_type,
    "dim_account": write_table(build_dim_account(silver), "dim_account"),
    "fact_transactions": write_table(build_fact_transactions(silver, dim_type), "fact_transactions"),
}
fact = tables["fact_transactions"]
tables["agg_fraud_daily"] = write_table(build_agg_fraud_daily(fact), "agg_fraud_daily")
tables["agg_rule_performance"] = write_table(build_agg_rule_performance(fact), "agg_rule_performance")
tables["agg_account_risk"] = write_table(build_agg_account_risk(fact), "agg_account_risk")

for name, df in tables.items():
    print(f"{name:<22} {df.count():>12,} rows")

# COMMAND ----------

missing_keys = fact.filter("type_key IS NULL OR date_key IS NULL OR hour_key IS NULL").count()
aggregate_fraud = total(tables["agg_fraud_daily"], "fraud_count")
checks = {
    "fact rows = silver rows": fact.count() == silver.count(),
    "fraud count matches silver": total(fact, "is_fraud") == total(silver, "is_fraud"),
    "rule flag count matches silver": total(fact, "rule_flag") == total(silver, "rule_flag"),
    "no missing keys in fact": missing_keys == 0,
    "daily aggregate fraud = fact fraud": aggregate_fraud == total(fact, "is_fraud"),
}
for name, passed in checks.items():
    print(f"{'PASS' if passed else 'FAIL'}  {name}")

failed = [name for name, passed in checks.items() if not passed]
if failed:
    raise Exception(f"Gold reconciliation failed: {failed}")