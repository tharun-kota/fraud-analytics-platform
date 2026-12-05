# Databricks notebook source
# MAGIC %md
# MAGIC # 02 Silver transform
# MAGIC Types, event time, merchant nulls, transaction IDs, fraud signals and rule v1.
# MAGIC Rows failing hard data quality rules go to quarantine. MERGE on transaction_id
# MAGIC means reruns and the later streaming data never create duplicates.

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from quality.rules import apply_hard_rules
from transforms.silver import transform_silver

# COMMAND ----------

CATALOG = "fraud_dev"
BRONZE = f"{CATALOG}.bronze.paysim_transactions"
SILVER = f"{CATALOG}.silver.transactions"
QUARANTINE = f"{CATALOG}.silver.transactions_quarantine"

# COMMAND ----------

valid, quarantine = apply_hard_rules(transform_silver(spark.table(BRONZE)))
valid = valid.dropDuplicates(["transaction_id"])

if not spark.catalog.tableExists(SILVER):
    valid.write.saveAsTable(SILVER)
else:
    (
        DeltaTable.forName(spark, SILVER).alias("t")
        .merge(valid.alias("s"), "t.transaction_id = s.transaction_id")
        .whenNotMatchedInsertAll()
        .execute()
    )

quarantine.write.mode("append").saveAsTable(QUARANTINE)

# COMMAND ----------

silver = spark.table(SILVER)
display(silver.groupBy("rule_flag", "is_fraud").count().orderBy("rule_flag", "is_fraud"))

# COMMAND ----------

false_alarms = silver.filter((F.col("rule_flag") == 1) & (F.col("is_fraud") == 0)).count()
print(f"Silver rows: {silver.count():,}")
print(f"Quarantined rows: {spark.table(QUARANTINE).count():,}")
print(f"False alarms: {false_alarms:,}")