# Databricks notebook source
# MAGIC %md
# MAGIC # 01 Bronze ingest
# MAGIC Loads the raw PaySim files that ADF copied to `bronze/raw/paysim/` into
# MAGIC `fraud_dev.bronze.paysim_transactions`, using Auto Loader (only new files are read).

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))

from pyspark.sql import functions as F
from transforms.bronze import BRONZE_SCHEMA, add_bronze_metadata

# COMMAND ----------

CATALOG = "fraud_dev"
SOURCE = "abfss://bronze@stfrauddevneustpu.dfs.core.windows.net/raw/paysim/"
TARGET = f"{CATALOG}.bronze.paysim_transactions"
CHECKPOINT = f"/Volumes/{CATALOG}/bronze/checkpoints/paysim_transactions"

spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.bronze.checkpoints")

# COMMAND ----------

raw = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("header", "true")
    .schema(BRONZE_SCHEMA)
    .load(SOURCE)
    .withColumn("_source_file", F.col("_metadata.file_path"))
)

query = (
    add_bronze_metadata(raw, "batch")
    .writeStream.option("checkpointLocation", CHECKPOINT)
    .trigger(availableNow=True)
    .toTable(TARGET)
)
query.awaitTermination()

# COMMAND ----------

display(spark.sql(f"SELECT COUNT(*) AS row_count, COUNT(DISTINCT _source_file) AS files FROM {TARGET}"))