# Databricks notebook source
# MAGIC %md
# MAGIC # 04 Stream ingest
# MAGIC Reads PaySim events from Event Hubs (Kafka endpoint) into the same bronze table as the batch
# MAGIC path, marked `_ingest_path = 'stream'`. The connection string comes from the Key Vault-backed
# MAGIC secret scope `kv-fraud`; it never appears in code. Each run processes all new events, then stops.

# COMMAND ----------

import os
import sys

sys.path.insert(0, os.path.abspath("../src"))

from pyspark.sql import functions as F
from transforms.bronze import BRONZE_SCHEMA, add_bronze_metadata

# COMMAND ----------

CATALOG = "fraud_dev"
NAMESPACE = "evhns-fraud-dev-neu-stpu"
HUB = "evh-transactions"
TARGET = f"{CATALOG}.bronze.paysim_transactions"
CHECKPOINT = f"/Volumes/{CATALOG}/bronze/checkpoints/paysim_stream"

connection_string = dbutils.secrets.get(scope="kv-fraud", key="evh-listen-connection-string")
jaas_config = (
    "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required "
    f'username="$ConnectionString" password="{connection_string}";'
)

# COMMAND ----------

events = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", f"{NAMESPACE}.servicebus.windows.net:9093")
    .option("subscribe", HUB)
    .option("kafka.security.protocol", "SASL_SSL")
    .option("kafka.sasl.mechanism", "PLAIN")
    .option("kafka.sasl.jaas.config", jaas_config)
    .option("startingOffsets", "earliest")
    .load()
)

parsed = (
    events.select(F.from_json(F.col("value").cast("string"), BRONZE_SCHEMA).alias("e"))
    .select("e.*")
    .withColumn("_source_file", F.lit(f"eventhub:{HUB}"))
)

query = (
    add_bronze_metadata(parsed, "stream")
    .writeStream.option("checkpointLocation", CHECKPOINT)
    .trigger(availableNow=True)
    .toTable(TARGET)
)
query.awaitTermination()

# COMMAND ----------

display(spark.sql(f"SELECT _ingest_path, COUNT(*) AS row_count FROM {TARGET} GROUP BY _ingest_path"))