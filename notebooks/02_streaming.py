# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %pip install faker --quiet

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

from pyspark.sql import functions as F
from faker import Faker
import random

CATALOG = "lakehouse_task"
BRONZE_TABLE = f"{CATALOG}.bronze.drivers"
CHECKPOINT_PATH = f"/Volumes/{CATALOG}/bronze/checkpoints/drivers"

fake = Faker()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Schema 1: id, name, car_number, experience, rating

# COMMAND ----------

def generate_driver_row():
    return {
        "id": fake.uuid4(),
        "name": fake.name(),
        "car_number": fake.license_plate(),
        "experience": random.randint(0, 35),
        "rating": round(random.uniform(1.0, 5.0), 2),
    }

def write_drivers_batch(batch_df, batch_id):
    n_rows = batch_df.count()
    if n_rows == 0:
        return
    records = [generate_driver_row() for _ in range(n_rows)]
    out_df = (
        spark.createDataFrame(records)
        .withColumn("ingestion_ts", F.current_timestamp())
        .withColumn("batch_id", F.lit(batch_id))
    )
    (out_df.write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .saveAsTable(BRONZE_TABLE))

import time
query = (
    spark.readStream
        .format("rate")
        .option("rowsPerSecond", 1)
        .load()
        .writeStream
        .foreachBatch(write_drivers_batch)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .trigger(availableNow=True)
        .start()
)
#time.sleep(30)
query.stop()

display(spark.table(BRONZE_TABLE))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Schema 2: +'phone'

# COMMAND ----------

def generate_driver_row_v2():
    row = generate_driver_row()
    row["phone"] = fake.phone_number()
    return row

def write_drivers_batch_v2(batch_df, batch_id):
    n_rows = batch_df.count()
    if n_rows == 0:
        return
    records = [generate_driver_row_v2() for _ in range(n_rows)]
    out_df = (
        spark.createDataFrame(records)
        .withColumn("ingestion_ts", F.current_timestamp())
        .withColumn("batch_id", F.lit(batch_id))
    )
    (out_df.write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .saveAsTable(BRONZE_TABLE))

import time
query_v2 = (
    spark.readStream
        .format("rate")
        .option("rowsPerSecond", 1)
        .load()
        .writeStream
        .foreachBatch(write_drivers_batch_v2)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .trigger(availableNow=True)
        .start()
)
time.sleep(30)
query_v2.stop()

# COMMAND ----------

display(spark.table(BRONZE_TABLE).orderBy(F.col("ingestion_ts").desc()))

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE EXTENDED lakehouse_task.bronze.drivers;
