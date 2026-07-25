# Databricks notebook source
from pyspark.sql import functions as F

CATALOG = "lakehouse_task"
BRONZE_TABLE = f"{CATALOG}.bronze.drivers"
SILVER_TABLE = f"{CATALOG}.silver.drivers"
REJECTED_TABLE = f"{CATALOG}.silver.drivers_rejected"

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER_TABLE} (
  id STRING,
  name STRING,
  car_number STRING,
  experience BIGINT,
  rating DOUBLE,
  phone STRING,
  ingestion_ts TIMESTAMP
)
CLUSTER BY (experience)
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {REJECTED_TABLE} (
  id STRING,
  name STRING,
  car_number STRING,
  experience BIGINT,
  rating DOUBLE,
  phone STRING,
  ingestion_ts TIMESTAMP,
  reject_reason STRING
)
""")

# COMMAND ----------

bronze_df = spark.table(BRONZE_TABLE).dropDuplicates(["id"])

valid_condition = (
    F.col("rating").between(1.0, 5.0)
    & (F.col("experience") >= 0)
    & F.col("name").isNotNull()
    & F.col("car_number").isNotNull()
)

valid_df = bronze_df.filter(valid_condition).select(
    "id", "name", "car_number", "experience", "rating", "phone", "ingestion_ts"
)

rejected_df = (
    bronze_df.filter(~valid_condition)
    .select("id", "name", "car_number", "experience", "rating", "phone", "ingestion_ts")
    .withColumn("reject_reason", F.lit("failed_validation"))
)

(valid_df.write.format("delta").mode("overwrite")
    .option("mergeSchema", "true")
    .saveAsTable(SILVER_TABLE))

(rejected_df.write.format("delta").mode("overwrite")
    .option("mergeSchema", "true")
    .saveAsTable(REJECTED_TABLE))

display(spark.table(SILVER_TABLE))

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE lakehouse_task.bronze.drivers ZORDER BY (car_number);

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE lakehouse_task.silver.drivers;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY lakehouse_task.silver.drivers;
