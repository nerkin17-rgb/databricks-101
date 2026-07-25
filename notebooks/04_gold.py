# Databricks notebook source
# MAGIC %md
# MAGIC # 04_gold

# COMMAND ----------

from pyspark.sql import functions as F

CATALOG = "lakehouse_task"
SILVER_TABLE = f"{CATALOG}.silver.drivers"

silver_df = spark.table(SILVER_TABLE)

# COMMAND ----------

# MAGIC %md
# MAGIC ## gold.driver_summary_by_experience
# MAGIC Средний рейтинг и количество водителей по группам опыта.

# COMMAND ----------

summary_df = (
    silver_df
    .withColumn(
        "experience_bracket",
        F.when(F.col("experience") < 5, "0-4 years")
         .when(F.col("experience") < 15, "5-14 years")
         .otherwise("15+ years")
    )
    .groupBy("experience_bracket")
    .agg(
        F.count("*").alias("driver_count"),
        F.round(F.avg("rating"), 2).alias("avg_rating")
    )
)

(summary_df.write.format("delta").mode("overwrite")
    .saveAsTable(f"{CATALOG}.gold.driver_summary_by_experience"))

display(summary_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## gold.top_rated_drivers
# MAGIC Топ-10 водителей по рейтингу.

# COMMAND ----------

top_drivers_df = (
    silver_df
    .orderBy(F.col("rating").desc())
    .limit(10)
    .select("id", "name", "car_number", "rating", "experience")
)

(top_drivers_df.write.format("delta").mode("overwrite")
    .saveAsTable(f"{CATALOG}.gold.top_rated_drivers"))

display(top_drivers_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## gold.driver_daily_metrics
# MAGIC Объём загрузки и средний рейтинг в разрезе дня загрузки (ingestion_ts).

# COMMAND ----------

daily_df = (
    silver_df
    .withColumn("ingestion_date", F.to_date("ingestion_ts"))
    .groupBy("ingestion_date")
    .agg(
        F.count("*").alias("drivers_ingested"),
        F.round(F.avg("rating"), 2).alias("avg_rating")
    )
    .orderBy("ingestion_date")
)

(daily_df.write.format("delta").mode("overwrite")
    .saveAsTable(f"{CATALOG}.gold.driver_daily_metrics"))

display(daily_df)
