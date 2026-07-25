-- Databricks notebook source
-- MAGIC
-- MAGIC %md
-- MAGIC # 06_sql_queries.sql — 2 DDL + 2 DML + 2 DQL

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## DDL (2)

-- COMMAND ----------

-- DDL 1
ALTER TABLE lakehouse_task.silver.drivers
ADD COLUMN experience_bracket STRING;

-- COMMAND ----------

-- DDL 2
CREATE OR REPLACE VIEW lakehouse_task.gold.vw_driver_leaderboard AS
SELECT name, car_number, rating, experience
FROM lakehouse_task.silver.drivers
ORDER BY rating DESC;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## DML (2)

-- COMMAND ----------

-- DML 1
UPDATE lakehouse_task.silver.drivers
SET experience_bracket =
  CASE
    WHEN experience < 5  THEN '0-4 years'
    WHEN experience < 15 THEN '5-14 years'
    ELSE '15+ years'
  END;

-- COMMAND ----------

-- DML 2 - MERGE
MERGE INTO lakehouse_task.silver.drivers AS target
USING (
  SELECT 'manual-0001' AS id, 'Jane Doe' AS name, 'XX-1234' AS car_number,
         12 AS experience, 4.8 AS rating, '+1-555-0100' AS phone,
         current_timestamp() AS ingestion_ts, '5-14 years' AS experience_bracket
) AS source
ON target.id = source.id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## DQL (2)

-- COMMAND ----------

-- DQL 1
SELECT *
FROM (
  SELECT
    name, experience_bracket, rating,
    RANK() OVER (PARTITION BY experience_bracket ORDER BY rating DESC) AS rnk
  FROM lakehouse_task.silver.drivers
)
WHERE rnk <= 5;

-- COMMAND ----------

-- DQL 2: join Silver & Gold
SELECT
  d.name,
  d.rating,
  m.ingestion_date,
  m.avg_rating AS daily_avg_rating
FROM lakehouse_task.silver.drivers d
JOIN lakehouse_task.gold.driver_daily_metrics m
  ON to_date(d.ingestion_ts) = m.ingestion_date
ORDER BY m.ingestion_date DESC;
