-- Databricks notebook source
DESCRIBE HISTORY lakehouse_task.bronze.drivers;

-- COMMAND ----------

SELECT * FROM lakehouse_task.bronze.drivers TIMESTAMP AS OF current_timestamp() - INTERVAL 1 DAY LIMIT 20;

-- COMMAND ----------

SELECT * FROM lakehouse_task.bronze.drivers TIMESTAMP AS OF '2026-06-27T19:28:10.000+00:00' LIMIT 20;

-- COMMAND ----------

SELECT * FROM lakehouse_task.bronze.drivers VERSION AS OF 0 LIMIT 20;

-- COMMAND ----------

RESTORE TABLE lakehouse_task.bronze.drivers TO VERSION AS OF 0 LIMIT 20;

-- COMMAND ----------

DESCRIBE HISTORY lakehouse_task.bronze.drivers;
