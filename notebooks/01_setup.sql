-- Databricks notebook source
CREATE CATALOG IF NOT EXISTS lakehouse_task;

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS lakehouse_task.bronze;

CREATE SCHEMA IF NOT EXISTS lakehouse_task.silver;

CREATE SCHEMA IF NOT EXISTS lakehouse_task.gold;

-- COMMAND ----------

CREATE VOLUME IF NOT EXISTS lakehouse_task.bronze.checkpoints;

-- COMMAND ----------

GRANT USE CATALOG ON CATALOG lakehouse_task TO `innowise`;
GRANT USE SCHEMA ON SCHEMA lakehouse_task.bronze TO `innowise`;
GRANT USE SCHEMA ON SCHEMA lakehouse_task.silver TO `innowise`;
GRANT USE SCHEMA ON SCHEMA lakehouse_task.gold TO `innowise`;

GRANT SELECT ON SCHEMA lakehouse_task.bronze TO `innowise`;
GRANT SELECT ON SCHEMA lakehouse_task.silver TO `innowise`;
GRANT SELECT ON SCHEMA lakehouse_task.gold TO `innowise`;

-- COMMAND ----------

SHOW GRANTS `innowise` ON CATALOG lakehouse_task;
