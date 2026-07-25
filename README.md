# Databricks Streaming Lakehouse Platform

A Streaming Lakehouse implementation on Databricks following the Medallion Architecture (Bronze -> Silver -> Gold). The project features real-time data ingestion using PySpark Structured Streaming, fault tolerance via streaming checkpoints, schema evolution, Unity Catalog access control, and Delta Lake performance optimization techniques.

---

## Architecture & Medallion Pipeline

```
[ Synthetic Data Generator (Faker) ]
                 │
                 ▼ (Spark Structured Streaming)
┌─────────────────────────────────────────────────────────────┐
│ Bronze Layer (Raw Storage)                                  │
│   └── Ingests raw streaming events with Checkpointing       │
└──────────────────────────────┬──────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────┐
│ Silver Layer (Cleansed & Enriched)                          │
│   ├─ Schema Evolution                                       │
│   └─ Structured transformations & data quality rules        │
└──────────────────────────────┬──────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────┐
│ Gold Layer (Aggregated Marts)                               │
│   ├─ Business aggregations & analytical serving models      │
│   └── Delta Lake Optimization (Z-Ordering & Liquid Cluster) │
└──────────────────────────────┴──────────────────────────────┘
```

---

## Technical Features

* **Real-Time Data Ingestion:** Generates synthetic streaming records using Python `Faker` and ingests them into Delta tables via Spark Structured Streaming.
* **Fault Tolerance:** Configured Delta Lake `checkpointLocation` paths for stateful streaming recovery.
* **Schema Evolution:** Demonstrates schema updates (dynamic addition of `phone` field) during active streaming ingestion.
* **Delta Lake Time Travel & Recovery:** Features historical record inspection (`VERSION AS OF` / `TIMESTAMP AS OF`) and table rollback via `RESTORE TABLE`.
* **Performance Tuning:**
  * **Compaction & Z-Ordering:** Compacts small files and optimizes data layout on high-cardinality columns.
  * **Liquid Clustering:** Configures flexible `CLUSTER BY` keys for query execution optimization.
* **Governance & Security (Unity Catalog):** Implements Role-Based Access Control (RBAC) granting read-only permissions (`SELECT`, `USAGE`) to group `innowise` while restricting write operations (`INSERT`, `UPDATE`, `DELETE`).

---

## Project & Notebook Structure

```text
.
├── notebooks/
│   ├── 01_setup_and_ingestion.py   # Cluster setup, Faker streaming generator, checkpoints
│   ├── 02_schema_evolution.py      # Delta schema merge & dynamic column ingestion
│   ├── 03_time_travel.py           # Time Travel queries & RESTORE commands
│   ├── 04_optimizations.py         # OPTIMIZE, Z-Order, and Liquid Clustering
│   └── 05_governance_and_sql.py    # Unity Catalog GRANTs/DENYs, DDL, DML, DQL scripts
└── README.md
```

---

## SQL Queries Summary

The project includes documented SQL operations in Databricks notebooks:
* **DDL:** Table creation with Liquid Clustering (`CLUSTER BY`) and Delta schema definitions.
* **DML:** Streaming upserts (`MERGE INTO`) and historical table restoration (`RESTORE`).
* **DQL:** Time Travel queries and Gold-layer business aggregations.
