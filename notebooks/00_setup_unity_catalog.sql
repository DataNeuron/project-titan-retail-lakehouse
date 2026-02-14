-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Unity Catalog Setup — Data Mesh Domain Catalogs
-- MAGIC
-- MAGIC **Project Titan — Phase 1**
-- MAGIC
-- MAGIC This notebook creates the full Unity Catalog structure for the retail lakehouse.
-- MAGIC It is **idempotent** — safe to run multiple times without side effects.
-- MAGIC
-- MAGIC ### What is Unity Catalog?
-- MAGIC Unity Catalog is Databricks' unified governance layer for data and AI assets.
-- MAGIC It provides a 3-level namespace: **catalog → schema → table/volume/model**.
-- MAGIC All access control, lineage tracking, and data discovery flow through Unity Catalog.
-- MAGIC
-- MAGIC ### Why 3 catalogs? (Data Mesh)
-- MAGIC We follow a **Data Mesh** architecture where each business domain owns its data
-- MAGIC as a product. Instead of one monolithic catalog, each domain gets its own catalog
-- MAGIC with independent governance, access grants, and quality rules:
-- MAGIC
-- MAGIC | Domain | Catalog | Owns |
-- MAGIC |--------|---------|------|
-- MAGIC | Sales | `retail_sales` | fact_sales, dim_time, revenue metrics |
-- MAGIC | Customer | `retail_customer` | dim_customer (SCD Type 2), segmentation, RFM |
-- MAGIC | Product | `retail_product` | dim_product, dim_geography, stock metrics |
-- MAGIC
-- MAGIC ### Why medallion architecture? (Bronze / Silver / Gold)
-- MAGIC Each catalog contains 3 schemas that represent data maturity stages:
-- MAGIC - **Bronze** — Raw ingestion. Data lands here as-is from the source (schema-on-read).
-- MAGIC - **Silver** — Cleaned data. Deduplication, null handling, type casting, validation.
-- MAGIC - **Gold** — Business logic. Star schema tables, aggregations, ready for analytics and ML.
-- MAGIC
-- MAGIC This layered approach isolates raw data from business logic, makes debugging easy
-- MAGIC (you can always go back to bronze), and lets downstream consumers trust gold tables.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. Sales Domain

-- COMMAND ----------

CREATE CATALOG IF NOT EXISTS retail_sales
COMMENT 'Sales domain — fact_sales, dim_time, revenue metrics';

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS retail_sales.bronze
COMMENT 'Raw ingested data from Kaggle CSV files';

CREATE SCHEMA IF NOT EXISTS retail_sales.silver
COMMENT 'Cleaned, deduplicated, type-cast sales data';

CREATE SCHEMA IF NOT EXISTS retail_sales.gold
COMMENT 'Star schema fact/dimension tables for sales analytics';

-- COMMAND ----------

-- Raw data volume for Kaggle CSV files.
-- Auto Loader will read from this volume to populate bronze tables.
CREATE VOLUME IF NOT EXISTS retail_sales.bronze.raw_data
COMMENT 'Kaggle Online Retail II CSV files for Auto Loader ingestion';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Customer Domain

-- COMMAND ----------

CREATE CATALOG IF NOT EXISTS retail_customer
COMMENT 'Customer domain — dim_customer (SCD Type 2), segmentation, RFM scores';

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS retail_customer.bronze
COMMENT 'Raw customer data extracted from transaction records';

CREATE SCHEMA IF NOT EXISTS retail_customer.silver
COMMENT 'Cleaned customer profiles with deduplication';

CREATE SCHEMA IF NOT EXISTS retail_customer.gold
COMMENT 'SCD Type 2 customer dimension and RFM segmentation tables';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. Product Domain

-- COMMAND ----------

CREATE CATALOG IF NOT EXISTS retail_product
COMMENT 'Product domain — dim_product, dim_geography, stock metrics';

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS retail_product.bronze
COMMENT 'Raw product and geography data from transaction records';

CREATE SCHEMA IF NOT EXISTS retail_product.silver
COMMENT 'Cleaned product catalog with standardized descriptions';

CREATE SCHEMA IF NOT EXISTS retail_product.gold
COMMENT 'Product dimension, geography dimension, and stock metric tables';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. Verify Structure

-- COMMAND ----------

SHOW SCHEMAS IN retail_sales;

-- COMMAND ----------

SHOW SCHEMAS IN retail_customer;

-- COMMAND ----------

SHOW SCHEMAS IN retail_product;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Done!
-- MAGIC
-- MAGIC **Unity Catalog structure created:**
-- MAGIC ```
-- MAGIC retail_sales/              ← Sales domain
-- MAGIC   ├── bronze/
-- MAGIC   │   └── raw_data (Volume) ← Kaggle CSV files land here
-- MAGIC   ├── silver/
-- MAGIC   └── gold/
-- MAGIC
-- MAGIC retail_customer/           ← Customer domain
-- MAGIC   ├── bronze/
-- MAGIC   ├── silver/
-- MAGIC   └── gold/
-- MAGIC
-- MAGIC retail_product/            ← Product domain
-- MAGIC   ├── bronze/
-- MAGIC   ├── silver/
-- MAGIC   └── gold/
-- MAGIC ```
-- MAGIC
-- MAGIC **Next:** Download Kaggle dataset (`notebooks/00_setup/download_kaggle_dataset.py`)
-- MAGIC or run Auto Loader ingestion (`notebooks/01_bronze/`)
