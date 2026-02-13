# Databricks notebook source
# MAGIC %sql
# MAGIC -- Databricks notebook source
# MAGIC -- MAGIC %md
# MAGIC -- MAGIC # Unity Catalog Setup — Data Mesh Domain Catalogs
# MAGIC -- MAGIC
# MAGIC -- MAGIC **Project Titan — Phase 1**
# MAGIC -- MAGIC
# MAGIC -- MAGIC This notebook creates the full Unity Catalog structure for the retail lakehouse.
# MAGIC -- MAGIC It is **idempotent** — safe to run multiple times without side effects.
# MAGIC -- MAGIC
# MAGIC -- MAGIC ### What is Unity Catalog?
# MAGIC -- MAGIC Unity Catalog is Databricks' unified governance layer for data and AI assets.
# MAGIC -- MAGIC It provides a 3-level namespace: **catalog → schema → table/volume/model**.
# MAGIC -- MAGIC All access control, lineage tracking, and data discovery flow through Unity Catalog.
# MAGIC -- MAGIC
# MAGIC -- MAGIC ### Why 3 catalogs? (Data Mesh)
# MAGIC -- MAGIC We follow a **Data Mesh** architecture where each business domain owns its data
# MAGIC -- MAGIC as a product. Instead of one monolithic catalog, each domain gets its own catalog
# MAGIC -- MAGIC with independent governance, access grants, and quality rules:
# MAGIC -- MAGIC
# MAGIC -- MAGIC | Domain | Catalog | Owns |
# MAGIC -- MAGIC |--------|---------|------|
# MAGIC -- MAGIC | Sales | `retail_sales` | fact_sales, dim_time, revenue metrics |
# MAGIC -- MAGIC | Customer | `retail_customer` | dim_customer (SCD Type 2), segmentation, RFM |
# MAGIC -- MAGIC | Product | `retail_product` | dim_product, dim_geography, stock metrics |
# MAGIC -- MAGIC
# MAGIC -- MAGIC ### Why medallion architecture? (Bronze / Silver / Gold)
# MAGIC -- MAGIC Each catalog contains 3 schemas that represent data maturity stages:
# MAGIC -- MAGIC - **Bronze** — Raw ingestion. Data lands here as-is from the source (schema-on-read).
# MAGIC -- MAGIC - **Silver** — Cleaned data. Deduplication, null handling, type casting, validation.
# MAGIC -- MAGIC - **Gold** — Business logic. Star schema tables, aggregations, ready for analytics and ML.
# MAGIC -- MAGIC
# MAGIC -- MAGIC This layered approach isolates raw data from business logic, makes debugging easy
# MAGIC -- MAGIC (you can always go back to bronze), and lets downstream consumers trust gold tables.
# MAGIC
# MAGIC -- COMMAND ----------
# MAGIC
# MAGIC -- MAGIC %md
# MAGIC -- MAGIC ## 1. Sales Domain
# MAGIC
# MAGIC -- COMMAND ----------
# MAGIC
# MAGIC CREATE CATALOG IF NOT EXISTS retail_sales
# MAGIC COMMENT 'Sales domain — fact_sales, dim_time, revenue metrics';
# MAGIC
# MAGIC -- COMMAND ----------
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS retail_sales.bronze
# MAGIC COMMENT 'Raw ingested data from Kaggle CSV files';
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS retail_sales.silver
# MAGIC COMMENT 'Cleaned, deduplicated, type-cast sales data';
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS retail_sales.gold
# MAGIC COMMENT 'Star schema fact/dimension tables for sales analytics';
# MAGIC
# MAGIC -- COMMAND ----------
# MAGIC
# MAGIC -- Raw data volume for Kaggle CSV files.
# MAGIC -- Auto Loader will read from this volume to populate bronze tables.
# MAGIC CREATE VOLUME IF NOT EXISTS retail_sales.bronze.raw_data
# MAGIC COMMENT 'Kaggle Online Retail II CSV files for Auto Loader ingestion';
# MAGIC
# MAGIC -- COMMAND ----------
# MAGIC
# MAGIC -- MAGIC %md
# MAGIC -- MAGIC ## 2. Customer Domain
# MAGIC
# MAGIC -- COMMAND ----------
# MAGIC
# MAGIC CREATE CATALOG IF NOT EXISTS retail_customer
# MAGIC COMMENT 'Customer domain — dim_customer (SCD Type 2), segmentation, RFM scores';
# MAGIC
# MAGIC -- COMMAND ----------
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS retail_customer.bronze
# MAGIC COMMENT 'Raw customer data extracted from transaction records';
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS retail_customer.silver
# MAGIC COMMENT 'Cleaned customer profiles with deduplication';
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS retail_customer.gold
# MAGIC COMMENT 'SCD Type 2 customer dimension and RFM segmentation tables';
# MAGIC
# MAGIC -- COMMAND ----------
# MAGIC
# MAGIC -- MAGIC %md
# MAGIC -- MAGIC ## 3. Product Domain
# MAGIC
# MAGIC -- COMMAND ----------
# MAGIC
# MAGIC CREATE CATALOG IF NOT EXISTS retail_product
# MAGIC COMMENT 'Product domain — dim_product, dim_geography, stock metrics';
# MAGIC
# MAGIC -- COMMAND ----------
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS retail_product.bronze
# MAGIC COMMENT 'Raw product and geography data from transaction records';
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS retail_product.silver
# MAGIC COMMENT 'Cleaned product catalog with standardized descriptions';
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS retail_product.gold
# MAGIC COMMENT 'Product dimension, geography dimension, and stock metric tables';
# MAGIC
# MAGIC -- COMMAND ----------
# MAGIC
# MAGIC -- MAGIC %md
# MAGIC -- MAGIC ## 4. Verify Structure
# MAGIC
# MAGIC -- COMMAND ----------
# MAGIC
# MAGIC SHOW SCHEMAS IN retail_sales;
# MAGIC
# MAGIC -- COMMAND ----------
# MAGIC
# MAGIC SHOW SCHEMAS IN retail_customer;
# MAGIC
# MAGIC -- COMMAND ----------
# MAGIC
# MAGIC SHOW SCHEMAS IN retail_product;
# MAGIC
# MAGIC -- COMMAND ----------
# MAGIC
# MAGIC -- MAGIC %md
# MAGIC -- MAGIC ## Done!
# MAGIC -- MAGIC
# MAGIC -- MAGIC **Unity Catalog structure created:**
# MAGIC -- MAGIC ```
# MAGIC -- MAGIC retail_sales/              ← Sales domain
# MAGIC -- MAGIC   ├── bronze/
# MAGIC -- MAGIC   │   └── raw_data (Volume) ← Kaggle CSV files land here
# MAGIC -- MAGIC   ├── silver/
# MAGIC -- MAGIC   └── gold/
# MAGIC -- MAGIC
# MAGIC -- MAGIC retail_customer/           ← Customer domain
# MAGIC -- MAGIC   ├── bronze/
# MAGIC -- MAGIC   ├── silver/
# MAGIC -- MAGIC   └── gold/
# MAGIC -- MAGIC
# MAGIC -- MAGIC retail_product/            ← Product domain
# MAGIC -- MAGIC   ├── bronze/
# MAGIC -- MAGIC   ├── silver/
# MAGIC -- MAGIC   └── gold/
# MAGIC -- MAGIC ```
# MAGIC -- MAGIC
# MAGIC -- MAGIC **Next:** Download Kaggle dataset (`notebooks/00_setup/download_kaggle_dataset.py`)
# MAGIC -- MAGIC or run Auto Loader ingestion (`notebooks/01_bronze/`)
# MAGIC