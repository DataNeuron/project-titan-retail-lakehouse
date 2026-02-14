# Databricks notebook source
# MAGIC %md
# MAGIC # Setup Data Mesh Domain Catalogs
# MAGIC
# MAGIC **Project Titan — Phase 1**
# MAGIC
# MAGIC Creates the Unity Catalog structure for the 3-domain Data Mesh:
# MAGIC - **sales** domain: fact_sales, dim_time, revenue metrics
# MAGIC - **customer** domain: dim_customer (SCD Type 2), segmentation, RFM
# MAGIC - **product** domain: dim_product, dim_geography, stock metrics
# MAGIC
# MAGIC Each domain gets its own catalog with bronze/silver/gold schemas.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Domain Configuration

# COMMAND ----------

# Landing catalog (shared ingestion area)
LANDING_CATALOG = "retail_lakehouse"

# Data Mesh domains — each gets its own catalog
DOMAINS = {
    "sales": {
        "catalog": "retail_sales",
        "description": "Sales domain — fact_sales, dim_time, revenue metrics",
        "schemas": ["bronze", "silver", "gold"],
    },
    "customer": {
        "catalog": "retail_customer",
        "description": "Customer domain — dim_customer (SCD2), segmentation, RFM",
        "schemas": ["bronze", "silver", "gold"],
    },
    "product": {
        "catalog": "retail_product",
        "description": "Product domain — dim_product, dim_geography, stock metrics",
        "schemas": ["bronze", "silver", "gold"],
    },
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Catalogs and Schemas

# COMMAND ----------

for domain_name, config in DOMAINS.items():
    catalog = config["catalog"]
    desc = config["description"]

    print(f"\n{'='*60}")
    print(f"Domain: {domain_name}")
    print(f"{'='*60}")

    # Create catalog
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog} COMMENT '{desc}'")
    print(f"  Catalog: {catalog}")

    # Create medallion schemas
    for schema in config["schemas"]:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
        print(f"  Schema:  {catalog}.{schema}")

    # Create a volume for each domain's raw data (in bronze)
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.bronze.raw_files")
    print(f"  Volume:  {catalog}.bronze.raw_files")

print(f"\n{'='*60}")
print("All domain catalogs created.")
print(f"{'='*60}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify Structure

# COMMAND ----------

print("Unity Catalog Structure:\n")

for domain_name, config in DOMAINS.items():
    catalog = config["catalog"]
    print(f"  {catalog}/")
    schemas = spark.sql(f"SHOW SCHEMAS IN {catalog}").collect()
    for row in schemas:
        schema_name = row["databaseName"]
        if schema_name not in ("default", "information_schema"):
            print(f"    ├── {schema_name}/")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Done!
# MAGIC
# MAGIC **Unity Catalog structure:**
# MAGIC ```
# MAGIC retail_lakehouse/           ← Landing (shared ingestion)
# MAGIC   └── landing/raw_data/     ← Kaggle CSV files
# MAGIC
# MAGIC retail_sales/               ← Sales domain
# MAGIC   ├── bronze/
# MAGIC   ├── silver/
# MAGIC   └── gold/
# MAGIC
# MAGIC retail_customer/            ← Customer domain
# MAGIC   ├── bronze/
# MAGIC   ├── silver/
# MAGIC   └── gold/
# MAGIC
# MAGIC retail_product/             ← Product domain
# MAGIC   ├── bronze/
# MAGIC   ├── silver/
# MAGIC   └── gold/
# MAGIC ```
# MAGIC
# MAGIC **Next:** Run Auto Loader ingestion (`notebooks/01_bronze/`)
