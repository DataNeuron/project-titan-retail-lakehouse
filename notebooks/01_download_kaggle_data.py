# Databricks notebook source
# MAGIC %md
# MAGIC # Download Kaggle Dataset → Bronze Volume
# MAGIC
# MAGIC **Project Titan — Phase 1**
# MAGIC
# MAGIC Downloads the [Online Retail II (UCI)](https://www.kaggle.com/datasets/mashlyn/online-retail-ii-uci)
# MAGIC dataset from Kaggle, converts Excel → CSV, and stores it in the bronze Volume
# MAGIC at `/Volumes/retail_sales/bronze/raw_data/`.
# MAGIC
# MAGIC **Prerequisite:** Run `notebooks/00_setup_unity_catalog.sql` first to create the catalog/schema/volume.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Install kaggle package

# COMMAND ----------

# MAGIC %pip install kaggle openpyxl --quiet

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Set Kaggle credentials
# MAGIC
# MAGIC Hardcoded for quick iteration. Move to Databricks Secrets before sharing or committing:
# MAGIC ```bash
# MAGIC databricks secrets create-scope kaggle
# MAGIC databricks secrets put-secret kaggle username --string-value YOUR_USERNAME
# MAGIC databricks secrets put-secret kaggle key --string-value YOUR_API_KEY
# MAGIC ```
# MAGIC Then replace the two lines below with:
# MAGIC ```python
# MAGIC os.environ["KAGGLE_USERNAME"] = dbutils.secrets.get(scope="kaggle", key="username")
# MAGIC os.environ["KAGGLE_KEY"] = dbutils.secrets.get(scope="kaggle", key="key")
# MAGIC ```

# COMMAND ----------

import os

# TODO: Replace with Databricks Secrets before committing to git
os.environ["KAGGLE_USERNAME"] = "shanmukhaa"
os.environ["KAGGLE_KEY"] = "PASTE_YOUR_KAGGLE_API_KEY_HERE"

KAGGLE_DATASET = "mashlyn/online-retail-ii-uci"
VOLUME_PATH = "/Volumes/retail_sales/bronze/raw_data"

print(f"Kaggle user: {os.environ['KAGGLE_USERNAME']}")
print(f"Target:      {VOLUME_PATH}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Download dataset to /tmp
# MAGIC
# MAGIC Download to the driver's local `/tmp` first (fast), then move to the Volume.

# COMMAND ----------

import subprocess

subprocess.run(
    ["kaggle", "datasets", "download", "-d", KAGGLE_DATASET, "-p", "/tmp/kaggle", "--unzip"],
    check=True,
)

# Show what was downloaded
for f in os.listdir("/tmp/kaggle"):
    size_mb = os.path.getsize(f"/tmp/kaggle/{f}") / (1024 * 1024)
    print(f"  {f:40s} {size_mb:.2f} MB")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4: Convert Excel to CSV
# MAGIC
# MAGIC The dataset is a single `.xlsx` file with two sheets:
# MAGIC - "Year 2009-2010" (~525K rows)
# MAGIC - "Year 2010-2011" (~541K rows)
# MAGIC
# MAGIC Auto Loader doesn't read Excel natively, so we convert to CSV here.

# COMMAND ----------

import pandas as pd

xlsx_file = "/tmp/kaggle/online_retail_II.xlsx"

for sheet_name in ["Year 2009-2010", "Year 2010-2011"]:
    df = pd.read_excel(xlsx_file, sheet_name=sheet_name)
    safe_name = sheet_name.replace(" ", "_").replace("-", "_").lower()
    csv_path = f"/tmp/kaggle/{safe_name}.csv"
    df.to_csv(csv_path, index=False)
    print(f"  {sheet_name} → {safe_name}.csv ({len(df):,} rows)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5: Move CSVs to Unity Catalog Volume
# MAGIC
# MAGIC Copy the converted CSVs from `/tmp` into the bronze Volume.
# MAGIC The Volume path `/Volumes/retail_sales/bronze/raw_data/` is a Unity Catalog
# MAGIC managed location — access is governed by catalog grants, and lineage is tracked
# MAGIC automatically.

# COMMAND ----------

import shutil
import glob

csv_files = glob.glob("/tmp/kaggle/*.csv")

for src in csv_files:
    filename = os.path.basename(src)
    dst = f"/Volumes/retail_sales/bronze/raw_data/{filename}"
    shutil.copy2(src, dst)
    size_mb = os.path.getsize(dst) / (1024 * 1024)
    print(f"  {filename:40s} {size_mb:.2f} MB → {VOLUME_PATH}/")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6: Verify and preview data

# COMMAND ----------

# List files in the Volume
print(f"Files in {VOLUME_PATH}:\n")
for f in dbutils.fs.ls(VOLUME_PATH):
    size_mb = f.size / (1024 * 1024)
    print(f"  {f.name:40s} {size_mb:.2f} MB")

# COMMAND ----------

# Read both CSVs and combine
df_2009 = spark.read.option("header", "true").option("inferSchema", "true").csv(f"{VOLUME_PATH}/year_2009_2010.csv")
df_2010 = spark.read.option("header", "true").option("inferSchema", "true").csv(f"{VOLUME_PATH}/year_2010_2011.csv")
combined = df_2009.unionByName(df_2010)

print(f"year_2009_2010.csv:  {df_2009.count():>10,} rows")
print(f"year_2010_2011.csv:  {df_2010.count():>10,} rows")
print(f"{'─' * 42}")
print(f"Total:               {combined.count():>10,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Schema

# COMMAND ----------

combined.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ### First 10 rows

# COMMAND ----------

combined.show(10, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Done!
# MAGIC
# MAGIC **Files in bronze Volume:**
# MAGIC ```
# MAGIC /Volumes/retail_sales/bronze/raw_data/
# MAGIC ├── year_2009_2010.csv   (~525K rows)
# MAGIC └── year_2010_2011.csv   (~541K rows)
# MAGIC ```
# MAGIC
# MAGIC **Next:** Build bronze Delta tables with Auto Loader (`notebooks/01_bronze/`)
