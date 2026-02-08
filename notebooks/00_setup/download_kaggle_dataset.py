# Databricks notebook source
# MAGIC %md
# MAGIC # Download Kaggle Dataset → Unity Catalog Volume
# MAGIC
# MAGIC **Project Titan — Phase 1, Day 1**
# MAGIC
# MAGIC Downloads the [Online Retail II (UCI)](https://www.kaggle.com/datasets/mashlyn/online-retail-ii-uci) dataset
# MAGIC from Kaggle and stores it in a Unity Catalog Volume for downstream processing.
# MAGIC
# MAGIC ### Prerequisites
# MAGIC 1. Create a Kaggle API token at https://www.kaggle.com/settings → "Create New Token"
# MAGIC 2. Store credentials in Databricks Secrets:
# MAGIC    ```
# MAGIC    databricks secrets create-scope kaggle
# MAGIC    databricks secrets put-secret kaggle username --string-value YOUR_USERNAME
# MAGIC    databricks secrets put-secret kaggle key --string-value YOUR_API_KEY
# MAGIC    ```
# MAGIC 3. Run this notebook on any cluster (single-node is fine).

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Configuration

# COMMAND ----------

# Unity Catalog targets
CATALOG = "retail_lakehouse"
SCHEMA = "landing"
VOLUME = "raw_data"

# Kaggle dataset
KAGGLE_DATASET = "mashlyn/online-retail-ii-uci"

# Volume path (where files will land)
VOLUME_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Create Unity Catalog objects (Catalog → Schema → Volume)

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
spark.sql(f"USE CATALOG {CATALOG}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")
spark.sql(f"USE SCHEMA {SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {VOLUME}")

print(f"Catalog:  {CATALOG}")
print(f"Schema:   {CATALOG}.{SCHEMA}")
print(f"Volume:   {VOLUME_PATH}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Install Kaggle CLI and configure credentials

# COMMAND ----------

# MAGIC %pip install kaggle --quiet
dbutils.library.restartPython()

# COMMAND ----------

import os
import subprocess
import glob

# Unity Catalog targets (re-declare after Python restart)
CATALOG = "retail_lakehouse"
SCHEMA = "landing"
VOLUME = "raw_data"
KAGGLE_DATASET = "mashlyn/online-retail-ii-uci"
VOLUME_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"

# Set Kaggle credentials from Databricks Secrets
os.environ["KAGGLE_USERNAME"] = dbutils.secrets.get(scope="kaggle", key="username")
os.environ["KAGGLE_KEY"] = dbutils.secrets.get(scope="kaggle", key="key")

print("Kaggle credentials configured from Databricks Secrets.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4: Download dataset to Unity Catalog Volume

# COMMAND ----------

# Download directly into the Volume
download_path = f"{VOLUME_PATH}/kaggle_download"
dbutils.fs.mkdirs(download_path)

# Use kaggle CLI to download — it respects KAGGLE_USERNAME and KAGGLE_KEY env vars
result = subprocess.run(
    [
        "kaggle", "datasets", "download",
        "-d", KAGGLE_DATASET,
        "-p", f"/dbfs{download_path}",
        "--unzip"
    ],
    capture_output=True,
    text=True
)

print("STDOUT:", result.stdout)
if result.returncode != 0:
    print("STDERR:", result.stderr)
    raise RuntimeError(f"Kaggle download failed: {result.stderr}")

print(f"\nDataset downloaded to {download_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5: List downloaded files and verify

# COMMAND ----------

files = dbutils.fs.ls(download_path)
print(f"Files in {download_path}:\n")
for f in files:
    size_mb = f.size / (1024 * 1024)
    print(f"  {f.name:40s} {size_mb:8.2f} MB")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6: Move files to Volume root and clean up download folder

# COMMAND ----------

# Move files from kaggle_download/ to the Volume root for cleaner access
for f in files:
    src = f.path
    dst = f"{VOLUME_PATH}/{f.name}"
    dbutils.fs.mv(src, dst)
    print(f"Moved: {f.name} → {VOLUME_PATH}/")

# Remove the empty download directory
dbutils.fs.rm(download_path, recurse=True)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 7: Preview the data

# COMMAND ----------

# List final files in the Volume
final_files = dbutils.fs.ls(VOLUME_PATH)
print(f"Files in {VOLUME_PATH}:\n")
for f in final_files:
    size_mb = f.size / (1024 * 1024)
    print(f"  {f.name:40s} {size_mb:8.2f} MB")

# COMMAND ----------

# Try to read and display a preview
# The dataset is an Excel file (.xlsx) with two sheets: Year 2009-2010 and Year 2010-2011
xlsx_files = [f for f in final_files if f.name.endswith(".xlsx")]
csv_files = [f for f in final_files if f.name.endswith(".csv")]

if xlsx_files:
    print(f"\nReading Excel file: {xlsx_files[0].name}")
    # Install openpyxl for Excel reading
    import subprocess
    subprocess.run(["pip", "install", "openpyxl", "--quiet"], capture_output=True)

    import pandas as pd
    xlsx_path = f"/dbfs{VOLUME_PATH}/{xlsx_files[0].name}"

    # Read both sheets
    for sheet_name in ["Year 2009-2010", "Year 2010-2011"]:
        try:
            df = pd.read_excel(xlsx_path, sheet_name=sheet_name)
            print(f"\n--- Sheet: {sheet_name} ---")
            print(f"Rows: {len(df):,}")
            print(f"Columns: {list(df.columns)}")
            print(f"\nFirst 5 rows:")
            print(df.head().to_string())
            print(f"\nData types:\n{df.dtypes}")
            print(f"\nNull counts:\n{df.isnull().sum()}")
        except Exception as e:
            print(f"Could not read sheet '{sheet_name}': {e}")

elif csv_files:
    print(f"\nReading CSV file: {csv_files[0].name}")
    df = spark.read.option("header", "true").option("inferSchema", "true") \
        .csv(f"{VOLUME_PATH}/{csv_files[0].name}")
    print(f"Rows: {df.count():,}")
    print(f"Columns: {df.columns}")
    df.show(5, truncate=False)
    df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 8: Convert Excel to CSV for Auto Loader compatibility

# COMMAND ----------

# Auto Loader works best with CSV/JSON/Parquet.
# Convert the Excel sheets to CSV files in the Volume.

if xlsx_files:
    import pandas as pd
    xlsx_path = f"/dbfs{VOLUME_PATH}/{xlsx_files[0].name}"

    for sheet_name in ["Year 2009-2010", "Year 2010-2011"]:
        try:
            df = pd.read_excel(xlsx_path, sheet_name=sheet_name)
            safe_name = sheet_name.replace(" ", "_").replace("-", "_").lower()
            csv_out = f"/dbfs{VOLUME_PATH}/{safe_name}.csv"
            df.to_csv(csv_out, index=False)
            rows = len(df)
            print(f"Converted '{sheet_name}' → {safe_name}.csv ({rows:,} rows)")
        except Exception as e:
            print(f"Error converting sheet '{sheet_name}': {e}")

    # Verify CSVs were created
    print("\nFinal Volume contents:")
    for f in dbutils.fs.ls(VOLUME_PATH):
        size_mb = f.size / (1024 * 1024)
        print(f"  {f.name:40s} {size_mb:8.2f} MB")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 9: Quick data profile for planning downstream DLT pipeline

# COMMAND ----------

# Read the combined data to understand what we're working with
csv_files_final = [f for f in dbutils.fs.ls(VOLUME_PATH) if f.name.endswith(".csv")]

if csv_files_final:
    all_dfs = []
    for f in csv_files_final:
        sdf = spark.read.option("header", "true").option("inferSchema", "true") \
            .csv(f"{VOLUME_PATH}/{f.name}")
        all_dfs.append(sdf)
        print(f"{f.name}: {sdf.count():,} rows")

    if len(all_dfs) == 2:
        combined = all_dfs[0].unionByName(all_dfs[1])
    else:
        combined = all_dfs[0]

    total_rows = combined.count()
    print(f"\n{'='*60}")
    print(f"TOTAL ROWS: {total_rows:,}")
    print(f"{'='*60}")

    print(f"\nSchema:")
    combined.printSchema()

    print(f"\nDistinct counts:")
    for col in combined.columns:
        distinct = combined.select(col).distinct().count()
        nulls = combined.filter(f"{col} IS NULL").count()
        print(f"  {col:20s}  distinct: {distinct:>8,}  nulls: {nulls:>8,}")

    print(f"\nSample invoices with cancellations (starting with 'C'):")
    combined.filter("Invoice LIKE 'C%'").show(5, truncate=False)

    print(f"\nCountry distribution (top 10):")
    combined.groupBy("Country").count().orderBy("count", ascending=False).show(10)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Done!
# MAGIC
# MAGIC **Dataset is now in Unity Catalog Volume:**
# MAGIC ```
# MAGIC /Volumes/retail_lakehouse/landing/raw_data/
# MAGIC ├── online_retail_II.xlsx      (original)
# MAGIC ├── year_2009_2010.csv         (converted)
# MAGIC └── year_2010_2011.csv         (converted)
# MAGIC ```
# MAGIC
# MAGIC **Next steps:**
# MAGIC 1. Set up Databricks Secrets for Kaggle credentials
# MAGIC 2. Run this notebook
# MAGIC 3. Create the Bronze layer with Auto Loader (`notebooks/01_bronze/`)
# MAGIC 4. Build the DLT pipeline (`src/dlt/`)
