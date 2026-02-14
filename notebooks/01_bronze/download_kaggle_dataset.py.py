# Databricks notebook source
# Databricks notebook source
# MAGIC %md
# MAGIC # Project Titan - Day 1: Download Kaggle Dataset

# COMMAND ----------

CATALOG = "retail_lakehouse"
SCHEMA = "landing"
VOLUME = "raw_data"
VOLUME_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"
KAGGLE_DATASET = "mashlyn/online-retail-ii-uci"

print(f"Catalog: {CATALOG}")
print(f"Schema:  {CATALOG}.{SCHEMA}")
print(f"Volume:  {VOLUME_PATH}")

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.{VOLUME}")
print("✅ Unity Catalog structure created")

# COMMAND ----------

%pip install kaggle -q
dbutils.library.restartPython()

# COMMAND ----------

import os
os.environ['KAGGLE_USERNAME'] = 'shanmukhaa'
os.environ['KAGGLE_KEY'] = 'KGAT_592132eb8cfbb29cd38'
print("✅ Kaggle credentials set")

# COMMAND ----------

import subprocess
result = subprocess.run(
    ['kaggle', 'datasets', 'download', '-d', 'mashlyn/online-retail-ii-uci', '-p', '/tmp', '--unzip'],
    capture_output=True,
    text=True
)
print(result.stdout)
if result.returncode != 0:
    print("ERROR:", result.stderr)
    raise Exception("Download failed")
print("✅ Download successful")

# COMMAND ----------

import pandas as pd

CATALOG = "retail_lakehouse"
SCHEMA = "landing"

csv_file = 'online_retail_II.csv'
tmp_csv_path = f'/tmp/{csv_file}'

print(f"📂 Reading: {csv_file}")

df_pandas = pd.read_csv(tmp_csv_path)
print(f"✅ Loaded {len(df_pandas):,} rows with pandas")

df = spark.createDataFrame(df_pandas)
print(f"✅ Converted to Spark DataFrame")

df.printSchema()

# COMMAND ----------

from pyspark.sql.functions import col

column_mapping = {
    'Customer ID': 'customer_id',
    'Invoice': 'invoice',
    'StockCode': 'stock_code',
    'Description': 'description',
    'Quantity': 'quantity',
    'InvoiceDate': 'invoice_date',
    'Price': 'price',
    'Country': 'country'
}

for old_name, new_name in column_mapping.items():
    df = df.withColumnRenamed(old_name, new_name)

print("✅ Column names cleaned")
df.printSchema()
df.show(5, truncate=False)

# COMMAND ----------

table_name = f"{CATALOG}.{SCHEMA}.bronze_retail_raw"
df.write.format('delta').mode('overwrite').saveAsTable(table_name)
print(f"✅ Saved as Delta table: {table_name}")
print(f"✅ Rows: {spark.table(table_name).count():,}")

# COMMAND ----------

df_verify = spark.table(table_name)
print(f"✅ Table: {table_name}")
print(f"✅ Rows: {df_verify.count():,}")
print(f"✅ Columns: {len(df_verify.columns)}")
df_verify.printSchema()
df_verify.show(10, truncate=False)
print("\n🎉 DAY 1 COMPLETE - Bronze table created!")