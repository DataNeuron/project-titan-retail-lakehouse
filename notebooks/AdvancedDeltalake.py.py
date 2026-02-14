# Databricks notebook source
# Databricks notebook source
# MAGIC %md
# MAGIC # Delta Lake Advanced Features + Streaming Simulation

# COMMAND ----------

CATALOG = "retail_sales"
VOLUME_PATH = "/Volumes/retail_sales/bronze/streaming_data"

print(f"Catalog: {CATALOG}")
print(f"Volume: {VOLUME_PATH}")

# COMMAND ----------

# MAGIC %md
# MAGIC # PART 1: SCHEMA EVOLUTION

# COMMAND ----------

# Check current schema
df_current = spark.table(f"{CATALOG}.bronze.raw_sales")
print("📊 Current Schema:")
df_current.printSchema()
print(f"\nRow count: {df_current.count():,}")

# COMMAND ----------

# Create new data with additional columns
from pyspark.sql.functions import lit, current_timestamp

df_new_schema = df_current.limit(100) \
    .withColumn("discount_percent", lit(0.0)) \
    .withColumn("promotion_code", lit(None).cast("string")) \
    .withColumn("ingestion_timestamp", current_timestamp())

print("📊 New Schema (with 3 additional columns):")
df_new_schema.printSchema()

# COMMAND ----------

# Write with schema evolution
df_new_schema.write \
    .format("delta") \
    .mode("append") \
    .option("mergeSchema", "true") \
    .saveAsTable(f"{CATALOG}.bronze.raw_sales")

print("✅ Schema evolved!")
print("\n📊 Updated schema:")
spark.table(f"{CATALOG}.bronze.raw_sales").printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC # PART 2: TIME TRAVEL

# COMMAND ----------

# View table history
history = spark.sql(f"DESCRIBE HISTORY {CATALOG}.bronze.raw_sales")
print("📜 Table History (last 10 versions):")
history.select("version", "timestamp", "operation", "operationMetrics").show(10, truncate=False)

# COMMAND ----------

# Query previous versions
versions = history.collect()
if len(versions) >= 2:
    old_version = versions[-2]["version"]
    
    print(f"🕐 Querying version {old_version} (old schema):")
    df_old = spark.sql(f"SELECT * FROM {CATALOG}.bronze.raw_sales VERSION AS OF {old_version} LIMIT 5")
    df_old.printSchema()
    
    print(f"\n🕑 Querying latest version (new schema):")
    df_new = spark.table(f"{CATALOG}.bronze.raw_sales").limit(5)
    df_new.printSchema()
    
    print("\n✅ Time travel allows querying old schema!")

# COMMAND ----------

print("💡 ROLLBACK EXAMPLE (not executed):")
print(f"   RESTORE TABLE {CATALOG}.bronze.raw_sales TO VERSION AS OF {{version}}")
print("   This would undo all changes after that version")

# COMMAND ----------

# MAGIC %md
# MAGIC # PART 3: OPTIMIZE + Z-ORDER

# COMMAND ----------

# Check file fragmentation before optimization
detail = spark.sql(f"DESCRIBE DETAIL {CATALOG}.bronze.raw_sales").collect()[0]
print(f"📊 Before OPTIMIZE:")
print(f"  Files: {detail['numFiles']}")
print(f"  Size: {detail['sizeInBytes'] / 1024 / 1024:.2f} MB")

# COMMAND ----------

# OPTIMIZE: Compact small files
spark.sql(f"OPTIMIZE {CATALOG}.bronze.raw_sales")

detail_after = spark.sql(f"DESCRIBE DETAIL {CATALOG}.bronze.raw_sales").collect()[0]
print(f"\n✅ After OPTIMIZE:")
print(f"  Files: {detail['numFiles']} → {detail_after['numFiles']}")
print(f"  Size: {detail_after['sizeInBytes'] / 1024 / 1024:.2f} MB")

# COMMAND ----------

# Z-ORDER: Optimize for queries
spark.sql(f"""
    OPTIMIZE {CATALOG}.bronze.raw_sales
    ZORDER BY (invoice_date, country)
""")

print("✅ Z-ORDER applied on invoice_date and country")
print("   Queries filtering by these columns will be faster!")

# COMMAND ----------

# Test query performance
import time

# Query with Z-ORDER benefit
start = time.time()
df1 = spark.sql(f"""
    SELECT * FROM {CATALOG}.bronze.raw_sales
    WHERE invoice_date >= '2011-12-01'
    AND country = 'United Kingdom'
""")
count1 = df1.count()
time1 = time.time() - start

print(f"📊 Query Performance (with Z-ORDER benefit):")
print(f"  Time: {time1:.3f}s")
print(f"  Rows: {count1:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC # PART 4: VACUUM

# COMMAND ----------

# Check retention settings
retention = spark.sql(f"SHOW TBLPROPERTIES {CATALOG}.bronze.raw_sales").collect()
print("Current retention settings:")
for prop in retention:
    if 'retention' in prop['key'].lower():
        print(f"  {prop['key']}: {prop['value']}")

# COMMAND ----------

# Set short retention for demo
spark.sql(f"""
    ALTER TABLE {CATALOG}.bronze.raw_sales 
    SET TBLPROPERTIES ('delta.deletedFileRetentionDuration' = 'interval 0 hours')
""")

# VACUUM (remove old files)
spark.sql(f"VACUUM {CATALOG}.bronze.raw_sales RETAIN 0 HOURS")

print("✅ VACUUM completed - old files removed")
print("⚠️  Time travel to old versions may no longer work")

# Restore default retention
spark.sql(f"""
    ALTER TABLE {CATALOG}.bronze.raw_sales 
    SET TBLPROPERTIES ('delta.deletedFileRetentionDuration' = 'interval 7 days')
""")

# COMMAND ----------

# MAGIC %md
# MAGIC # PART 5: UNIFORM (DELTA + ICEBERG)

# COMMAND ----------

# Step 1: Disable deletion vectors
spark.sql(f"""
    ALTER TABLE {CATALOG}.bronze.raw_sales 
    SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'false')
""")
print("✅ Step 1: Deletion vectors disabled")

# COMMAND ----------

# Step 2: Purge deletion vectors
spark.sql(f"REORG TABLE {CATALOG}.bronze.raw_sales APPLY (PURGE)")
print("✅ Step 2: Deletion vectors purged")

# COMMAND ----------

# Step 3: Enable column mapping + Iceberg compat
spark.sql(f"""
    ALTER TABLE {CATALOG}.bronze.raw_sales 
    SET TBLPROPERTIES (
        'delta.columnMapping.mode' = 'name',
        'delta.minReaderVersion' = '2',
        'delta.minWriterVersion' = '5',
        'delta.enableIcebergCompatV2' = 'true'
    )
""")
print("✅ Step 3: Column mapping + Iceberg compat enabled")

# COMMAND ----------

# Step 4: Enable UniForm
spark.sql(f"""
    ALTER TABLE {CATALOG}.bronze.raw_sales 
    SET TBLPROPERTIES ('delta.universalFormat.enabledFormats' = 'iceberg')
""")
print("✅ Step 4: UniForm enabled!")
print("\n📊 Table now supports:")
print("   • Delta Lake (Databricks, Spark)")
print("   • Iceberg (AWS Athena, Snowflake, Trino)")

# COMMAND ----------

# Verify UniForm configuration
props = spark.sql(f"SHOW TBLPROPERTIES {CATALOG}.bronze.raw_sales").collect()
print("📋 UniForm Configuration:")
for prop in props:
    key = prop['key'].lower()
    if any(word in key for word in ['iceberg', 'universal', 'columnmapping']):
        print(f"  {prop['key']}: {prop['value']}")

# COMMAND ----------

# COMMAND ----------

# MAGIC %md
# MAGIC # PART 6: STREAMING SIMULATION

# COMMAND ----------

# Create schema first
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.bronze")

# Create volume
spark.sql(f"""
    CREATE VOLUME IF NOT EXISTS {CATALOG}.bronze.streaming_data
""")

# Test volume path
dbutils.fs.mkdirs(VOLUME_PATH)
print(f"✅ Volume created and accessible: {VOLUME_PATH}")

# COMMAND ----------

# Generate simulated streaming batch
import pandas as pd
from datetime import datetime, timedelta
import os

def generate_batch(batch_num, num_rows=50):
    base_date = datetime(2011, 12, 10)
    data = []
    for i in range(num_rows):
        data.append({
            'invoice': f'STREAM{batch_num}{i:04d}',
            'stock_code': f'STR{i % 100:03d}',
            'description': f'STREAMING PRODUCT {i % 20}',
            'quantity': (i % 10) + 1,
            'invoice_date': (base_date + timedelta(minutes=batch_num * 10 + i)).isoformat(),
            'price': round((i % 50) + 10.0, 2),
            'customer_id': float(10000 + (i % 100)),
            'country': ['UK', 'France', 'Germany', 'USA'][i % 4]
        })
    return pd.DataFrame(data)

batch1 = generate_batch(1, 50)
print(f"📦 Batch 1: {len(batch1)} rows generated")
batch1.head()

# COMMAND ----------

# Write using Spark (not pandas to avoid /dbfs issues)
batch1_spark = spark.createDataFrame(batch1)

# Write to volume as CSV using Spark
batch1_path = f"{VOLUME_PATH}/batch_001.csv"
batch1_spark.coalesce(1).write.mode("overwrite").option("header", "true").csv(f"{batch1_path}_tmp")

# Move the part file to final location
files = dbutils.fs.ls(f"{batch1_path}_tmp")
csv_file = [f for f in files if f.name.startswith("part-")][0]
dbutils.fs.cp(csv_file.path, batch1_path)
dbutils.fs.rm(f"{batch1_path}_tmp", recurse=True)

print(f"✅ Batch 1 written to: {batch1_path}")

# COMMAND ----------

# Configure Auto Loader
from pyspark.sql.functions import current_timestamp as curr_ts

streaming_df = (spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("cloudFiles.schemaLocation", f"{VOLUME_PATH}/_schema")
    .option("header", "true")
    .load(VOLUME_PATH)
    .withColumn("ingestion_time", curr_ts())
)

print("✅ Auto Loader configured")
streaming_df.printSchema()

# COMMAND ----------

# Write stream to bronze table
STREAMING_TABLE = f"{CATALOG}.bronze.streaming_sales"

query = (streaming_df.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", f"{VOLUME_PATH}/_checkpoint")
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable(STREAMING_TABLE)
)

query.awaitTermination()
print(f"✅ Batch 1 processed: {spark.table(STREAMING_TABLE).count()} rows")

# COMMAND ----------

# Generate and write batch 2
batch2 = generate_batch(2, 75)
batch2_spark = spark.createDataFrame(batch2)

batch2_path = f"{VOLUME_PATH}/batch_002.csv"
batch2_spark.coalesce(1).write.mode("overwrite").option("header", "true").csv(f"{batch2_path}_tmp")

files = dbutils.fs.ls(f"{batch2_path}_tmp")
csv_file = [f for f in files if f.name.startswith("part-")][0]
dbutils.fs.cp(csv_file.path, batch2_path)
dbutils.fs.rm(f"{batch2_path}_tmp", recurse=True)

print(f"📦 Batch 2 written")

# Process batch 2
query = (streaming_df.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", f"{VOLUME_PATH}/_checkpoint")
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable(STREAMING_TABLE)
)

query.awaitTermination()
print(f"✅ Batch 2 processed: {spark.table(STREAMING_TABLE).count()} rows")

# COMMAND ----------

# Generate and write batch 3
batch3 = generate_batch(3, 60)
batch3_spark = spark.createDataFrame(batch3)

batch3_path = f"{VOLUME_PATH}/batch_003.csv"
batch3_spark.coalesce(1).write.mode("overwrite").option("header", "true").csv(f"{batch3_path}_tmp")

files = dbutils.fs.ls(f"{batch3_path}_tmp")
csv_file = [f for f in files if f.name.startswith("part-")][0]
dbutils.fs.cp(csv_file.path, batch3_path)
dbutils.fs.rm(f"{batch3_path}_tmp", recurse=True)

print(f"📦 Batch 3 written")

# Process batch 3
query = (streaming_df.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", f"{VOLUME_PATH}/_checkpoint")
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable(STREAMING_TABLE)
)

query.awaitTermination()
print(f"✅ All batches processed: {spark.table(STREAMING_TABLE).count()} rows")

# COMMAND ----------

# View streaming data
df_streaming = spark.table(STREAMING_TABLE)
print("📊 Streaming Sales Data:")
print(f"  Total rows: {df_streaming.count()}")
print("\nSample (most recent):")
df_streaming.orderBy("ingestion_time", ascending=False).show(10)

print("\nIngestion Timeline:")
df_streaming.groupBy("ingestion_time").count().orderBy("ingestion_time").show()
print("="*80)
print("✅ DELTA LAKE ADVANCED FEATURES COMPLETE")
print("="*80)

print("\n📊 What You Demonstrated:")

print("\n1. SCHEMA EVOLUTION")
print("   • Added 3 new columns (discount, promo code, timestamp)")
print("   • Zero downtime schema changes")
print("   • Backward compatible")

print("\n2. TIME TRAVEL")
print("   • Query historical versions")
print("   • View complete table history")
print("   • Rollback capability")

print("\n3. OPTIMIZE + Z-ORDER")
print("   • File compaction (small → large files)")
print("   • Data co-location (Z-ORDER by date + country)")
print("   • Query performance optimization")

print("\n4. VACUUM")
print("   • Cleanup old files")
print("   • Storage cost optimization")
print("   • Configurable retention")

print("\n5. UNIFORM (Delta + Iceberg)")
print("   • Dual metadata (Delta + Iceberg)")
print("   • Multi-platform access")
print("   • AWS Athena compatibility")

print("\n6. STREAMING SIMULATION")
streaming_count = spark.table(STREAMING_TABLE).count()
print(f"   • Processed 3 batches: {streaming_count} rows")
print("   • Auto Loader pattern")
print("   • Exactly-once semantics")

print("\n🎯 Production-Ready Patterns:")
print("   ✅ Zero-downtime schema changes")
print("   ✅ Point-in-time recovery")
print("   ✅ Query optimization at scale")
print("   ✅ Storage cost management")
print("   ✅ Cross-platform data sharing")
print("   ✅ Real-time streaming ingestion")

print("\n" + "="*80)