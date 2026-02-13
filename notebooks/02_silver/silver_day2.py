# Databricks notebook source
# Databricks notebook source
# MAGIC %md
# MAGIC # Project Titan - Day 2: Silver Layer

# COMMAND ----------

CATALOG = "retail_lakehouse"
BRONZE_TABLE = f"{CATALOG}.landing.bronze_retail_raw"
SILVER_TABLE = f"{CATALOG}.silver.silver_retail_clean"

print(f"Source: {BRONZE_TABLE}")
print(f"Target: {SILVER_TABLE}")

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.silver")
print("✅ Silver schema created")

# COMMAND ----------

from pyspark.sql.functions import col, to_timestamp, trim, when

df_bronze = spark.table(BRONZE_TABLE)

print(f"Bronze rows: {df_bronze.count():,}")
print("\nBronze sample:")
df_bronze.show(5, truncate=False)

# COMMAND ----------

df_silver = (df_bronze
    .filter(~col("invoice").startswith("C"))
    .filter(col("quantity") > 0)
    .filter(col("price") > 0)
    .filter(col("invoice").isNotNull())
    .filter(col("country").isNotNull())
    .withColumn("invoice_date", to_timestamp(col("invoice_date")))
    .withColumn("description", trim(col("description")))
    .withColumn("total_amount", col("quantity") * col("price"))
    .dropDuplicates()
)

print(f"✅ Silver rows after cleaning: {df_silver.count():,}")

# COMMAND ----------

df_silver.write.format("delta").mode("overwrite").saveAsTable(SILVER_TABLE)
print(f"✅ Silver table created: {SILVER_TABLE}")

# COMMAND ----------

df_verify = spark.table(SILVER_TABLE)
print(f"✅ Rows: {df_verify.count():,}")
df_verify.printSchema()
df_verify.show(10, truncate=False)
print("\n🎉 DAY 2 COMPLETE - Silver table created!")