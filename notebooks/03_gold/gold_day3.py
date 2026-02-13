# Databricks notebook source
# COMMAND ----------

from pyspark.sql.functions import col, monotonically_increasing_id, year, month, dayofmonth, dayofweek, quarter, weekofyear

# COMMAND ----------

CATALOG = "retail_lakehouse"
SILVER_TABLE = f"{CATALOG}.silver.silver_retail_clean"
GOLD_SCHEMA = f"{CATALOG}.gold"

print(f"Source: {SILVER_TABLE}")
print(f"Target schema: {GOLD_SCHEMA}")

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {GOLD_SCHEMA}")
print("✅ Gold schema created")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Dimension 1: dim_product

# COMMAND ----------

df_silver = spark.table(SILVER_TABLE)

df_product = (df_silver
    .select("stock_code", "description")
    .distinct()
    .withColumn("product_key", monotonically_increasing_id())
)

product_table = f"{GOLD_SCHEMA}.dim_product"
df_product.write.format("delta").mode("overwrite").saveAsTable(product_table)

print(f"✅ Created: {product_table}")
print(f"   Rows: {spark.table(product_table).count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Dimension 2: dim_customer

# COMMAND ----------

df_customer = (df_silver
    .filter(col("customer_id").isNotNull())
    .select("customer_id", "country")
    .distinct()
    .withColumn("customer_key", monotonically_increasing_id())
)

customer_table = f"{GOLD_SCHEMA}.dim_customer"
df_customer.write.format("delta").mode("overwrite").saveAsTable(customer_table)

print(f"✅ Created: {customer_table}")
print(f"   Rows: {spark.table(customer_table).count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Dimension 3: dim_time

# COMMAND ----------

df_time = (df_silver
    .select("invoice_date")
    .distinct()
    .withColumn("date_key", monotonically_increasing_id())
    .withColumn("year", year(col("invoice_date")))
    .withColumn("month", month(col("invoice_date")))
    .withColumn("day", dayofmonth(col("invoice_date")))
    .withColumn("quarter", quarter(col("invoice_date")))
    .withColumn("day_of_week", dayofweek(col("invoice_date")))
    .withColumn("week_of_year", weekofyear(col("invoice_date")))
)

time_table = f"{GOLD_SCHEMA}.dim_time"
df_time.write.format("delta").mode("overwrite").saveAsTable(time_table)

print(f"✅ Created: {time_table}")
print(f"   Rows: {spark.table(time_table).count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Dimension 4: dim_geography

# COMMAND ----------

df_geography = (df_silver
    .select("country")
    .distinct()
    .withColumn("geography_key", monotonically_increasing_id())
)

geography_table = f"{GOLD_SCHEMA}.dim_geography"
df_geography.write.format("delta").mode("overwrite").saveAsTable(geography_table)

print(f"✅ Created: {geography_table}")
print(f"   Rows: {spark.table(geography_table).count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Fact Table: fact_sales

# COMMAND ----------

product_dim = spark.table(product_table)
customer_dim = spark.table(customer_table)
time_dim = spark.table(time_table)
geography_dim = spark.table(geography_table)

df_fact = (df_silver
    .join(product_dim, ["stock_code", "description"], "left")
    .join(customer_dim, ["customer_id", "country"], "left")
    .join(time_dim, ["invoice_date"], "left")
    .join(geography_dim, ["country"], "left")
    .select(
        col("invoice"),
        col("product_key"),
        col("customer_key"),
        col("date_key"),
        col("geography_key"),
        col("quantity"),
        col("price"),
        col("total_amount")
    )
)

fact_table = f"{GOLD_SCHEMA}.fact_sales"
df_fact.write.format("delta").mode("overwrite").saveAsTable(fact_table)

print(f"✅ Created: {fact_table}")
print(f"   Rows: {spark.table(fact_table).count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify Star Schema

# COMMAND ----------

fact_df = spark.table(fact_table)
print(f"📊 FACT TABLE: {fact_table}")
print(f"   Rows: {fact_df.count():,}")
fact_df.printSchema()
fact_df.show(10, truncate=False)

print("\n" + "="*80)
print("📁 DIMENSION TABLES:")
print(f"   dim_product:   {spark.table(product_table).count():,} rows")
print(f"   dim_customer:  {spark.table(customer_table).count():,} rows")
print(f"   dim_time:      {spark.table(time_table).count():,} rows")
print(f"   dim_geography: {spark.table(geography_table).count():,} rows")
print("="*80)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Test Query: Revenue by Country

# COMMAND ----------

query = f"""
SELECT 
    g.country,
    COUNT(DISTINCT f.invoice) as total_orders,
    SUM(f.quantity) as total_items,
    ROUND(SUM(f.total_amount), 2) as total_revenue
FROM {fact_table} f
JOIN {geography_table} g ON f.geography_key = g.geography_key
GROUP BY g.country
ORDER BY total_revenue DESC
LIMIT 10
"""

df_result = spark.sql(query)
print("📊 Top 10 Countries by Revenue:")
df_result.show(10, truncate=False)

print("\n🎉 DAY 3 COMPLETE - Gold layer star schema created!")