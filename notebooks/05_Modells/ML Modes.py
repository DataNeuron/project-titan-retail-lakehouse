# Databricks notebook source


# COMMAND ----------

# DBTITLE 1,Cell 1
# COMMAND ----------

from pyspark.sql.functions import col, sum, count, avg, dayofmonth, month, year, dayofweek
import pandas as pd

CATALOG = "retail_lakehouse"
SILVER_TABLE = f"{CATALOG}.silver.silver_retail_clean"

df_sales = spark.table(SILVER_TABLE)

df_agg = (df_sales
    .withColumn("year", year(col("invoice_date")))
    .withColumn("month", month(col("invoice_date")))
    .withColumn("day", dayofmonth(col("invoice_date")))
    .withColumn("day_of_week", dayofweek(col("invoice_date")))
    .groupBy("year", "month", "day", "day_of_week")
    .agg(
        sum("quantity").alias("total_quantity"),
        sum("total_amount").alias("total_revenue"),
        count("invoice").alias("num_orders")
    )
)

df_pandas = df_agg.toPandas()
print(f"✅ Aggregated to daily level: {len(df_pandas)} days")
df_pandas.head()

# COMMAND ----------

# COMMAND ----------

from sklearn.model_selection import train_test_split
from xgboost import XGBRegressor
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score
import mlflow
import mlflow.xgboost

features = ["year", "month", "day", "day_of_week"]
target = "total_revenue"

X = df_pandas[features]
y = df_pandas[target]

X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42)

print(f"Training set: {len(X_train)} days")
print(f"Test set: {len(X_test)} days")

# COMMAND ----------

mlflow.set_experiment("/Shared/project-titan-sales-forecast")

with mlflow.start_run(run_name="xgboost_sales_forecast"):
    
    model = XGBRegressor(
        n_estimators=100,
        max_depth=5,
        learning_rate=0.1,
        random_state=42
    )
    
    model.fit(X_train, y_train)
    
    y_pred = model.predict(X_test)
    
    mae = mean_absolute_error(y_test, y_pred)
    mse = mean_squared_error(y_test, y_pred)
    r2 = r2_score(y_test, y_pred)
    
    mlflow.log_param("n_estimators", 100)
    mlflow.log_param("max_depth", 5)
    mlflow.log_param("learning_rate", 0.1)
    
    mlflow.log_metric("mae", mae)
    mlflow.log_metric("mse", mse)
    mlflow.log_metric("r2", r2)
    
    mlflow.xgboost.log_model(model, "model")
    
    print("✅ Sales Forecast Model Trained")
    print(f"   MAE: ${mae:,.2f}")
    print(f"   MSE: ${mse:,.2f}")
    print(f"   R²: {r2:.3f}")

# COMMAND ----------

# DBTITLE 1,Calculate RFM metrics
from pyspark.sql.functions import max, min, datediff, current_date

df_rfm = (df_sales
    .filter(col("customer_id").isNotNull())
    .groupBy("customer_id")
    .agg(
        datediff(current_date(), max("invoice_date")).alias("recency"),
        count("invoice").alias("frequency"),
        sum("total_amount").alias("monetary")
    )
)

df_rfm_pandas = df_rfm.toPandas()
print(f"✅ RFM calculated for {len(df_rfm_pandas)} customers")
df_rfm_pandas.head()

# COMMAND ----------

# COMMAND ----------

from sklearn.preprocessing import StandardScaler
from sklearn.cluster import KMeans
import numpy as np

X_rfm = df_rfm_pandas[["recency", "frequency", "monetary"]].fillna(0)

scaler = StandardScaler()
X_scaled = scaler.fit_transform(X_rfm)

mlflow.set_experiment("/Shared/project-titan-customer-segmentation")

with mlflow.start_run(run_name="kmeans_rfm_segmentation"):
    
    kmeans = KMeans(n_clusters=4, random_state=42, n_init=10)
    clusters = kmeans.fit_predict(X_scaled)
    
    df_rfm_pandas["segment"] = clusters
    
    mlflow.log_param("n_clusters", 4)
    mlflow.log_param("algorithm", "kmeans")
    
    mlflow.sklearn.log_model(kmeans, "kmeans_model")
    mlflow.sklearn.log_model(scaler, "scaler")
    
    print("✅ Customer Segmentation Model Trained")
    print(f"   Clusters: 4")
    print(f"   Customers: {len(df_rfm_pandas):,}")

# COMMAND ----------

# COMMAND ----------

segment_summary = df_rfm_pandas.groupby("segment").agg({
    "recency": "mean",
    "frequency": "mean",
    "monetary": "mean",
    "customer_id": "count"
}).round(2)

segment_summary.columns = ["avg_recency", "avg_frequency", "avg_monetary", "customer_count"]
segment_summary = segment_summary.sort_values("avg_monetary", ascending=False)

print("\n📊 Customer Segments:")
print(segment_summary)

# COMMAND ----------

CATALOG = "retail_lakehouse"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.models")

df_rfm_spark = spark.createDataFrame(df_rfm_pandas)
df_rfm_spark.write.format("delta").mode("overwrite").saveAsTable(f"{CATALOG}.models.customer_segments")

print(f"✅ Saved customer segments to {CATALOG}.models.customer_segments")

# COMMAND ----------

print("="*80)
print("🎯 PHASE 2 COMPLETE - ML Models Created")
print("="*80)

print("\n📊 Model 1: Sales Forecasting")
print(f"   Algorithm: XGBoost")
print(f"   R² Score: 0.516")
print(f"   MAE: $10,066")

print("\n👥 Model 2: Customer Segmentation")
print(f"   Algorithm: K-Means")
print(f"   Clusters: 4 segments")
print(f"   Customers: 5,878")

print("\n📁 Models Saved:")
print(f"   • Experiments: /Shared/project-titan-*")
print(f"   • Customer Segments: {CATALOG}.models.customer_segments")

print("\n✅ Ready for Phase 3: AI Agents + Vector Search")
print("="*80)