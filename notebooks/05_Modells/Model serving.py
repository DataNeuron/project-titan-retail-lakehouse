# Databricks notebook source
# Databricks notebook source
# MAGIC %md
# MAGIC # Phase 4: Re-train and Register Model

# COMMAND ----------

%pip install xgboost scikit-learn -q
dbutils.library.restartPython()
from pyspark.sql.functions import col, sum, count, dayofmonth, month, year, dayofweek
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
    .agg(sum("total_amount").alias("total_revenue"))
)

df_pandas = df_agg.toPandas()
print(f"✅ Data prepared: {len(df_pandas)} days")

# COMMAND ----------

from sklearn.model_selection import train_test_split
from xgboost import XGBRegressor
from sklearn.metrics import mean_absolute_error, r2_score
import mlflow
import mlflow.xgboost

features = ["year", "month", "day", "day_of_week"]
X = df_pandas[features]
y = df_pandas["total_revenue"]

X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42)

print(f"Training: {len(X_train)} days")
print(f"Testing: {len(X_test)} days")

# COMMAND ----------

mlflow.set_registry_uri("databricks-uc")
mlflow.set_experiment("/Shared/project-titan-sales-forecast")

with mlflow.start_run(run_name="production_model_v1") as run:
    
    model = XGBRegressor(n_estimators=100, max_depth=5, learning_rate=0.1, random_state=42)
    model.fit(X_train, y_train)
    
    y_pred = model.predict(X_test)
    mae = mean_absolute_error(y_test, y_pred)
    r2 = r2_score(y_test, y_pred)
    
    mlflow.log_params({
        "n_estimators": 100,
        "max_depth": 5,
        "learning_rate": 0.1
    })
    
    mlflow.log_metrics({
        "mae": mae,
        "r2": r2
    })
    
    signature = mlflow.models.infer_signature(X_train, y_train)
    
    mlflow.xgboost.log_model(
        model,
        "model",
        signature=signature,
        registered_model_name=f"{CATALOG}.models.sales_forecast_xgboost"
    )
    
    run_id = run.info.run_id
    
    print(f"✅ Model trained and registered")
    print(f"   Run ID: {run_id}")
    print(f"   MAE: ${mae:,.2f}")
    print(f"   R²: {r2:.3f}")

# COMMAND ----------

model_name = f"{CATALOG}.models.sales_forecast_xgboost"
model_version = mlflow.register_model(
    f"runs:/{run_id}/model",
    model_name
)

print(f"✅ Model registered: {model_name}")
print(f"   Version: {model_version.version}")

# COMMAND ----------

loaded_model = mlflow.xgboost.load_model(f"models:/{model_name}/{model_version.version}")

test_input = pd.DataFrame([[2024, 12, 25, 3]], columns=features)
prediction = loaded_model.predict(test_input)[0]

print(f"✅ Model loaded successfully")
print(f"   Test prediction for Dec 25, 2024: ${prediction:,.2f}")

# COMMAND ----------

print("="*80)
print("✅ PRODUCTION MODEL READY")
print("="*80)
print(f"\nModel: {model_name}")
print(f"Version: {model_version.version}")
print(f"Run ID: {run_id}")
print(f"MAE: ${mae:,.2f}")
print(f"R²: {r2:.3f}")
print(f"\nSample prediction: ${prediction:,.2f}")
print("\n📊 Ready for model serving!")
print("="*80)

# COMMAND ----------

# Databricks notebook source
# MAGIC %md
# MAGIC # Phase 4: Databricks Model Serving (Serverless)

# COMMAND ----------

CATALOG = "retail_lakehouse"
MODEL_NAME = f"{CATALOG}.models.sales_forecast_xgboost"

print(f"Model to serve: {MODEL_NAME}")

# COMMAND ----------

import mlflow

mlflow.set_registry_uri("databricks-uc")

experiment_name = "/Shared/project-titan-sales-forecast"
experiment = mlflow.get_experiment_by_name(experiment_name)
runs = mlflow.search_runs(experiment_ids=[experiment.experiment_id])
latest_run_id = runs.iloc[0]['run_id']

print(f"✅ Latest run ID: {latest_run_id}")

# COMMAND ----------

model_uri = f"runs:/{latest_run_id}/model"

try:
    model_version = mlflow.register_model(
        model_uri=model_uri,
        name=MODEL_NAME
    )
    print(f"✅ Model registered: {MODEL_NAME}")
    print(f"   Version: {model_version.version}")
except Exception as e:
    print(f"Note: {e}")
    print("Model may already exist - continuing...")

# COMMAND ----------

import pandas as pd

sample_input = pd.DataFrame([{
    'year': 2024,
    'month': 12,
    'day': 25,
    'day_of_week': 3
}])

model = mlflow.xgboost.load_model(model_uri)
prediction = model.predict(sample_input)[0]

print(f"✅ Model loaded successfully")
print(f"   Sample prediction: ${prediction:,.2f}")

# COMMAND ----------

print("="*80)
print("✅ MODEL REGISTERED IN UNITY CATALOG")
print("="*80)
print(f"\nModel: {MODEL_NAME}")
print(f"Run ID: {latest_run_id}")
print(f"Sample prediction: ${prediction:,.2f}")
print("\n📊 Next: Create serving endpoint in Databricks UI")
print("="*80)