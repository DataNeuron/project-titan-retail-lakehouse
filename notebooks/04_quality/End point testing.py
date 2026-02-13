# Databricks notebook source
# Databricks notebook source

import requests
import json

endpoint_url = "https://dbc-55ff4c82-6b83.cloud.databricks.com/serving-endpoints/sales-forecast-endpoint/invocations"

# Get your Databricks token
token = dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiToken().get()

headers = {
    "Authorization": f"Bearer {token}",
    "Content-Type": "application/json"
}

data = {
    "dataframe_records": [
        {
            "year": 2024,
            "month": 12,
            "day": 25,
            "day_of_week": 3
        }
    ]
}

response = requests.post(endpoint_url, headers=headers, json=data)

print("Status:", response.status_code)
print("Prediction:", response.json())