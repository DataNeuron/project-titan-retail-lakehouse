# Project Titan: AI-First Retail Lakehouse

End-to-end AI-powered data platform processing 1M+ e-commerce transactions with ML models, vector search, and production model serving.

## 🏗️ Architecture

**Tech Stack:**
- **Platform:** Databricks (Unity Catalog, Delta Lake)
- **ML:** XGBoost, K-Means, MLflow
- **Vector Search:** Sentence Transformers (384-dim embeddings)
- **Serving:** Databricks Model Serving (serverless)
- **Language:** Python, SQL, PySpark

## 📊 Project Stats

- **Data:** 1,067,371 raw transactions → 1,007,913 cleaned
- **Revenue:** $20.5M analyzed
- **Customers:** 5,878 segmented into 4 groups
- **Products:** 5,601 with semantic search enabled
- **Models:** Sales forecasting (R² = 0.516), Customer segmentation

## 🎯 What I Built

### Phase 1: Data Engineering (Medallion Architecture)
- **Bronze Layer:** Raw ingestion from Kaggle API
- **Silver Layer:** Cleaned & validated (removed nulls, negatives, cancellations)
- **Gold Layer:** Star schema (1 fact table + 4 dimensions)

### Phase 2: ML Models
- **Sales Forecast Model:** XGBoost predicting daily revenue (MAE: $10,066)
- **Customer Segmentation:** K-Means RFM analysis (4 segments)
- **Experiment Tracking:** MLflow with 2+ experiments

### Phase 3: AI Agents + Vector Search
- **Vector Search:** Semantic product search (384-dimensional embeddings)
- **4 AI Agents:**
  - Sales Analytics (revenue, top products, geography)
  - Customer Insights (segments, VIPs, at-risk customers)
  - Product Discovery (semantic search)
  - Data Quality Monitor (freshness, anomalies)

### Phase 4: MLOps
- **Model Registry:** Unity Catalog with versioning
- **Serving:** Production REST API endpoint (serverless, auto-scaling)
- **Status:** Live and tested

## 📁 Repository Structure
```
notebooks/
├── 01_download_kaggle_data.py      # Kaggle → Unity Catalog ingestion
├── 02_silver_layer.py               # Data cleaning & validation
├── 03_gold_star_schema.py           # Star schema transformation
├── 04_ai_agents_vector_search.py    # Vector embeddings + agents
└── 05_model_serving.py              # Model deployment

docs/
└── ARCHITECTURE.md                  # Detailed architecture decisions
```

## 🚀 Key Features

- **Unity Catalog:** Unified governance for data, models, and vectors
- **Delta Lake:** ACID transactions, time travel, schema evolution
- **MLflow:** Experiment tracking, model versioning, registry
- **Serverless Serving:** Auto-scaling REST API endpoint
- **Semantic Search:** Natural language product discovery

## 🎓 Skills Demonstrated

- Modern data lakehouse architecture
- Medallion pattern (Bronze/Silver/Gold)
- Star schema modeling
- ML model training & deployment
- Vector embeddings & semantic search
- MLOps best practices (tracking, registry, serving)
- Multi-agent orchestration
- Production API deployment

## 📊 Results

- **Total Revenue Analyzed:** $20,476,260
- **Top Product:** REGENCY CAKESTAND 3 TIER ($330K)
- **VIP Customers:** 4 customers @ $428K average spend
- **Model Performance:** 51.6% variance explained (R²)
- **Endpoint Status:** ✅ Live in production

## 🔗 Links

- **Live Endpoint:** `https://dbc-55ff4c82-6b83.cloud.databricks.com/serving-endpoints/sales-forecast-endpoint`
- **MLflow Experiments:** `/Shared/project-titan-*`

---

**Built with:** Databricks, Unity Catalog, MLflow, XGBoost, Sentence Transformers
```

---

### **Step 4: Create .gitignore**
```
# Python
__pycache__/
*.py[cod]
*.egg-info/
venv/

# Databricks
.databricks/
*.csv
*.xlsx

# Credentials
kaggle.json
*.key
*.token

# MacOS
.DS_Store