# Project Titan: AI-First Retail Lakehouse Platform

**Databricks + AWS** — A production-grade data lakehouse built on the Medallion Architecture with Data Mesh governance, streaming ingestion, and AI-ready vector pipelines.

## Architecture

```
Kaggle CSV ──→ Unity Catalog Volume ──→ Auto Loader ──→ Bronze (raw)
                                                          │
                                                     DLT Pipeline
                                                          │
                                                    Silver (clean)
                                                          │
                                                  Gold (star schema)
                                                    │         │
                                              Analytics    Agents (Phase 3)
```

### Data Mesh — 3 Domains

| Domain | Owns | Data Products |
|--------|------|---------------|
| **Sales** | fact_sales, dim_time | Monthly revenue, daily sales feed |
| **Customer** | dim_customer (SCD Type 2) | Customer 360, RFM scores |
| **Product** | dim_product, dim_geography | Product catalog, demand forecast |

### Star Schema

- `fact_sales` — 1M+ transactions with quantity, price, return flags
- `dim_customer` — SCD Type 2 with valid_from/valid_to tracking
- `dim_product` — Stock codes, descriptions, derived categories
- `dim_time` — Date hierarchy (year → month → day → hour)
- `dim_geography` — 38+ countries mapped to regions

## Tech Stack

| Layer | Technology |
|-------|-----------|
| Platform | Databricks Premium (Unity Catalog) |
| Storage | Delta Lake + UniForm (Iceberg) |
| Ingestion | Auto Loader (batch + streaming mode) |
| Transformation | Delta Live Tables (DLT) |
| Quality | DLT Expectations |
| Governance | Unity Catalog ABAC + Data Mesh |
| IaC | Terraform (databricks provider) |
| CI/CD | GitHub Actions |
| Cloud | AWS (us-east-1 for Kinesis/EKS in Phase 3) |

## Project Phases

| Phase | Focus | Status |
|-------|-------|--------|
| **Phase 1** | Data Engineering — Ingestion, DLT, Star Schema, Unity Catalog | **In Progress** |
| **Phase 2** | ML — XGBoost forecasting, segmentation, MLflow | Planned |
| **Phase 3** | Agents — LangGraph + Bedrock, Vector Search, RAG | Planned |
| **Phase 4** | MLOps/LLMOps — A/B testing, monitoring, CI/CD | Planned |

## Dataset

**Online Retail II (UCI)** — [Kaggle](https://www.kaggle.com/datasets/mashlyn/online-retail-ii-uci)
- 1.06M rows of real UK e-commerce transactions (2009–2011)
- 38+ countries, messy data (nulls, dupes, cancellations)
- Columns: Invoice, StockCode, Description, Quantity, InvoiceDate, Price, Customer ID, Country

## Quick Start

### 1. Download Dataset (Databricks Notebook)
Run `notebooks/00_setup/download_kaggle_dataset.py` in your Databricks workspace.
Requires Kaggle API credentials stored in Databricks Secrets.

### 2. Deploy Infrastructure
```bash
cd terraform/environments/dev
terraform init
terraform apply
```

### 3. Run DLT Pipeline
Deploy the DLT pipeline via Terraform or the Databricks UI.

## Repo Structure

```
├── notebooks/
│   ├── 00_setup/        # Dataset download, workspace setup
│   ├── 01_bronze/       # Auto Loader ingestion
│   ├── 02_silver/       # Cleaning, dedup, type casting
│   ├── 03_gold/         # Star schema, aggregations
│   └── 04_quality/      # Data quality reports
├── src/
│   ├── dlt/             # DLT pipeline definitions
│   └── utils/           # Shared Python utilities
├── terraform/
│   ├── modules/         # Unity Catalog, clusters, jobs
│   └── environments/    # dev / prod configs
├── data_products/       # Data Mesh product cards (YAML)
├── docs/
│   ├── adr/             # Architecture Decision Records
│   └── architecture/    # Diagrams
├── tests/               # Unit + integration tests
└── .github/workflows/   # CI/CD pipelines
```

## Cost

- **Databricks:** ~$15-20 DBU for Phase 1 (from $400 trial credits)
- **AWS:** < $10/month (deferred to Phase 3 for Kinesis/EKS)
