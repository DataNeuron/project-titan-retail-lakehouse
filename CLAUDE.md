# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

**Project Titan** is an AI-first retail lakehouse platform built on Databricks + AWS. It uses the Kaggle Online Retail II dataset (1.06M rows of UK e-commerce transactions, 2009-2011) to demonstrate production-grade data engineering, ML, and AI agent architecture.

The project follows a phased approach:
- **Phase 1** (current): Data Engineering — Ingestion, DLT, Star Schema, Unity Catalog, Data Mesh
- **Phase 2**: ML — XGBoost forecasting, customer segmentation, MLflow
- **Phase 3**: AI Agents — 4 LangGraph agents with Bedrock + Vector Search
- **Phase 4**: MLOps/LLMOps — Monitoring, A/B testing, cost tracking

## Key Constraints

- **Cloud-native only.** No local data processing. Terminal is for Terraform/CLI commands against cloud services.
- **Budget:** $10/month AWS, $400 Databricks Premium trial credits. Terminate clusters immediately after use.
- **Python and SQL only.** No Scala or Java.
- **Phase 1 first.** Don't jump to agents or ML until the data engine is solid.

## Build & Lint Commands

```bash
# Python linting (CI uses Python 3.11)
pip install ruff black pytest
ruff check src/ tests/ --ignore E501
black --check src/ tests/

# Format Python code
black src/ tests/

# Terraform
terraform fmt -check -recursive terraform/
cd terraform/environments/dev && terraform init -backend=false && terraform validate
```

CI runs on push/PR to `main` via `.github/workflows/ci.yml` with two jobs: `lint-and-validate` (ruff + black) and `terraform-validate` (fmt + validate on dev environment).

## Architecture

### Medallion Architecture (Bronze → Silver → Gold)

Notebooks follow a numbered convention mapping to pipeline stages:
- `notebooks/00_setup/` — One-time setup (Kaggle download, domain catalog creation)
- `notebooks/01_bronze/` — Raw ingestion via Auto Loader into Delta tables
- `notebooks/02_silver/` — Cleaning, dedup, type-casting, validation
- `notebooks/03_gold/` — Star schema fact/dimension tables, aggregations
- `notebooks/04_quality/` — DLT Expectations quality reports

### Data Mesh — 3 Domain Catalogs

Each domain has its own Unity Catalog catalog with bronze/silver/gold schemas:

| Domain | Catalog | Owns |
|--------|---------|------|
| Sales | `retail_sales` | fact_sales, dim_time, revenue metrics |
| Customer | `retail_customer` | dim_customer (SCD Type 2), segmentation, RFM |
| Product | `retail_product` | dim_product, dim_geography, stock metrics |

Domain structure is created in `notebooks/00_setup/setup_domain_catalogs.py`.

### Star Schema (Gold Layer)

- **fact_sales**: invoice, customer_key, product_key, time_key, geo_key, quantity, unit_price, total_amount, is_return
- **dim_time**: date, year, month, day, hour, day_of_week, is_weekend
- **dim_customer**: SCD Type 2 with valid_from, valid_to, is_current (Delta MERGE)
- **dim_product**: stock_code, description, category
- **dim_geography**: country, region

### Key Patterns

- **Auto Loader** with `cloudFiles.schemaEvolutionMode = "addNewColumns"` for ingestion
- **DLT Expectations** as quality firewall: `expect_or_drop` for nulls, `expect` (warn only) for quantity/price validation
- **UniForm**: Delta tables emit Iceberg metadata so AWS Athena/Glue can read them (zero-copy)
- **Data Product Cards**: YAML definitions in `data_products/<domain>/data_product_card.yaml`
- **ADRs**: Architecture decision records in `docs/adr/`

### Infrastructure (Terraform)

```
terraform/
├── environments/
│   ├── dev/
│   └── prod/
└── modules/
    ├── cluster/          # Databricks cluster config
    ├── jobs/             # DLT job definitions
    └── unity_catalog/    # Catalogs, schemas, grants
```

Uses the `databricks/databricks` Terraform provider. Workspace is Databricks-managed (us-east-2), not self-deployed.

### DLT Pipelines (src/dlt/)

Dual pipeline design:
1. **SQL Pipeline** (Facts): Bronze → Silver → Gold structured analytics
2. **Knowledge Pipeline** (Vectors): Product descriptions → chunks → Vector Search (Phase 3)

### Environment

- **Databricks Region:** us-east-2 (Ohio) — managed workspace
- **AWS Region:** us-east-1 (N. Virginia) — for Kinesis, EKS, etc. in later phases
- **Dataset:** `mashlyn/online-retail-ii-uci` on Kaggle, downloaded via `notebooks/00_setup/download_kaggle_dataset.py` directly to Unity Catalog Volume
