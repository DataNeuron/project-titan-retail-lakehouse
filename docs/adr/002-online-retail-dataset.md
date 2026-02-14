# ADR-002: Online Retail II Dataset

## Status
Accepted

## Context
Need a dataset that is real (not synthetic), messy (demonstrates data quality), and rich enough for star schema modeling, ML, and multi-country analytics.

## Decision
Use the Kaggle Online Retail II (UCI) dataset — 1.06M rows of real UK e-commerce transactions (2009–2011).

## Consequences

**Pros:**
- Real transactional data from a UK retailer
- Messy: nulls, duplicates, cancellations (Invoice starts with 'C'), negative quantities
- 38+ countries → supports dim_geography
- Rich enough for star schema (fact_sales + 4 dimensions)
- Same dataset used across all 3 project variants (Databricks, Snowflake, GCP)

**Trade-offs:**
- Not a fraud detection dataset (less ML-flashy)
- Historical data only (2009–2011)

**Mitigations:**
- Sales forecasting and customer segmentation are core enterprise ML use cases
- Streaming simulated by batch-dropping CSVs into Auto Loader
