# PROJECT TITAN: AI-First Retail Lakehouse Platform
## Claude Project Knowledge File

---

## 1. WHO IS SHANMUKHA

### Background
- **Current Status:** Unemployed, actively job hunting for remote roles
- **Target Roles:** Sr Data Engineer ($130K-$170K), Data Architect ($140K-$180K), Databricks Data Engineer ($135K-$175K)
- **Stretch Roles:** Databricks Platform Engineer, MLOps Engineer, GenAI Data Engineer
- **Core Skills:** Python, SQL, ETL pipelines, data architecture (10+ years)
- **Experience:** ThermoFisher (Solutions Architect/Data Architect), Quest (Solutions Architect), Citizens Bank (Sr Data Engineer 2019+), Freddie Mac (SQL Developer 2012-2014)
- **Codes in:** Python and SQL primarily
- **Budget:** $10/month AWS, $400 Databricks Premium credits (14-day trial)
- **Work Style:** 12-hour days, wants to complete projects in 1-3 days per phase
- **GitHub:** https://github.com/DataNeuron

### Completed Projects
- **Project 1 (DONE):** Enterprise Workflow Agent on AWS (LangGraph, Bedrock, Terraform, MCP, Prometheus/Grafana)
- **Multimodal Medical RAG on GCP (in progress):** https://github.com/DataNeuron/multimodal-medical-rag-gcp

---

## 2. THE MASTER PLAN

### Monthly Roadmap
| Week | Project | Focus |
|------|---------|-------|
| Week 1 | **2A: Databricks + AWS** | Data Engineering (Phase 1) + Resume + Apply to jobs |
| Week 2 | **2B: Snowflake + AWS** | Same dataset, Snowflake ecosystem |
| Week 3 | Phase 2: ML layer on both projects | MLflow, models, serving |
| Week 4 | Phase 3-4: Agents + MLOps + GCP project starts | Full portfolio |

### Three Projects, Same Dataset, Three Ecosystems
| | Project 2A | Project 2B | Project 2C |
|---|---|---|---|
| **Platform** | Databricks + AWS | Snowflake + AWS | GCP Native |
| **Compute** | Databricks clusters | Snowflake Warehouses | BigQuery (serverless) |
| **Batch Ingestion** | Auto Loader | Snowpipe | GCS → BigQuery / Dataflow |
| **Streaming** | Auto Loader streaming mode (now), Kinesis later | Kinesis + Snowpipe Streaming | Pub/Sub + Dataflow |
| **Transformation** | DLT | dbt | dbt + Dataform |
| **Table Format** | Delta Lake + UniForm (Iceberg) | Iceberg (Snowflake) | BigQuery native + BigLake |
| **Governance** | Unity Catalog | Snowflake Horizon | Dataplex + Data Catalog |
| **ML** | MLflow + Spark ML | Snowpark ML | Vertex AI + BQML |
| **Agents** | LangGraph + Bedrock | Cortex AI | Vertex AI Agent Builder |
| **IaC** | Terraform (databricks provider) | Terraform (snowflake provider) | Terraform (google provider) |
| **Container/K8s** | EKS + Docker | Snowpark Container Services | GKE + Docker |
| **CI/CD** | GitHub Actions | GitHub Actions | GitHub Actions |

### 4 Phases Per Project (Layered Approach)
| Phase | Focus | Days | What Gets Built |
|-------|-------|------|-----------------|
| **Phase 1** | Data Engineering | 1-3 | Ingestion, DLT, Delta Lake, Star Schema, Unity Catalog, Data Mesh, CI/CD |
| **Phase 2** | ML Engineering | 4-6 | XGBoost forecasting, segmentation, MLflow, Feature Store, model serving |
| **Phase 3** | AI/Agent Engineering | 7-9 | 4 agents, RAG, Vector Search, LangGraph, Bedrock, Guardrails |
| **Phase 4** | MLOps/LLMOps | 10-12 | A/B testing, monitoring, LLM eval, cost tracking, documentation |

### Platform Engineering (Month 4+, NOT now)
- Deferred to after 3-4 months of building across all platforms
- Will add: Terraform workspace automation, cluster policies, RBAC, observability dashboards
- By then it's "formalizing what you already know" not "learning from zero"

---

## 3. PROJECT TITAN ARCHITECTURE (Databricks + AWS)

### Architectural Philosophy
**"Decoupled Intelligence, Unified Governance."**
Build a governed "Memory" (Lakehouse) once, so multiple "Brains" (Agents) can use it without duplicating work.

### Dataset
- **Source:** Kaggle Online Retail II (UCI) — https://www.kaggle.com/datasets/mashlyn/online-retail-ii-uci
- **Size:** 1.06 million rows, real UK e-commerce transactions (2009-2011)
- **Columns:** Invoice, StockCode, Description, Quantity, InvoiceDate, Price, Customer ID, Country
- **Why chosen:** Real data (not synthetic), messy (nulls, dupes, cancellations), rich enough for star schema, 38+ countries
- **Download method:** Databricks notebook using Kaggle API → directly to Unity Catalog Volume (100% cloud-native, no local download)

### Environment
- **Databricks Workspace:** https://dbc-55ff4c82-6b83.cloud.databricks.com
- **Databricks Region:** us-east-2 (Ohio) — Databricks-managed (not in user's AWS account)
- **AWS Region:** us-east-1 (N. Virginia) — for Kinesis, EKS, and other AWS resources later
- **Databricks Credits:** $400 Premium trial
- **AWS Budget:** $10/month max

### Data Mesh — 3 Domains
| Domain | Owns | Data Products |
|--------|------|---------------|
| **Sales** | fact_sales, dim_time, revenue metrics | Monthly revenue report, daily sales feed, top products |
| **Customer** | dim_customer (SCD Type 2), segmentation, RFM | Customer 360, churn predictions, RFM scores |
| **Product** | dim_product, dim_geography, stock metrics | Product catalog, demand forecast, stock alerts |

Each domain gets: own Unity Catalog catalog + schemas (bronze/silver/gold), own access grants, own data quality rules, own data product card (YAML).

### Data Fabric — Unity Catalog as the Fabric Layer
- **ABAC:** Tag PII columns → auto-mask across tables, vectors, and agents
- **Lineage:** Bronze → Silver → Gold → Vector Index (automatic tracking)
- **Discovery:** Searchable catalog across all domains
- **UniForm:** Delta tables with Iceberg metadata → AWS Athena/Glue can read directly (zero-copy)

---

## 4. PHASE 1 ARCHITECTURE: THE AI-FIRST DATA ENGINE

### Ingestion Layer
```
Kaggle CSV → Databricks Volume (batch, one-time)
Auto Loader → Bronze tables (batch + streaming mode)
  - cloudFiles.schemaEvolutionMode = "addNewColumns"
  - Schema-on-Read: accept all data, transform later
Future: Kinesis → Spark Structured Streaming (Phase 2-3)
```

### DLT Pipeline: Dual Processing
**A. SQL Pipeline (Facts) — Bronze → Silver → Gold**
- Bronze: Raw CSV → Delta tables (partitioned by ingestion_date)
- Silver: Clean, dedupe, validate, type-cast
- Gold: Star schema with aggregated metrics

**B. Knowledge Pipeline (Vectors) — for Phase 3**
- Chunking: Product descriptions → 500-token semantic chunks
- Vectorization: Databricks Vector Search (embed once, read everywhere)
- Setup structure in Phase 1, implement in Phase 3

### Quality Firewall (DLT Expectations)
```python
@dlt.expect_or_drop("valid_invoice", "Invoice IS NOT NULL")
@dlt.expect_or_drop("valid_description", "length(Description) > 0")
@dlt.expect("positive_quantity", "Quantity > 0")  # warn, don't drop (could be returns)
@dlt.expect("positive_price", "Price > 0")  # warn, don't drop (could be adjustments)
```

### Star Schema (Gold Layer)
```
              ┌──────────────┐
              │  dim_time     │
              │  (date, year, │
              │   month, day, │
              │   hour, dow,  │
              │   is_weekend) │
              └──────┬───────┘
                     │
┌──────────────┐     │     ┌──────────────────┐
│ dim_product   │     │     │ dim_geography     │
│ (stock_code,  ├─────┼─────┤ (country, region) │
│  description, │     │     └──────────────────┘
│  category)    │     │
└──────────────┘     │
                     │
              ┌──────┴───────┐
              │  fact_sales   │
              │  (invoice,    │
              │   customer_key│
              │   product_key,│
              │   time_key,   │
              │   geo_key,    │
              │   quantity,   │
              │   unit_price, │
              │   total_amount│
              │   is_return)  │
              └──────┬───────┘
                     │
              ┌──────┴───────┐
              │ dim_customer  │
              │ (customer_id, │
              │  country,     │
              │  first_purch, │
              │  SCD Type 2:  │
              │  valid_from,  │
              │  valid_to,    │
              │  is_current)  │
              └──────────────┘
```

### SCD Type 2 Implementation
- Delta Lake MERGE for dim_customer
- Track country changes over time
- valid_from, valid_to, is_current flags
- Interview talking point: "I implemented slowly changing dimensions using Delta Lake MERGE operations"

### Delta Lake Features to Demonstrate
- Schema evolution (addNewColumns via Auto Loader)
- Time travel (`SELECT * FROM table VERSION AS OF 3`)
- OPTIMIZE + Z-ORDER (on frequently queried columns)
- VACUUM (cleanup old files)
- UniForm (Delta + Iceberg metadata for AWS interop)

### Streaming Simulation
- Auto Loader in streaming mode reads from Volume as new files arrive
- Simulate by dropping CSV files in batches into the Volume
- Same code pattern as production Kinesis → Structured Streaming
- Future: Replace with actual Kinesis when we add AWS components

---

## 5. PHASE 2 ARCHITECTURE: ML LAYER (Days 4-6, LATER)

### Training on Databricks (data stays in lakehouse)
- Gold tables → Feature Store (Unity Catalog)
- XGBoost: Sales/demand forecasting (time series on fact_sales)
- Customer Segmentation: RFM-based clustering on dim_customer + fact_sales
- MLflow: experiment tracking, model registry in Unity Catalog

### 3 Serving Options (compare trade-offs)
1. **Databricks Model Serving** — scale-to-zero, simple, data stays in lakehouse
2. **SageMaker Endpoint** — export model → S3 → deploy (shows AWS ML knowledge)
3. **Docker + EKS** — FastAPI container, full control, portable

### Drift Detection + Retraining
- Scheduled Databricks Job monitors model performance
- Automated retraining pipeline when drift detected
- Human approval gate before promoting new model

---

## 6. PHASE 3 ARCHITECTURE: AGENT ECOSYSTEM (Days 7-9, LATER)

### 4 Agents (each maps to a Data Mesh domain)
1. **Sales Analytics Agent** — NL queries → SQL → Gold tables → answer with charts
2. **Customer Insights Agent** — uses segmentation model + Vector Search for customer 360
3. **Inventory/Demand Agent** — monitors stock patterns, predicts demand, alerts
4. **Data Quality Agent** — monitors DLT pipeline health, schema drift, alerts

### Agent Infrastructure
- **Orchestrator:** LangGraph on EKS (portable, known from Project 1)
- **LLM:** AWS Bedrock (Claude)
- **Short-term memory:** DynamoDB (free tier)
- **Long-term memory:** Databricks Vector Search (write once, read everywhere)
- **SQL Tool:** Lambda → databricks-sql-connector → Gold tables
- **Safety:** Bedrock Guardrails + input/output validation
- **Governance Handshake:** Agent IAM Role → UC Service Principal → OAuth M2M → user token passthrough

---

## 7. PHASE 4: MLOps/LLMOps (Days 10-12, LATER)

- Model performance monitoring (scheduled Databricks Tasks)
- A/B testing via serving endpoints
- LLM evaluation (Cortex output quality tracking)
- Cost tracking (DBU spend, token usage per agent)
- Full CI/CD: Terraform + DLT + model deployment via GitHub Actions
- Architecture diagrams (Mermaid)
- Blog posts for LinkedIn visibility

---

## 8. TECHNICAL DECISIONS (ADRs)

### ADR-001: Why Databricks-managed workspace (not self-deployed)
- **Decision:** Use Databricks-managed trial workspace
- **Reason:** $400 free credits, zero AWS infra cost, full Premium features
- **Trade-off:** Can't use Terraform to create workspace, can't VPC-peer with Kinesis
- **Mitigation:** Terraform manages resources INSIDE workspace. Streaming simulated with Auto Loader.

### ADR-002: Why Online Retail II dataset
- **Decision:** Kaggle Online Retail II (UCI)
- **Reason:** Real data (not synthetic), 1M+ rows, messy (good for DQ demos), rich columns for star schema, 38+ countries for dim_geography
- **Trade-off:** Not fraud detection (less ML-sexy)
- **Mitigation:** Sales forecasting and customer segmentation are equally valid ML use cases

### ADR-003: Why Data Mesh with 3 domains from 1 dataset
- **Decision:** Split into sales, customer, product domains
- **Reason:** Demonstrates organizational pattern, maps to real enterprise structure
- **Trade-off:** Artificial for a single dataset
- **Mitigation:** The Terraform/UC structure is identical to production multi-team setup

### ADR-004: Why dual pipeline (SQL + Knowledge)
- **Decision:** Process structured data for analytics AND unstructured for AI in parallel
- **Reason:** "AI-first architecture" — vectorize once, agents read everywhere
- **Trade-off:** More complexity
- **Mitigation:** Knowledge pipeline structure set up in Phase 1, actual vectorization in Phase 3

### ADR-005: Why train on Databricks, serve on 3 platforms
- **Decision:** MLflow on Databricks for training, compare Databricks Serving vs SageMaker vs EKS
- **Reason:** Zero data movement for training, shows multi-platform serving knowledge
- **Trade-off:** More work than single serving option
- **Mitigation:** Great interview story ("I compared three serving approaches")

---

## 9. INFRASTRUCTURE DETAILS

### Databricks Workspace
- **URL:** https://dbc-55ff4c82-6b83.cloud.databricks.com
- **Org ID:** 7474650069307871
- **Region:** us-east-2
- **Type:** Databricks-managed (Premium trial)
- **Credits:** $400
- **Warehouse:** Serverless Starter Warehouse (already provisioned)

### AWS Account
- **Region:** us-east-1 (N. Virginia)
- **Used for (later):** Kinesis, EKS, ECR, SageMaker, Lambda, DynamoDB, S3

### GitHub
- **Org:** DataNeuron
- **Repo (to create):** retail-lakehouse-databricks-aws

### Kaggle
- **API token:** kaggle.json (downloaded, stored locally)
- **Dataset:** mashlyn/online-retail-ii-uci

---

## 10. COST MANAGEMENT

### Databricks (from $400 credits)
- Use single-node clusters (no workers) for development
- Terminate clusters immediately after use
- Use Serverless SQL Warehouse (auto-stops)
- Estimated Phase 1 cost: ~$15-20 in DBUs

### AWS (from $10/month budget)
- Kinesis: defer to Phase 2-3
- EKS: defer to Phase 3 (few hours only)
- S3/Lambda: minimal cost
- Use free tiers where possible (DynamoDB, Lambda)

---

## 11. CLAUDE TOOLS USAGE

### Claude Code (Terminal Agent)
- Writing Terraform modules
- Writing DLT notebooks (Python/SQL)
- Debugging errors (paste error → fix → re-run loop)
- Git operations
- CI/CD YAML generation
- Data product card generation

### Claude Chat (This Project)
- Architecture decisions
- Code review before deploying
- Interview prep and mock interviews
- Resume writing
- Concept explanations
- Planning next steps

### Claude Skills (Project Knowledge)
- This file (PROJECT_TITAN_KNOWLEDGE.md) — full context across all conversations
- Architecture diagrams and ADRs
- Resume and interview prep materials

### Workflow Pattern
| Time | Activity | Claude Tool |
|------|----------|-------------|
| Hour 1 | Plan day's tasks | Claude Chat |
| Hour 2-5 | Build infrastructure + pipelines | Claude Code |
| Hour 5 | Architecture decisions / blockers | Claude Chat |
| Hour 6-9 | Continue building + testing | Claude Code |
| Hour 9-10 | Review code + documentation | Claude Code + Chat |
| Hour 10-11 | Resume + job applications | Claude Chat |
| Hour 11-12 | Interview prep + commit + plan tomorrow | Claude Chat |

---

## 12. INTERVIEW STORIES

### Story 1: Data Engineer / Architect
> "I built a streaming retail lakehouse on Databricks with DLT, Delta Lake, and Unity Catalog. The pipeline ingests 1M+ transactions through a Bronze→Silver→Gold medallion architecture with DLT Expectations as a quality firewall. I implemented a star schema with SCD Type 2 customer dimensions using Delta Lake MERGE. The platform is organized as a Data Mesh with three domain catalogs (sales, customer, product), each with its own governance via Unity Catalog ABAC policies. UniForm enables AWS tools like Athena to read Delta tables via Iceberg metadata. Everything deployed with Terraform and CI/CD through GitHub Actions across dev/test/prod."

### Story 2: Multi-platform (after all 3 projects)
> "I built the same retail analytics platform on three stacks — Databricks+AWS, Snowflake+AWS, and GCP native with BigQuery. Same dataset, same star schema, same ML models, same AI agents. I can tell you exactly when to choose each: Databricks for heavy Spark workloads and unified ML/data, Snowflake for SQL-heavy teams with governance needs, GCP BigQuery for serverless scale and Vertex AI integration."

---

## 13. RESUME FOCUS

### Version 1: Sr Data Engineer / Data Architect
- Lead with ThermoFisher + Citizens Bank experience
- Emphasize Python/SQL/ETL/data pipelines/data modeling/AWS
- Project 1 as bonus: "Built enterprise automation with Terraform, AWS Bedrock"
- Project 2A: "Built streaming lakehouse with DLT, Delta Lake, Unity Catalog, star schema"

### Version 2: Databricks Engineer
- Lead with "Data Architect building scalable data platforms"
- Emphasize Terraform/infrastructure automation/governance
- Project 2A: "Databricks lakehouse with Unity Catalog governance, Data Mesh, Terraform automation"

### Where to Apply (Remote)
- LinkedIn (Easy Apply), Indeed, Built In, Dice, Otta
- Search: "remote data engineer databricks", "remote data architect AWS", "remote data engineer terraform"
- Target: 10 applications per day while building

---

## 14. KEY RULES FOR CLAUDE

1. **Everything is cloud-native.** No local processing. Terminal is only for running Terraform/CLI commands against cloud.
2. **$10 AWS budget, $400 Databricks credits.** Be cost-conscious. Terminate resources immediately after use.
3. **Speed over perfection.** Ship working code, iterate later. 12-hour days, 3-day sprints.
4. **Python and SQL only.** No Scala, no Java unless absolutely necessary.
5. **Document everything.** Every architectural decision gets an ADR. Every pipeline gets a README.
6. **Interview-first thinking.** Every technical choice should have an interview story.
7. **Data engineering is the star.** ML/Agents/MLOps are supporting features, not the focus of Phase 1.
8. **Data Mesh + Data Fabric in every project.** 3 domains, domain-aligned catalogs, data product cards.
9. **Same dataset across all 3 projects.** Online Retail II. Same star schema. Different tools.
10. **Phase 1 first. Always.** Don't jump to agents or ML until the data engine is solid.
