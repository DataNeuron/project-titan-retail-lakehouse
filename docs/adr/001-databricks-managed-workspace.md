# ADR-001: Databricks-Managed Workspace

## Status
Accepted

## Context
We need a Databricks environment with Unity Catalog, DLT, and Premium features for building a production-grade lakehouse.

## Decision
Use the Databricks-managed Premium trial workspace ($400 credits) rather than deploying a customer-managed workspace in our own AWS account.

## Consequences

**Pros:**
- $400 free credits, zero AWS infrastructure cost
- Full Premium features (Unity Catalog, DLT, Model Serving)
- Instant setup, no VPC/S3 configuration needed

**Trade-offs:**
- Cannot use Terraform to create/manage the workspace itself
- Cannot VPC-peer with AWS services (Kinesis, etc.)
- Databricks manages the data plane

**Mitigations:**
- Terraform manages all resources INSIDE the workspace (catalogs, schemas, clusters, jobs)
- Streaming simulated with Auto Loader; actual Kinesis deferred to Phase 3 on AWS
- Production architecture documented as if customer-managed
