# Databricks notebook source
# COMMAND ----------

%pip install sentence-transformers -q
dbutils.library.restartPython()

# COMMAND ----------

CATALOG = "retail_lakehouse"
GOLD_FACT = f"{CATALOG}.gold.fact_sales"
GOLD_PRODUCT = f"{CATALOG}.gold.dim_product"
GOLD_CUSTOMER = f"{CATALOG}.gold.dim_customer"
CUSTOMER_SEGMENTS = f"{CATALOG}.models.customer_segments"

print("Source tables:")
print(f"  {GOLD_FACT}")
print(f"  {GOLD_PRODUCT}")
print(f"  {GOLD_CUSTOMER}")
print(f"  {CUSTOMER_SEGMENTS}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Create Product Embeddings for Vector Search

# COMMAND ----------

from pyspark.sql.functions import col
import pandas as pd

df_products = spark.table(GOLD_PRODUCT)
print(f"Total products: {df_products.count():,}")

df_products_sample = df_products.limit(100).toPandas()
print(f"Using {len(df_products_sample)} products for demo")
df_products_sample.head()

# COMMAND ----------

# COMMAND ----------

from pyspark.sql.functions import col
import pandas as pd

df_products = spark.table("retail_lakehouse.gold.dim_product")
print(f"Total products: {df_products.count():,}")

df_products_sample = df_products.limit(100).toPandas()
print(f"Using {len(df_products_sample)} products for demo")
df_products_sample.head()

# COMMAND ----------

from sentence_transformers import SentenceTransformer

model = SentenceTransformer('all-MiniLM-L6-v2')

descriptions = df_products_sample['description'].fillna('').tolist()
embeddings = model.encode(descriptions)

print(f"✅ Generated embeddings")
print(f"   Shape: {embeddings.shape}")
print(f"   Dimensions: {embeddings.shape[1]}")

# COMMAND ----------

# COMMAND ----------

import numpy as np

df_products_sample['embedding'] = embeddings.tolist()

print("✅ Added embeddings to products DataFrame")
df_products_sample[['product_key', 'stock_code', 'description']].head()

# COMMAND ----------

CATALOG = "retail_lakehouse"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.vectors")

df_embeddings_spark = spark.createDataFrame(df_products_sample[['product_key', 'stock_code', 'description', 'embedding']])

vector_table = f"{CATALOG}.vectors.product_embeddings"
df_embeddings_spark.write.format("delta").mode("overwrite").saveAsTable(vector_table)

print(f"✅ Saved embeddings: {vector_table}")
print(f"   Rows: {spark.table(vector_table).count():,}")

# COMMAND ----------

def semantic_search(query, top_k=5):
    query_embedding = model.encode([query])[0]
    
    df_vectors = spark.table(vector_table).toPandas()
    
    embeddings_matrix = np.array(df_vectors['embedding'].tolist())
    
    similarities = np.dot(embeddings_matrix, query_embedding)
    
    top_indices = np.argsort(similarities)[-top_k:][::-1]
    
    results = df_vectors.iloc[top_indices][['stock_code', 'description']].copy()
    results['similarity'] = similarities[top_indices]
    
    return results

# COMMAND ----------

query = "christmas decorations"
results = semantic_search(query, top_k=5)

print(f"🔍 Search: '{query}'")
print("\nTop 5 Results:")
print(results.to_string(index=False))

# COMMAND ----------

# COMMAND ----------

# MAGIC %md
# MAGIC ## Agent 1: Sales Analytics Agent

# COMMAND ----------

class SalesAnalyticsAgent:
    def __init__(self, catalog):
        self.catalog = catalog
        self.fact_table = f"{catalog}.gold.fact_sales"
        
    def get_total_revenue(self):
        query = f"SELECT SUM(total_amount) as total_revenue FROM {self.fact_table}"
        result = spark.sql(query).collect()[0]['total_revenue']
        return f"Total Revenue: ${result:,.2f}"
    
    def get_top_products(self, top_n=5):
        query = f"""
        SELECT p.description, SUM(f.total_amount) as revenue
        FROM {self.fact_table} f
        JOIN {self.catalog}.gold.dim_product p ON f.product_key = p.product_key
        GROUP BY p.description
        ORDER BY revenue DESC
        LIMIT {top_n}
        """
        df = spark.sql(query).toPandas()
        return df
    
    def get_revenue_by_country(self, top_n=10):
        query = f"""
        SELECT g.country, SUM(f.total_amount) as revenue
        FROM {self.fact_table} f
        JOIN {self.catalog}.gold.dim_geography g ON f.geography_key = g.geography_key
        GROUP BY g.country
        ORDER BY revenue DESC
        LIMIT {top_n}
        """
        df = spark.sql(query).toPandas()
        return df

CATALOG = "retail_lakehouse"
sales_agent = SalesAnalyticsAgent(CATALOG)
print("✅ Sales Analytics Agent created")

# COMMAND ----------

print("📊 SALES ANALYTICS AGENT TEST")
print("="*60)
print(sales_agent.get_total_revenue())
print("\nTop 5 Products:")
print(sales_agent.get_top_products().to_string(index=False))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Agent 2: Customer Insights Agent

# COMMAND ----------

class CustomerInsightsAgent:
    def __init__(self, catalog):
        self.catalog = catalog
        self.segments_table = f"{catalog}.models.customer_segments"
        
    def get_segment_summary(self):
        query = f"""
        SELECT 
            segment,
            COUNT(*) as customer_count,
            ROUND(AVG(recency), 2) as avg_recency,
            ROUND(AVG(frequency), 2) as avg_frequency,
            ROUND(AVG(monetary), 2) as avg_monetary
        FROM {self.segments_table}
        GROUP BY segment
        ORDER BY avg_monetary DESC
        """
        df = spark.sql(query).toPandas()
        return df
    
    def get_vip_customers(self, segment_id=3):
        query = f"""
        SELECT customer_id, recency, frequency, monetary
        FROM {self.segments_table}
        WHERE segment = {segment_id}
        ORDER BY monetary DESC
        """
        df = spark.sql(query).toPandas()
        return df

customer_agent = CustomerInsightsAgent(CATALOG)
print("✅ Customer Insights Agent created")

# COMMAND ----------

print("👥 CUSTOMER INSIGHTS AGENT TEST")
print("="*60)
print("Segments:")
print(customer_agent.get_segment_summary().to_string(index=False))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Agent 3: Product Discovery Agent

# COMMAND ----------

class ProductDiscoveryAgent:
    def __init__(self):
        pass
        
    def find_products(self, query, top_k=5):
        results = semantic_search(query, top_k)
        return results

product_agent = ProductDiscoveryAgent()
print("✅ Product Discovery Agent created")

# COMMAND ----------

print("🔍 PRODUCT DISCOVERY AGENT TEST")
print("="*60)
print("Search: 'kitchen items'")
print(product_agent.find_products("kitchen items", 5).to_string(index=False))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Agent 4: Data Quality Monitor Agent

# COMMAND ----------

from pyspark.sql.functions import col

class DataQualityAgent:
    def __init__(self, catalog):
        self.catalog = catalog
        self.silver_table = f"{catalog}.silver.silver_retail_clean"
        
    def check_data_freshness(self):
        query = f"SELECT MAX(invoice_date) as latest_date FROM {self.silver_table}"
        result = spark.sql(query).collect()[0]['latest_date']
        return f"Latest data: {result}"
    
    def check_anomalies(self):
        query = f"""
        SELECT 
            COUNT(CASE WHEN quantity <= 0 THEN 1 END) as negative_qty,
            COUNT(CASE WHEN price <= 0 THEN 1 END) as negative_price,
            COUNT(*) as total_rows
        FROM {self.silver_table}
        """
        df = spark.sql(query).toPandas()
        return df

quality_agent = DataQualityAgent(CATALOG)
print("✅ Data Quality Agent created")

# COMMAND ----------

print("🔍 DATA QUALITY AGENT TEST")
print("="*60)
print(quality_agent.check_data_freshness())
print("\nAnomalies:")
print(quality_agent.check_anomalies().to_string(index=False))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Multi-Agent Orchestration

# COMMAND ----------

def multi_agent_report():
    print("="*80)
    print("🤖 MULTI-AGENT RETAIL INTELLIGENCE REPORT")
    print("="*80)
    
    print("\n📊 SALES (Sales Agent)")
    print("-"*60)
    print(sales_agent.get_total_revenue())
    print("\nTop 3 Products:")
    print(sales_agent.get_top_products(3).to_string(index=False))
    
    print("\n\n👥 CUSTOMERS (Customer Agent)")
    print("-"*60)
    print(customer_agent.get_segment_summary().to_string(index=False))
    
    print("\n\n🔍 TRENDING (Product Agent)")
    print("-"*60)
    print("Search: 'gifts'")
    print(product_agent.find_products("gifts", 3).to_string(index=False))
    
    print("\n\n✅ DATA HEALTH (Quality Agent)")
    print("-"*60)
    print(quality_agent.check_data_freshness())
    
    print("\n" + "="*80)

multi_agent_report()

# COMMAND ----------

print("="*80)
print("🎯 PHASE 3 COMPLETE!")
print("="*80)
print("\n✅ What You Built:")
print("  • Vector Search (100 products, 384 dimensions)")
print("  • Agent 1: Sales Analytics")
print("  • Agent 2: Customer Insights")
print("  • Agent 3: Product Discovery (semantic search)")
print("  • Agent 4: Data Quality Monitor")
print("  • Multi-Agent Report")
print("\n📊 Ready for Phase 4: MLOps & Production Deployment")
print("="*80)