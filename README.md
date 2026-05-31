# Data Engineering Portfolio

## Mini Project 1 — Superstore ETL Pipeline
**Tools:** PySpark, Databricks, Delta Lake

**Pipeline:**
- Source: Superstore sales dataset
- Cleaned nulls and fixed data types
- Added derived columns (sales_category, estimated_profit)
- Aggregated by Region and Category
- Written as partitioned parquet to Unity Catalog volume

**Key operations:** dropna, fillna, withColumn, groupBy, 
                    partitionBy, parquet write/read
