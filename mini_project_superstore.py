# Databricks notebook source
from pyspark.sql.functions import col, sum, avg, count, when, desc

df = spark.read.table("train")
df.show(5)
print(f"Total rows: {df.count()}")

# COMMAND ----------

from pyspark.sql.functions import count as cnt, when

null_counts = df.select([
    cnt(when(col(c).isNull(),c)).alias(c)
    for c in df.columns
])
null_counts.show()

df_clean = df.dropna(subset=["Sales","Order ID"])
df_clean = df_clean.fillna({"Ship Mode": "Unknown"})
print(f"After cleaning: {df_clean.count()}")

# COMMAND ----------

# Fix Sales type
df_clean = df_clean.withColumn("Sales",col("Sales").cast("double"))

# Rename columns — remove spaces
df_clean = df_clean.withColumnRenamed("Order ID", "order_id") \
                   .withColumnRenamed("Order Date", "order_date") \
                   .withColumnRenamed("Ship Mode", "ship_mode") \
                   .withColumnRenamed("Customer Name", "customer_name") \
                   .withColumnRenamed("Product Name", "product_name") \
                   .withColumnRenamed("Sub-Category", "sub_category")

df_clean.printSchema()

# COMMAND ----------

# Add sales category
df_clean = df_clean.withColumn("sales_category",
                               when(col("Sales")>1000,"High")
                               .when(col("Sales")>500,"Medium")
                               .otherwise("Low"))

# Add estimated profit
df_clean = df_clean.withColumn("estimated_profit",
                               col("Sales")*0.2)

df_clean.select("order_id","Sales","sales_category","estimated_profit").show(5)

# COMMAND ----------

# Summary by Region and Category
summary_df = df_clean.groupBy("Region","Category").agg(
    sum("Sales").alias("total_sales"),
    avg("Sales").alias("avg_sales"),
    count("order_id").alias("total_orders")
).orderBy(desc("total_sales"))

summary_df.show()

# COMMAND ----------

path = "/Volumes/workspace/practice/practice/mini_project_output"

summary_df.write.mode("overwrite").partitionBy("Region").parquet(path)

print("Written Successfully")

# Read back and verify
df_verify = spark.read.parquet(path)
df_verify.show()
print(f"Row count: {df_verify.count()}")