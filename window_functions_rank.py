# Databricks notebook source
from pyspark.sql.functions import col, rank, dense_rank, row_number, lag, lead
from pyspark.sql.window import Window

df = spark.read.table("train")
df_clean = df.withColumn("Sales",col("Sales").cast("double"))

# COMMAND ----------

# Task 1 — rank, dense_rank, row_number
# Rank orders within each Region by Sales descending
# Show Region, Sales, rank, dense_rank, row_number
# Show top 5 rows
window_spec = Window.partitionBy("Region").orderBy(col("Sales").desc())

df_task1 = df_clean.withColumn("rank",rank().over(window_spec))\
                    .withColumn("dense_rank",dense_rank().over(window_spec))\
                    .withColumn("row_number",row_number().over(window_spec))

df_task1.select("Region", "Sales", "rank", "dense_rank", "row_number").show(5)

# COMMAND ----------

# Task 2 — lag and lead
# Within each Region ordered by Order Date
# Show current sale, previous sale, next sale
# Show Region, Order Date, Sales, prev_sale, next_sale

window_spec2 = Window.partitionBy("Region").orderBy("Order Date")

df_task2 = df_clean.withColumn("prev_sale",lag("Sales").over(window_spec2))\
                    .withColumn("next_sale",lead("Sales").over(window_spec2))

df_task2.select("Region", "Order Date", "Sales", "prev_sale", "next_sale").show(5)

# COMMAND ----------

# Task 3 — practical question
# Find orders where Sales is higher than previous order
# in the same Region
# Hint: use lag, then filter where Sales > prev_sale
df_task3 = df_task2.filter(col("Sales") > col("prev_sale"))

df_task3.select("Region", "Order Date", "Sales", "prev_sale").show(5)