# Databricks notebook source
from pyspark.sql.functions import col, sum as spark_sum
from pyspark.sql.window import Window

df = spark.read.table("train")
df_clean = df.withColumn("Sales",col("Sales").cast("Double"))

# COMMAND ----------

window_running = Window.partitionBy("Region").orderBy("Order Date").rowsBetween(Window.unboundedPreceding,Window.currentRow)

df_running = df_clean.withColumn("running_total",spark_sum("Sales").over(window_running))

df_running.select("Region","Order Date","Sales","running_total").show(10)

# COMMAND ----------

# 3 row moving average within each Region
window_moving = Window.partitionBy("Region").orderBy("Order Date").rowsBetween(-2,0)

df_moving = df_clean.withColumn("moving_avg",spark_sum("Sales").over(window_moving)/3)

df_moving.select("Region", "Order Date", "Sales", "moving_avg").show(10)

# COMMAND ----------

# Task 1:
# Running total of Sales within each Category
# Ordered by Order Date
# Show Category, Order Date, Sales, running_total
window_running2 = Window.partitionBy("Category").orderBy("Order Date").rowsBetween(Window.unboundedPreceding,Window.currentRow)

df_task1 = df_clean.withColumn("running_total",spark_sum("Sales").over(window_running2))

df_task1.select("Category","Order Date","Sales","running_total").show(10)

# COMMAND ----------

# Task 2:
# 3 row moving average of Sales within each Region
# But this time use avg() instead of sum()/3
# from pyspark.sql.functions import avg
# Hint: same window spec, just different function

from pyspark.sql.functions import avg

df_task2 = df_clean.withColumn("moving_avg",avg("Sales").over(window_moving))

df_task2.select("Region", "Order Date", "Sales", "moving_avg").show(10)

# COMMAND ----------

# Task 3:
# Find orders where running total crossed 10000
# within each Region
# Filter where running_total > 10000
# Show first 5 per Region
from pyspark.sql.functions import row_number
window_rn = Window.partitionBy("Region").orderBy("Order Date")

df_task3 = df_running.filter(col("running_total") > 10000) \
                     .withColumn("rn", row_number().over(window_rn)) \
                     .filter(col("rn") <= 5) \
                     .select("Region", "Order Date", "Sales", "running_total") \
                     .orderBy("Region", "Order Date")

df_task3.show(20)

# COMMAND ----------

