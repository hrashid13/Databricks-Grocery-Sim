# Databricks notebook source
# MAGIC %md
# MAGIC # Gold Layer — Business Aggregations
# MAGIC Pre-aggregated analytical tables built on the Silver layer.
# MAGIC These tables are optimized for reporting, dashboards, and stakeholder analysis.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark.sql("CREATE DATABASE IF NOT EXISTS grocery.gold")

fact    = spark.table("grocery.silver.fact_sales")
product = spark.table("grocery.silver.dim_product")
emp     = spark.table("grocery.silver.dim_employee")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Daily Revenue and Profit Summary

# COMMAND ----------

daily_summary = (fact
    .groupBy("simulated_day")
    .agg(
        F.round(F.sum("revenue"), 2).alias("total_revenue"),
        F.round(F.sum("cost"), 2).alias("total_cost"),
        F.round(F.sum("profit"), 2).alias("total_profit"),
        F.sum("quantity_sold").alias("total_units_sold"),
        F.countDistinct("source_transaction_id").alias("total_transactions"),
        F.round(F.avg("profit_margin_pct"), 2).alias("avg_profit_margin_pct"),
    )
    .withColumn("revenue_per_transaction",
        F.round(F.col("total_revenue") / F.col("total_transactions"), 2))
    .withColumn("_gold_created_at", F.current_timestamp())
    .orderBy("simulated_day"))

(daily_summary.write.format("delta").mode("overwrite").saveAsTable("grocery.gold.daily_summary"))

print(f"daily_summary: {daily_summary.count():,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Category Performance

# COMMAND ----------

category_performance = (fact
    .groupBy("category", "subcategory")
    .agg(
        F.round(F.sum("revenue"), 2).alias("total_revenue"),
        F.round(F.sum("profit"), 2).alias("total_profit"),
        F.sum("quantity_sold").alias("total_units_sold"),
        F.round(F.avg("profit_margin_pct"), 2).alias("avg_profit_margin_pct"),
        F.countDistinct("source_transaction_id").alias("total_transactions"),
    )
    .withColumn("revenue_rank",
        F.rank().over(Window.orderBy(F.desc("total_revenue"))))
    .withColumn("_gold_created_at", F.current_timestamp())
    .orderBy("revenue_rank"))

(category_performance.write.format("delta").mode("overwrite").saveAsTable("grocery.gold.category_performance"))

print(f"category_performance: {category_performance.count():,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Rush Hour Analysis

# COMMAND ----------

rush_hour_analysis = (fact
    .groupBy("is_rush_hour", "part_of_day", "hour_of_day")
    .agg(
        F.round(F.sum("revenue"), 2).alias("total_revenue"),
        F.round(F.sum("profit"), 2).alias("total_profit"),
        F.sum("quantity_sold").alias("total_units_sold"),
        F.countDistinct("source_transaction_id").alias("total_transactions"),
        F.round(F.avg("revenue"), 2).alias("avg_revenue_per_transaction"),
    )
    .withColumn("_gold_created_at", F.current_timestamp())
    .orderBy("hour_of_day"))

(rush_hour_analysis.write.format("delta").mode("overwrite").saveAsTable("grocery.gold.rush_hour_analysis"))

print(f"rush_hour_analysis: {rush_hour_analysis.count():,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Loyalty vs Walk-In Customer Analysis

# COMMAND ----------

loyalty_analysis = (fact
    .groupBy("customer_type")
    .agg(
        F.round(F.sum("revenue"), 2).alias("total_revenue"),
        F.round(F.sum("profit"), 2).alias("total_profit"),
        F.countDistinct("source_transaction_id").alias("total_transactions"),
        F.round(F.avg("revenue"), 2).alias("avg_basket_size"),
        F.round(F.avg("quantity_sold"), 2).alias("avg_units_per_transaction"),
        F.round(F.avg("profit_margin_pct"), 2).alias("avg_profit_margin_pct"),
    )
    .withColumn("_gold_created_at", F.current_timestamp()))

(loyalty_analysis.write.format("delta").mode("overwrite").saveAsTable("grocery.gold.loyalty_analysis"))

print(f"loyalty_analysis: {loyalty_analysis.count():,} rows")
loyalty_analysis.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Top 20 Products by Profit

# COMMAND ----------

top_products = (fact
    .join(product.select("id", "name"), fact.dim_product_id == product.id, "left")
    .groupBy("dim_product_id", "name", "category", "subcategory")
    .agg(
        F.round(F.sum("revenue"), 2).alias("total_revenue"),
        F.round(F.sum("profit"), 2).alias("total_profit"),
        F.sum("quantity_sold").alias("total_units_sold"),
        F.round(F.avg("profit_margin_pct"), 2).alias("avg_profit_margin_pct"),
    )
    .withColumn("profit_rank",
        F.rank().over(Window.orderBy(F.desc("total_profit"))))
    .filter(F.col("profit_rank") <= 20)
    .withColumn("_gold_created_at", F.current_timestamp())
    .orderBy("profit_rank"))

(top_products.write.format("delta").mode("overwrite").saveAsTable("grocery.gold.top_products"))

print(f"top_products: {top_products.count():,} rows")
top_products.select("profit_rank", "name", "category", "total_profit", "avg_profit_margin_pct").show(20, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Payment Method Breakdown

# COMMAND ----------

payment_breakdown = (fact
    .groupBy("method")
    .agg(
        F.round(F.sum("revenue"), 2).alias("total_revenue"),
        F.countDistinct("source_transaction_id").alias("total_transactions"),
        F.round(F.avg("revenue"), 2).alias("avg_transaction_value"),
        F.sum("quantity_sold").alias("total_units_sold"),
    )
    .withColumn("revenue_share_pct",
        F.round(F.col("total_revenue") / F.sum("total_revenue").over(Window.partitionBy()) * 100, 2))
    .withColumn("_gold_created_at", F.current_timestamp())
    .orderBy(F.desc("total_revenue")))

(payment_breakdown.write.format("delta").mode("overwrite").saveAsTable("grocery.gold.payment_breakdown"))

print(f"payment_breakdown: {payment_breakdown.count():,} rows")
payment_breakdown.show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Employee Performance

# COMMAND ----------

employee_performance = (fact
    .join(emp.select("id", "name", "role"), fact.dim_employee_id == emp.id, "left")
    .groupBy("dim_employee_id", "name", "role")
    .agg(
        F.round(F.sum("revenue"), 2).alias("total_revenue"),
        F.round(F.sum("profit"), 2).alias("total_profit"),
        F.countDistinct("source_transaction_id").alias("total_transactions"),
        F.round(F.avg("revenue"), 2).alias("avg_transaction_value"),
        F.round(F.avg("profit_margin_pct"), 2).alias("avg_profit_margin_pct"),
    )
    .withColumn("revenue_rank",
        F.rank().over(Window.partitionBy("role").orderBy(F.desc("total_revenue"))))
    .withColumn("_gold_created_at", F.current_timestamp())
    .orderBy("role", "revenue_rank"))

(employee_performance.write.format("delta").mode("overwrite").saveAsTable("grocery.gold.employee_performance"))

print(f"employee_performance: {employee_performance.count():,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verification

# COMMAND ----------

gold_tables = [
    "daily_summary",
    "category_performance",
    "rush_hour_analysis",
    "loyalty_analysis",
    "top_products",
    "payment_breakdown",
    "employee_performance",
]

print("Gold Layer Row Counts\n")
for t in gold_tables:
    count = spark.table(f"grocery.gold.{t}").count()
    print(f"  {t:<25} {count:>6,} rows")