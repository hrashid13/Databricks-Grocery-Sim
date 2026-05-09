# Databricks notebook source
# MAGIC %md
# MAGIC # Silver Layer — Cleaned and Conformed
# MAGIC Reads from Bronze, applies data quality rules, enforces types, and enriches records.
# MAGIC The Silver layer is the single source of truth for all Gold aggregations.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType

spark.sql("CREATE DATABASE IF NOT EXISTS grocery.silver")

# COMMAND ----------

# MAGIC %md
# MAGIC ## dim_time

# COMMAND ----------

df_time = (spark.table("grocery.bronze.dim_time")
    .filter(F.col("simulated_day").isNotNull())
    .filter(F.col("hour_of_day").between(8, 22))
    .withColumn("part_of_day", F.upper(F.trim(F.col("part_of_day"))))
    .withColumn("is_rush_hour", F.col("is_rush_hour").cast(BooleanType()))
    .withColumn("_silver_processed_at", F.current_timestamp())
    .drop("_bronze_ingested_at", "_source_file"))

(df_time.write.format("delta").mode("overwrite").saveAsTable("grocery.silver.dim_time"))

print(f"dim_time: {df_time.count():,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## dim_product

# COMMAND ----------

df_product = (spark.table("grocery.bronze.dim_product")
    .filter(F.col("name").isNotNull())
    .filter(F.col("category").isNotNull())
    .filter(F.col("unit_cost") > 0)
    .withColumn("category",    F.upper(F.trim(F.col("category"))))
    .withColumn("subcategory", F.upper(F.trim(F.col("subcategory"))))
    .withColumn("unit_cost",   F.round(F.col("unit_cost"), 2))
    .withColumn("_silver_processed_at", F.current_timestamp())
    .drop("_bronze_ingested_at", "_source_file"))

(df_product.write.format("delta").mode("overwrite").saveAsTable("grocery.silver.dim_product"))

print(f"dim_product: {df_product.count():,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## dim_customer

# COMMAND ----------

df_customer = (spark.table("grocery.bronze.dim_customer")
    .filter(F.col("source_id").isNotNull())
    .withColumn("name",          F.initcap(F.trim(F.col("name"))))
    .withColumn("is_loyalty",    F.coalesce(F.col("is_loyalty"), F.lit(False)))
    .withColumn("customer_type", F.when(F.col("is_loyalty"), "LOYALTY").otherwise("WALK_IN"))
    .withColumn("_silver_processed_at", F.current_timestamp())
    .drop("_bronze_ingested_at", "_source_file"))

(df_customer.write.format("delta").mode("overwrite").saveAsTable("grocery.silver.dim_customer"))

print(f"dim_customer: {df_customer.count():,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## dim_employee

# COMMAND ----------

df_employee = (spark.table("grocery.bronze.dim_employee")
    .filter(F.col("source_id").isNotNull())
    .withColumn("name", F.initcap(F.trim(F.col("name"))))
    .withColumn("role", F.upper(F.trim(F.col("role"))))
    .withColumn("_silver_processed_at", F.current_timestamp())
    .drop("_bronze_ingested_at", "_source_file"))

(df_employee.write.format("delta").mode("overwrite").saveAsTable("grocery.silver.dim_employee"))

print(f"dim_employee: {df_employee.count():,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## dim_payment_method

# COMMAND ----------

df_payment = (spark.table("grocery.bronze.dim_payment_method")
    .filter(F.col("method").isNotNull())
    .withColumn("method", F.upper(F.trim(F.col("method"))))
    .withColumn("_silver_processed_at", F.current_timestamp())
    .drop("_bronze_ingested_at", "_source_file"))

(df_payment.write.format("delta").mode("overwrite").saveAsTable("grocery.silver.dim_payment_method"))

print(f"dim_payment_method: {df_payment.count():,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## fact_sales

# COMMAND ----------

df_fact = (spark.table("grocery.bronze.fact_sales")
    .filter(F.col("revenue") > 0)
    .filter(F.col("quantity_sold") > 0)
    .filter(F.col("dim_product_id").isNotNull())
    .filter(F.col("dim_customer_id").isNotNull())
    .filter(F.col("dim_time_id").isNotNull())
    .withColumn("profit_margin_pct",
        F.round((F.col("profit") / F.col("revenue")) * 100, 2))
    .drop("_bronze_ingested_at", "_source_file"))

df_fact = (df_fact
    .join(df_time.select("id", "hour_of_day", "part_of_day", "is_rush_hour"),
          df_fact.dim_time_id == df_time.id, "left").drop(df_time.id)
    .join(df_product.select("id", "category", "subcategory"),
          df_fact.dim_product_id == df_product.id, "left").drop(df_product.id)
    .join(df_customer.select("id", "customer_type"),
          df_fact.dim_customer_id == df_customer.id, "left").drop(df_customer.id)
    .join(df_payment.select("id", "method"),
          df_fact.dim_payment_method_id == df_payment.id, "left").drop(df_payment.id)
    .withColumn("_silver_processed_at", F.current_timestamp()))

(df_fact.write.format("delta").mode("overwrite").saveAsTable("grocery.silver.fact_sales"))

print(f"fact_sales: {df_fact.count():,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verification

# COMMAND ----------

tables = ["dim_time", "dim_product", "dim_customer", "dim_employee", "dim_payment_method", "fact_sales"]

print("Silver Layer Row Counts\n")
for t in tables:
    count = spark.table(f"grocery.silver.{t}").count()
    print(f"  {t:<25} {count:>10,} rows")

print("\nNull Check on fact_sales Key Columns\n")
key_cols = ["dim_time_id", "dim_product_id", "dim_customer_id", "revenue", "profit"]
df_nulls = df_fact.select([F.count(F.when(F.col(c).isNull(), c)).alias(c) for c in key_cols])
df_nulls.show()