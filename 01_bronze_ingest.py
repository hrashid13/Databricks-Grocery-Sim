# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze Layer — Raw Ingestion
# MAGIC Reads source CSVs from Unity Catalog Volume into Delta tables with no transformations applied.
# MAGIC The Bronze layer preserves raw data exactly as it arrived from the source system.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType, BooleanType, DateType

VOLUME_PATH = "/Volumes/grocery/default/grocery_lakehouse"

spark.sql("DROP DATABASE IF EXISTS grocery.bronze CASCADE")
spark.sql("CREATE DATABASE grocery.bronze")

# COMMAND ----------

# MAGIC %md
# MAGIC ## dim_time

# COMMAND ----------

schema = StructType([
    StructField("id",            IntegerType(), True),
    StructField("simulated_day", IntegerType(), True),
    StructField("hour_of_day",   IntegerType(), True),
    StructField("time_label",    StringType(),  True),
    StructField("part_of_day",   StringType(),  True),
    StructField("is_rush_hour",  BooleanType(), True),
])

df = (spark.read.format("csv").option("header", "true").schema(schema)
      .load(f"{VOLUME_PATH}/dim_time_6668.csv")
      .withColumn("_bronze_ingested_at", F.current_timestamp())
      .withColumn("_source_file", F.lit("dim_time_6668.csv")))

(df.write.format("delta").mode("overwrite").saveAsTable("grocery.bronze.dim_time"))

print(f"dim_time: {df.count():,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## dim_product

# COMMAND ----------

schema = StructType([
    StructField("id",          IntegerType(), True),
    StructField("source_id",   IntegerType(), True),
    StructField("name",        StringType(),  True),
    StructField("category",    StringType(),  True),
    StructField("subcategory", StringType(),  True),
    StructField("unit_cost",   DoubleType(),  True),
])

df = (spark.read.format("csv").option("header", "true").schema(schema)
      .load(f"{VOLUME_PATH}/dim_product_6668.csv")
      .withColumn("_bronze_ingested_at", F.current_timestamp())
      .withColumn("_source_file", F.lit("dim_product_6668.csv")))

(df.write.format("delta").mode("overwrite").saveAsTable("grocery.bronze.dim_product"))

print(f"dim_product: {df.count():,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## dim_customer

# COMMAND ----------

schema = StructType([
    StructField("id",         IntegerType(), True),
    StructField("source_id",  IntegerType(), True),
    StructField("name",       StringType(),  True),
    StructField("is_loyalty", BooleanType(), True),
    StructField("join_date",  DateType(),    True),
])

df = (spark.read.format("csv").option("header", "true").schema(schema)
      .load(f"{VOLUME_PATH}/dim_customer_6668.csv")
      .withColumn("_bronze_ingested_at", F.current_timestamp())
      .withColumn("_source_file", F.lit("dim_customer_6668.csv")))

(df.write.format("delta").mode("overwrite").saveAsTable("grocery.bronze.dim_customer"))

print(f"dim_customer: {df.count():,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## dim_employee

# COMMAND ----------

schema = StructType([
    StructField("id",        IntegerType(), True),
    StructField("source_id", IntegerType(), True),
    StructField("name",      StringType(),  True),
    StructField("role",      StringType(),  True),
])

df = (spark.read.format("csv").option("header", "true").schema(schema)
      .load(f"{VOLUME_PATH}/dim_employee_6668.csv")
      .withColumn("_bronze_ingested_at", F.current_timestamp())
      .withColumn("_source_file", F.lit("dim_employee_6668.csv")))

(df.write.format("delta").mode("overwrite").saveAsTable("grocery.bronze.dim_employee"))

print(f"dim_employee: {df.count():,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## dim_payment_method

# COMMAND ----------

schema = StructType([
    StructField("id",     IntegerType(), True),
    StructField("method", StringType(),  True),
])

df = (spark.read.format("csv").option("header", "true").schema(schema)
      .load(f"{VOLUME_PATH}/dim_payment_method_6668.csv")
      .withColumn("_bronze_ingested_at", F.current_timestamp())
      .withColumn("_source_file", F.lit("dim_payment_method_6668.csv")))

(df.write.format("delta").mode("overwrite").saveAsTable("grocery.bronze.dim_payment_method"))

print(f"dim_payment_method: {df.count():,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## fact_sales

# COMMAND ----------

schema = StructType([
    StructField("id",                    IntegerType(), True),
    StructField("dim_time_id",           IntegerType(), True),
    StructField("dim_product_id",        IntegerType(), True),
    StructField("dim_customer_id",       IntegerType(), True),
    StructField("dim_employee_id",       IntegerType(), True),
    StructField("dim_payment_method_id", IntegerType(), True),
    StructField("source_transaction_id", IntegerType(), True),
    StructField("simulated_day",         IntegerType(), True),
    StructField("quantity_sold",         IntegerType(), True),
    StructField("unit_price",            DoubleType(),  True),
    StructField("unit_cost",             DoubleType(),  True),
    StructField("revenue",               DoubleType(),  True),
    StructField("cost",                  DoubleType(),  True),
    StructField("profit",                DoubleType(),  True),
])

df = (spark.read.format("csv").option("header", "true").schema(schema)
      .load(f"{VOLUME_PATH}/fact_sales_6668.csv")
      .withColumn("_bronze_ingested_at", F.current_timestamp())
      .withColumn("_source_file", F.lit("fact_sales_6668.csv")))

(df.write.format("delta").mode("overwrite").saveAsTable("grocery.bronze.fact_sales"))

print(f"fact_sales: {df.count():,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verification

# COMMAND ----------

tables = ["dim_time", "dim_product", "dim_customer", "dim_employee", "dim_payment_method", "fact_sales"]

print("Bronze Layer Row Counts\n")
for t in tables:
    count = spark.table(f"grocery.bronze.{t}").count()
    print(f"  {t:<25} {count:>10,} rows")