# Grocery Store Databricks Project

An extension of the grocery store simulation, where I took the data from the OLAP database and ran it through 3 Databricks notebooks to showcase Medallion Architecture. The dataset covers 6,668 simulated days of grocery store operations sourced from a PostgreSQL simulation originally running on a Raspberry Pi.

The original Grocery Store project can be seen here: https://github.com/hrashid13/grocery-sim

## Tech Stack

- Databricks Community Edition
- Delta Lake
- PySpark
- Unity Catalog + Volumes
- Star schema source (PostgreSQL OLAP)

## Medallion Architecture

**Bronze — Ingest Stage**
Ingests raw CSVs from Unity Catalog Volumes into Delta tables with no transformations applied. Source data is preserved exactly as-is, with metadata columns added for ingestion timestamp and source file tracking.

**Silver — Clean Stage**
Reads from Bronze and applies data quality rules: enforces explicit data types, handles nulls, standardizes string casing, and derives calculated fields such as profit margin percentage. Dimension labels are denormalized onto the fact table to simplify downstream aggregations.

**Gold — Aggregation Stage**
Produces 7 business-level aggregate tables optimized for reporting and analysis. Each table is designed to answer a specific business question directly without requiring further joins or transformations.

> **Note:** This project uses a fixed dataset. In a real-world implementation, a scheduled job would process new daily data from the simulation. In the original grocery store project this was handled by an ETL Python script.

## Data Model

The source is a star schema with 5 dimension tables and 1 fact table. The grain of `fact_sales` is one row per line item per transaction.

| Table | Type | Description |
|---|---|---|
| dim_time | Dimension | One row per simulated hour, includes rush hour flags |
| dim_product | Dimension | Product catalog with category, subcategory, and unit cost |
| dim_customer | Dimension | Customer records with loyalty status |
| dim_employee | Dimension | Employee records with role |
| dim_payment_method | Dimension | Payment types: cash, credit, debit, mobile |
| fact_sales | Fact | Line-item sales with revenue, cost, and profit measures |

## Gold Tables

| Table | Description |
|---|---|
| daily_summary | Total revenue, profit, units sold, and transactions per simulated day |
| category_performance | Revenue and profit broken down by product category and subcategory, ranked by revenue |
| rush_hour_analysis | Sales volume and revenue compared across rush hours vs non-rush hours by time of day |
| loyalty_analysis | Average basket size, units per transaction, and profit margin for loyalty vs walk-in customers |
| top_products | Top 20 products ranked by total profit across all 6,668 days |
| payment_breakdown | Revenue share, transaction count, and average transaction value by payment method |
| employee_performance | Revenue and transaction volume per employee, ranked within their role |

## How to Run

**Prerequisites**
- Databricks account (Community Edition is sufficient)
- Unity Catalog volume created at `/Volumes/grocery/default/grocery_lakehouse/`
- Source CSVs uploaded to the volume

**Run Order**

1. `01_bronze_ingest.py` — reads CSVs from the Unity Catalog Volume and writes Delta tables to `grocery.bronze`
2. `02_silver_clean.py` — cleans and conforms Bronze data into `grocery.silver`
3. `03_gold_aggregate.py` — produces all 7 aggregate tables in `grocery.gold`

Each notebook must be run in order as each layer depends on the previous one.

## Author

**Hesham**
- Portfolio: https://www.heshamrashid.org/
- LinkedIn: https://www.linkedin.com/in/hesham-rashid/ 
- Email: h.f.rashid@gmail.com

Master's in AI and Business Analytics - University of South Florida