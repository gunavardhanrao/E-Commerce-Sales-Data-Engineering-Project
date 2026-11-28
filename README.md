# E-Commerce Sales Data Engineering Pipeline (Databricks Lakeflow SDP)

An end-to-end Medallion Architecture (**Bronze → Silver → Gold**) data engineering pipeline built on **Databricks Free Edition** using **Lakeflow Spark Declarative Pipelines (SDP)**, **Auto Loader (`cloudFiles`)**, **PySpark**, and **Unity Catalog**, paired with an interactive **Databricks AI/BI Dashboard**.

---

## Architecture Overview

```text
Landing Volume (/Volumes/ecommerce_sdp/ecommerce_data/landing/ecommerce_orders.csv)
       │
       ▼  [Auto Loader / cloudFiles]
BRONZE: bronze_orders_sdp (2,000 raw string rows + ingestion metadata)
       │
       ▼  [Trim, Regex Whitespace Normalization, Case Standardization]
SILVER (Stage 1): silver_orders_cleaned
       │
       ▼  [Blank-to-NULL, Date/Numeric Type Casting, order_amount Derivation]
SILVER (Stage 2): silver_orders_typed
       │
       ▼  [Deduplication on order_id + Rules R1–R6 Data Quality Gate]
       ├──► silver_orders (1,912 validated records)
       └──► silver_orders_rejected (68 quarantined records + rejection_reasons)
               │
               ▼
GOLD:
  ├── gold_delivered_orders (1,190 delivered orders | ₹5,788,726.91 revenue)
  ├── gold_city_sales (City revenue, orders, AOV & dense_rank)
  ├── gold_category_sales (Category revenue, units, AOV & dense_rank)
  ├── gold_product_sales (Product revenue, units, ASP & dense_rank)
  ├── gold_payment_analysis (Payment mode revenue, ATV & dense_rank)
  ├── gold_order_summary (Order lifecycle distribution across all valid statuses)
  └── gold_sales_summary (Executive KPIs: delivery rate, cancellation rate, AOV)
       │
       ▼
BI LAYER: E-Commerce Sales Analytics | Gold Layer Dashboard
```

### Lakeflow Pipeline Lineage (DAG)
![Pipeline DAG](screenshots/01_pipeline_dag.png)

### Unity Catalog Schema & Tables (`ecommerce_sdp.default`)
![Unity Catalog Tables](screenshots/02_catalog_tables.png)

---

## Tech Stack

- **Platform:** Databricks Free Edition (Serverless Compute & Unity Catalog)
- **Orchestration & ETL:** Lakeflow Spark Declarative Pipelines (SDP)
- **Ingestion:** Databricks Auto Loader (`cloudFiles`)
- **Processing:** Apache Spark / PySpark (`pyspark.pipelines`)
- **Storage Format:** Delta Lake (Streaming Tables & Materialized Views)
- **Validation & BI:** Databricks SQL Editor, AI/BI Dashboard & Genie

---

## Data Quality & Quarantine Pattern (Silver Layer)

The raw CSV dataset (`2,000` rows) contained exact full-row duplicates, inconsistent whitespace/casing, malformed dates, non-positive quantities/prices, and missing dimension attributes.

1. **Deduplication:** Removed `20` exact duplicates on `order_id`, yielding `1,980` unique order records.
2. **Quarantine Table (`silver_orders_rejected`):** Evaluated six data quality rules (`R1`–`R6`), routing **`1,912` valid records** to `silver_orders` and isolating **`68` invalid records** with explicit `rejection_reasons`:
   - **R1:** `order_id` must not be NULL or empty
   - **R2:** `order_date` must parse cleanly (`dd/MM/yyyy` or `yyyy-MM-dd`)
   - **R3:** `quantity` must be `> 0`
   - **R4:** `unit_price` must be `> 0`
   - **R5:** `customer_id`, `product_name`, `category`, `city`, and `payment_mode` must be non-null
   - **R6:** `order_status` must be in `{'Delivered', 'Shipped', 'Processing', 'Cancelled', 'Returned'}`

![Silver Rejected Quarantine Audit](screenshots/03_silver_rejected_audit.png)

---

## Key Business Metrics & Cross-Table Reconciliation

Revenue metrics strictly filter to `order_status = 'Delivered'` so cancelled, returned, processing, and in-transit orders do not inflate realized revenue:

| Metric | Value |
| :--- | :--- |
| **Raw Ingested Rows** | 2,000 |
| **Exact Duplicates Removed** | 20 |
| **Validated Silver Orders** | 1,912 (68 quarantined) |
| **Delivered Orders** | 1,190 (62.24% delivery rate) |
| **Cancelled Orders** | 174 (9.10% cancellation rate) |
| **Delivered Units Sold** | 3,605 |
| **Total Delivered Revenue** | ₹5,788,726.91 |
| **Average Order Value (AOV)** | ₹4,864.48 |

### SQL Revenue Reconciliation Across All Gold Tables
![Revenue Reconciliation](screenshots/04_revenue_reconciliation.png)

---

## AI/BI Gold Layer Dashboard

### Executive KPIs, City & Category Performance
![Gold Dashboard Part 1](screenshots/05_gold_dashboard_part1.png)

### Monthly Revenue Trend & Product Rankings
![Gold Dashboard Part 2](screenshots/06_gold_dashboard_part2.png)

### Payment Analysis & Order Lifecycle Breakdown
![Gold Dashboard Part 3](screenshots/07_gold_dashboard_part3.png)

---

## Repository Structure

```text
E-Commerce-Sales-Data-Engineering-Project/
├── README.md
├── data/
│   └── ecommerce_orders.csv
├── src/
│   ├── bronze_orders_sdp.py
│   ├── silver_orders_cleaned.py
│   ├── silver_orders_typed.py
│   ├── silver_orders.py
│   ├── gold_delivered_orders.py
│   ├── gold_city_sales.py
│   ├── gold_category_sales.py
│   ├── gold_product_sales.py
│   ├── gold_payment_analysis.py
│   ├── gold_order_summary.py
│   └── gold_sales_summary.py
├── validation/
│   └── reconciliation_checks.sql
└── screenshots/
    ├── 01_pipeline_dag.png
    ├── 02_catalog_tables.png
    ├── 03_silver_rejected_audit.png
    ├── 04_revenue_reconciliation.png
    ├── 05_gold_dashboard_part1.png
    ├── 06_gold_dashboard_part2.png
    └── 07_gold_dashboard_part3.png
```
