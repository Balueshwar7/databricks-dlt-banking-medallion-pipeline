# Databricks DLT Banking Medallion Pipeline

An incremental, end-to-end data engineering pipeline built on **Databricks Delta Live Tables (DLT)** using PySpark. The project processes raw banking customer, account, and transaction CSV files from Unity Catalog Volumes through a **Medallion Architecture (Landing → Bronze → Silver → Gold)** with automated data quality enforcement and Change Data Capture (CDC).

## Architecture Overview

1. **Landing Layer (`01_landing_ingestion.py`)**
   * Uses Databricks **Auto Loader (`cloudFiles`)** to incrementally ingest raw CSV files (`customers` and `accounts`) from Unity Catalog Volumes with automatic schema inference.
2. **Bronze Layer (`02_bronze_cleansing.py`)**
   * Enforces data quality rules using DLT Expectations (`@dlt.expect_all_or_fail`, `@dlt.expect_all_or_drop`, and `@dlt.expect_all`).
   * Validates UK phone numbers (`+44` followed by 10 digits) and email regex patterns.
   * Standardizes casing, fixes transaction type typos (`DEBITT`/`CREDITT`), and casts columns to strict data types.
3. **Silver Layer (`03_silver_cdc_scd.py`)**
   * **Customers (SCD Type 1):** Enriches records with calculated `current_age`, `tenure_date`, and DOB range validation flags, then maintains the latest customer state using `dlt.apply_changes` (`stored_as_scd_type=1`).
   * **Accounts & Transactions (SCD Type 2):** Classifies transaction channels (`PHYSICAL` vs. `DIGITAL`), transaction directions (`IN` vs. `OUT`), and date parts, tracking historical changes with `__START_AT` and `__END_AT` using `dlt.apply_changes` (`stored_as_scd_type=2`).
4. **Gold Layer (`04_gold_aggregations.py`)**
   * Materializes a business-ready `gold_customer_account_summary` table by filtering active SCD Type 2 records (`__END_AT IS NULL`), rolling up account balances (Savings, Current, Loan) and transaction metrics per customer, and joining with SCD Type 1 customer demographics.

## Tech Stack

* **Platform:** Databricks (Delta Live Tables, Unity Catalog)
* **Language:** Python (PySpark)
* **Ingestion:** Databricks Auto Loader
* **Storage:** Delta Lake

## Project Structure

```text
├── src/
│   ├── 01_landing_ingestion.py   # Auto Loader streaming ingestion
│   ├── 02_bronze_cleansing.py    # DLT quality expectations & standardization
│   ├── 03_silver_cdc_scd.py      # Feature enrichment & SCD Type 1 / Type 2 CDC
│   └── 04_gold_aggregations.py   # Customer-level financial aggregations
└── README.md