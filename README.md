# ✈️ US Flight Analysis — End-to-End Data Engineering Pipeline

A production-grade data pipeline that ingests raw US airline on-time performance data, processes it through a **Bronze → Silver → Gold** medallion architecture, and loads aggregated KPIs into **Snowflake** for analytics and reporting.

---

## 📌 Project Overview

This project answers key questions about US domestic air travel:

- Which airlines have the best on-time performance?
- What are the most delayed routes?
- What causes flight delays — weather, carrier, NAS, or security?
- Which airports are the busiest and most reliable for departures?

**Data Source:** [Bureau of Transportation Statistics (BTS)](https://transtats.bts.gov/PREZIP/) — On-Time Reporting Carrier Performance (1987–present)

---

## 🏗️ Architecture

```
BTS Website
    │
    ▼
[ Phase 0 ] Download CSVs → Upload to S3 (raw/partitioned)
    │
    ▼
[ Phase 1 ] Bronze Layer — Databricks reads S3 CSV → Delta Table + DQ flags
    │
    ▼
[ Phase 2 ] Silver Layer — Deduplicate, Transform, Enrich → Silver Delta Table
    │
    ▼
[ Phase 3 ] Gold Layer — 4 Aggregated KPI tables → Snowflake STAGING (via Parquet + S3 Stage)
    │
    ▼
[ Phase 4 ] Snowflake DDL — Databases, Schemas, Pipes, Dimension Tables, Reporting Views
```

**Tech Stack:** Python · PySpark · Databricks · AWS S3 · Delta Lake · Snowflake · SQL

---

## 📁 Project Files Reference

| File | Phase | Purpose |
|------|-------|---------|
| `code/phase0_download_data.py` | Phase 0 | Download BTS CSVs, airport/carrier references, upload all to S3 |
| `notebooks/phase1_bronze_layer.py` | Phase 1 | Databricks notebook — read S3 CSV → Bronze Delta table + DQ flags |
| `notebooks/phase2_silver_layer.py` | Phase 2 | Databricks notebook — deduplicate, transform, enrich, write Silver Delta |
| `notebooks/phase3_gold_snowflake.py` | Phase 3 | Databricks notebook — build 4 Gold aggregates, load to Snowflake STAGING |
| `notebooks/phase4_snowflake_setup.sql` | Phase 4 | Snowflake DDL — databases, schemas, staging tables, dimensions, reporting views |

---

## 🔄 Pipeline Phases

### Phase 0 — Data Ingestion
- Downloads monthly ZIP files from the BTS website for selected years (2021, 2022)
- Extracts CSVs from ZIPs and validates row counts (healthy files have 400k+ rows)
- Uploads to S3 with Hive-style partitioning: `year={YYYY}/month={MM}/`

### Phase 1 — Bronze Layer
- Reads raw CSVs from S3 using a strict PySpark schema (110 fields)
- Narrows to 36 relevant columns covering flight identity, delay metrics, and cancellation data
- Adds data quality flags (`_corrupt_record`, null checks) to track bad rows

### Phase 2 — Silver Layer
- Deduplicates records and standardises column names (`snake_case`)
- Derives computed columns: `flight_year`, `flight_month`, `airline_code`, `route`, `is_cancelled`, `is_departure_delay`
- Writes clean data to a Delta Lake Silver table on S3

### Phase 3 — Gold Layer
Four aggregated KPI tables are built from the Silver table and exported to Snowflake:

| Gold Table | Granularity | Key Metrics |
|---|---|---|
| `monthly_airline_kpi` | Year · Month · Airline | On-time %, avg delay, cancellation %, monthly rank |
| `gold_route_kpi` | Year · Route | Avg arrival delay, total flights, on-time airline % |
| `gold_airport_departure_kpi` | Year · Month · Airport | Departure on-time %, avg air time, cancellation count |
| `delay_cause_table` | Year · Month · Airline | Weather / NAS / Security / Late-Aircraft delay % breakdown |

### Phase 4 — Snowflake Setup
- Creates `flight_analysis` database with `staging` and `flight_analytics` schemas
- Sets up an S3 Storage Integration and an external Parquet stage (`gold_stage_s3`)
- Creates Snowpipe auto-ingest pipes for all 4 Gold tables
- Sets 10-day data retention on all tables
- Builds dimension tables: **Airline Dimension** (SCD Type 2) and **Date Dimension** (2021–2022, with season, quarter, weekend flag)

---

## 🗄️ Snowflake Schema

### Staging Tables (auto-ingested via Snowpipe)

```sql
monthly_airline_kpi          -- airline monthly KPIs
gold_route_kpi               -- route-level annual KPIs
gold_airport_departure_kpi   -- airport departure monthly KPIs
delay_cause_table            -- delay cause breakdown
```

### Dimension Tables (flight_analytics schema)

```sql
airline_dimension   -- SCD Type 2: airline code, name, hub, effective dates
date_dimension      -- 750 dates: year, month, day name, quarter, season, weekend flag
```

---

## ⚙️ Setup & Configuration

### Prerequisites
- Python 3.8+
- AWS account with S3 access (`chanchal-project` bucket)
- Databricks workspace
- Snowflake account

### Install dependencies
```bash
pip install boto3 requests
```

### AWS Configuration
```bash
aws configure
# Enter your AWS Access Key ID and Secret Access Key
```

### S3 Bucket Structure
```
s3://chanchal-project/
├── year=2021/
│   ├── month=01/
│   └── month=02/ ...
├── year=2022/
│   └── ...
├── silver/flight_data/        ← Delta table
├── gold/
│   ├── airline/               ← monthly_airline_kpi parquet
│   ├── gold_route_kpi/
│   ├── gold_airport_departure_kpi/
│   └── delay_cause_table/
└── delta_log/airport_delta/   ← airport reference data
```

### Snowflake Storage Integration
After creating the storage integration, run `DESC INTEGRATION s3_int;` and copy the `STORAGE_AWS_IAM_USER_ARN` and `STORAGE_AWS_EXTERNAL_ID` values into your AWS IAM role's trust policy.

---

## 📊 Key Metrics Produced

| Metric | Description |
|---|---|
| `on_time_percentage` | % of flights arriving/departing within 15 minutes of schedule |
| `avg_arrival_delay` | Mean arrival delay in minutes (delayed flights only) |
| `pct_cancelled` | Percentage of flights cancelled in that period |
| `monthly_rank` | Airline ranked by on-time % within each month |
| `weather_delay_pct` | Share of total delay minutes attributable to weather |
| `on_time_airline_percentage` | % of airlines on a route meeting on-time threshold |

---

## 🧱 Data Quality

The Bronze layer captures corrupt or unparseable rows in a `_corrupt_record` column rather than dropping them silently. Null checks are applied on key columns:

- `Distance`, `DepDelay`, `Reporting_Airline`, `Origin`, `Dest`, `Cancelled`

A row count check flags files with fewer than 400,000 rows as potentially incomplete.

---

## 📂 Repository Structure

```
flight-analysis/
├── code/
│   ├── phase0_download_data.py
│   └── upload.py
├── notebooks/
│   ├── phase1_2_bronze_silver.py
│   └── phase3_gold_snowflake.py
├── sql/
│   └── phase4_snowflake_setup.sql
└── README.md
```

---

## 👤 Author

**Chanchal** — Data Engineering Project  
Built with: Python · PySpark · Databricks · AWS S3 · Delta Lake · Snowflake
