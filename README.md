# Air Quality Tracker

[![GCP](https://img.shields.io/badge/Google_Cloud-4285F4?style=flat&logo=google-cloud&logoColor=white)](https://cloud.google.com/)
[![Terraform](https://img.shields.io/badge/Terraform-844FBA?style=flat&logo=terraform&logoColor=white)](https://www.terraform.io/)
[![BigQuery](https://img.shields.io/badge/BigQuery-669DF6?style=flat&logo=google-cloud&logoColor=white)](https://cloud.google.com/bigquery)
[![dbt](https://img.shields.io/badge/dbt_Core-FF694B?style=flat&logo=dbt&logoColor=white)](https://www.getdbt.com/)
[![Kestra](https://img.shields.io/badge/Kestra-Orchestration-8B5CF6?style=flat&logo=apache-airflow&logoColor=white)](https://kestra.io/)
[![Docker](https://img.shields.io/badge/Docker-2496ED?style=flat&logo=docker&logoColor=white)](https://www.docker.com/)
[![Python](https://img.shields.io/badge/Python_3.12-3776AB?style=flat&logo=python&logoColor=white)](https://www.python.org/)

A GCP ELT pipeline that pulls, models, and visualizes **10 years of air quality readings (287,600+ records)** across **173 active stations** and **130 local areas** in 6 Indian cities: **Delhi, Mumbai, Pune, Bengaluru, Hyderabad, and Solapur**.

---

## 🏛️ System Architecture

```mermaid
flowchart TD
    subgraph ExternalSources ["IoT Source Layer"]
        API["OpenAQ v3 Global REST API\n(/locations, /sensors, /days, /measurements)"]
    end

    subgraph DualIngestion ["Dual Ingestion Engine (Docker: python:3.12-slim + uv)"]
        Backfill["1. Historical Backfill: backfill_historical.py\n• Queries /sensors/{id}/days (1 request = 1,000 days)\n• 10-Year History (2016–2026): 264k+ Rows\n• Output: openaq_historical_days.parquet (2.2 MB)"]
        Incremental["2. Daily Batch Runner: fetch_daily.py\n• 48-Hour Trailing Sliding Window\n• Eliminates late-arriving IoT telemetry gaps\n• Output: openaq_daily_YYYYMMDD.parquet (~220 KB)"]
        
        API -->|Batch Query| Backfill
        API -->|Sliding 48h Overlap| Incremental
    end

    subgraph GoogleCloudPlatform ["Google Cloud Platform (GCP Lakehouse)"]
        GCS[("Google Cloud Storage (Bronze Lake)\ngs://<bucket-name>/bronze/*.parquet\n(Public Access Enforced, 30-Day Nearline Tiering)")]
        PubSub["Pub/Sub Event Bus\n• GCS OBJECT_FINALIZE -> openaq-bronze-events\n• Subscription + DLQ (5 retries)"]
        BQ_Ext[("BigQuery: Silver Staging\nopenaq_raw.ext_air_quality (Wildcard *.parquet)")]
        dbt_stg["dbt Staging View: stg_openaq__air_quality\n(Parquet Epoch Decoding + Window Deduplication)"]
        dbt_marts["dbt Gold Marts (Star Schema - openaq_marts_marts)\n• dim_stations (173 Stations, SCD Canonical Deduplication)\n• dim_pollutants (PM2.5, PM10 with WHO Limits)\n• fct_air_quality_measurements (287.6k Rows, Partitioned & Clustered)"]
        BQML["BigQuery ML (ARIMA_PLUS)\n• 7-Day City PM2.5 Forecast\n• Sensor Spike Anomaly Detection (95%)"]
        AuthView["Governance & Security\n• Least-Privilege SAs + Data Catalog Policy Tags\n• Authorized View: openaq_analytics.v_city_air_quality_public"]
        
        Backfill -->|Snappy Parquet| GCS
        Incremental -->|Snappy Parquet| GCS
        GCS -->|OBJECT_FINALIZE| PubSub
        GCS -->|Federated Wildcard URI: gs://.../*.parquet| BQ_Ext
        BQ_Ext --> dbt_stg
        dbt_stg --> dbt_marts
        dbt_marts --> BQML
        dbt_marts --> AuthView
    end

    subgraph OrchestrationLayer ["Orchestration & Quality Gates"]
        Kestra["Kestra Standalone (Docker)\n• Daily Cron (02:00 UTC) + Webhook Event Flow\n• Pub/Sub Consumer: ingestion/pubsub_trigger.py\n• Task 1: Ingest Telemetry (48h Window)\n• Task 2: dbt Run (Incremental Merge)\n• Task 3: 11 Automated Data Tests (Gate)"]
        Kestra --> DualIngestion
        PubSub -->|Pull / Webhook| Kestra
        Kestra --> dbt_marts
    end

    subgraph BusinessIntelligence ["BI & Executive Analytics"]
        Looker["Looker Studio Executive Dashboard\n• 10-Year YoY Seasonal Trendlines (2016–2026)\n• 7-Day ARIMA_PLUS Actual vs Forecast\n• CPCB Health Safety Limit Reference Lines (60 & 100 µg/m³)\n• India Geospatial Station Density Heatmap"]
        AuthView -->|Authorized View Connector| Looker
        BQML -->|Forecast & Anomalies| Looker
    end
```

---

## 🛠️ Tech Stack & Key Architectural Decisions

| Layer | Technology | Engineering Rationale |
| :--- | :--- | :--- |
| **Infrastructure as Code** | **Terraform** | Declarative provisioning for GCS, BigQuery datasets, Pub/Sub event notifications, least-privilege Service Accounts, Data Catalog Policy Tags, Authorized Views, and optional Cloud KMS CMEK (`enable_cmek`). |
| **Security & Governance** | **IAM, Policy Tags & Authorized Views** | Scoped Service Accounts (`openaq-ingestor`, `openaq-dbt-runner`, `openaq-pubsub-worker`), `FINE_GRAINED_ACCESS_CONTROL` Policy Tags, `public_access_prevention = "enforced"`, and `openaq_analytics.v_city_air_quality_public` Authorized View. |
| **Event-Driven Triggering** | **Cloud Pub/Sub** | GCS `OBJECT_FINALIZE` notifications on `bronze/` publish to `openaq-bronze-events` (with DLQ), triggering downstream dbt runs via `ingestion/pubsub_trigger.py` or Kestra Webhook (`openaq_event_driven_dbt.yml`). |
| **Data Warehouse & ML** | **Google BigQuery + BQML** | Daily partitioning (`measurement_date`), clustering (`city, local_area, pollutant`), and `ARIMA_PLUS` 7-day PM2.5 forecasting + `ML.DETECT_ANOMALIES` spike detection (`sql/bqml_pm25_forecast_and_anomalies.sql`). |
| **Data Lake (Bronze)** | **Google Cloud Storage (GCS)** | Immutable raw archive; batch loading from GCS to BigQuery is **\$0.00 free** vs \$0.05/GB BigQuery streaming. |
| **Dual Ingestion Pattern** | **Python 3.12 (`uv`)** | Solves API rate limits by pairing pre-aggregated `/days` backfill (264k+ rows in 45s) with a **48-hour trailing sliding window** to guarantee zero data loss from delayed IoT buffer dumps. |
| **Orchestration** | **Kestra (Slim Edition)** | Modern declarative DAGs-as-Code (`flows/openaq_daily_telemetry.yml`) with real-time UI (`localhost:8080`), automatic retries, and daily cron scheduling (`0 2 * * *`). |
| **Containerization** | **Docker Multi-Stage** | Multi-stage build accelerated with `uv` (~175 MB compressed image), encapsulating Python, `dbt-bigquery`, and GCP ADC credentials. |
| **Data Warehouse** | **Google BigQuery** | Serverless columnar OLAP with daily table partitioning (`measurement_date`) and multi-column clustering (`city, local_area, pollutant`). |
| **Data Modeling & QA** | **dbt Core (v1.12)** | Star schema modeling with window-based idempotent deduplication (`QUALIFY ROW_NUMBER()`), SCD canonical station ranking, and **11 automated data tests**. |
| **BI & Analytics** | **Looker Studio** | Executive dark-themed dashboard tracking city-to-neighborhood pollution disparity and multi-year winter pollution spikes against CPCB limits. |

---

## 📊 Star Schema Dimensional Model

```
                    [ dim_stations ]
                  (Primary Key: station_id)
                  - station_name
                  - city (Delhi, Mumbai, Pune, Bengaluru, Hyderabad, Solapur)
                  - local_area (130 Neighborhoods: Anand Vihar, Rohini, Pashan, etc.)
                  - latitude, longitude
                  - total_sensors_tracked
                  - first_recorded_at, latest_recorded_at
                            │
                            │ (1:N)
                            ▼
           [ fct_air_quality_measurements ]
         (Primary Key: measurement_id - Farm Fingerprint)
         - Foreign Key: station_id
         - Foreign Key: sensor_id
         - city
         - local_area
         - pollutant (pm25, pm10)
         - measurement_value (µg/m³)
         - measured_at_utc (Timestamp)
         - measurement_date (Date)
         - ingested_at_utc (Timestamp)
         --------------------------------------------------
         PARTITION BY: measurement_date (Daily Partitioning)
         CLUSTER BY:   city, local_area, pollutant
                            ▲
                            │ (N:1)
                            │
                    [ dim_pollutants ]
                  (Primary Key: pollutant)
                  - display_name
                  - units (µg/m³)
                  - health_description
                  - who_annual_safe_limit_ugm3
```

---

## 🧪 Automated Data Quality Testing (11 Quality Gates)

Every pipeline execution automatically enforces **11 automated dbt data tests** before marking the run green:

* **Primary Key Uniqueness (3):** Strict uniqueness on `dim_stations.station_id`, `dim_pollutants.pollutant`, and surrogate key `fct_air_quality_measurements.measurement_id`.
* **Not Null Constraints (5):** Guaranteed zero nulls on critical IDs, measurements, and timestamps.
* **Referential Integrity (1):** Foreign key constraint verifying every measurement links to an authentic station in `dim_stations`.
* **Accepted Values (1):** Restricts pollutants strictly to `['pm25', 'pm10']`.

```text
Finished running 11 data tests in 13.54s.
Completed successfully. Done. PASS=11 WARN=0 ERROR=0 SKIP=0 TOTAL=11
```

---

## 🚀 Reproduction & Setup Guide

### 1. Prerequisites
* Python 3.12 (`uv` recommended)
* Google Cloud SDK (`gcloud`)
* Terraform >= 1.5.0
* Docker & Docker Compose

### 2. Configure Environment & Credentials
```bash
# Clone the repository
git clone https://github.com/<your-username>/OPEN-AQ-Telemetry-Platform.git
cd OPEN-AQ-Telemetry-Platform

# Setup environment variables from template
cp .env.example .env
# Edit .env with your OPENAQ_API_KEY and GCP_PROJECT_ID

# Authenticate GCP via Application Default Credentials
gcloud auth login
gcloud auth application-default login
gcloud auth application-default set-quota-project YOUR_PROJECT_ID
```

### 3. Provision Cloud Infrastructure (Terraform)
```bash
cd terraform
terraform init
terraform plan
terraform apply
cd ..
```

### 4. Run 10-Year Historical Backfill
```bash
python ingestion/backfill_historical.py
# Pulls 264k+ daily measurements (2016-2026) across 173 stations and uploads to GCS
```

### 5. Launch Orchestration & BigQuery ML
```bash
# Option A: Kestra (Daily 02:00 UTC schedule + Webhook event flow)
docker compose up -d kestra
# Access Kestra Web UI at http://localhost:8080

# Option B: Event-driven Pub/Sub listener for GCS OBJECT_FINALIZE -> dbt
python ingestion/pubsub_trigger.py

# Train BigQuery ML ARIMA_PLUS forecast & anomaly views
bq query --use_legacy_sql=false < sql/bqml_pm25_forecast_and_anomalies.sql

# Run DataOps failure triage agent (also wired into Kestra error handlers)
python agents/triage_agent.py --local-only

# Query Star Schema via Guarded Text-to-SQL CLI
python analytics/text_to_sql.py "Which cities breached CPCB PM2.5 limits in the last 7 days?" --sql-only
```

---

## 📖 In-Depth Documentation

* **[System Architecture Deep-Dive](docs/ARCHITECTURE.md):** Detailed design analysis on 12-factor principles, FinOps calculations, and rate-limit bypass strategies.
* **[Data Dictionary & Schema Contracts](docs/DATA_DICTIONARY.md):** Complete field-level definitions, types, descriptions, and constraints for all dimensional models.
