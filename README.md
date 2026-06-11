# US Flights Data Warehouse

An end-to-end batch data warehouse for analyzing cancellations and delays across
US domestic flights. The project follows an Inmon-style layered architecture:
raw operational data is loaded into PostgreSQL, transformed with dbt into
integrated DDS entities and an analytical data mart, then published to
ClickHouse for visualization in Yandex DataLens.

## What This Project Demonstrates

- Batch ETL orchestration with Apache Airflow
- Incremental ingestion from an S3-compatible object store
- Layered warehouse design with STG, DDS, and DM schemas
- SQL transformations, data typing, and dependency lineage with dbt
- Airport dimension enrichment and local-time conversion
- Separation of completed and cancelled flight facts
- Analytical aggregation for airport, carrier, and regional reporting
- Export from PostgreSQL to ClickHouse for BI workloads
- Reproducible configuration through environment variables

## Technology Stack

| Area | Technology |
| --- | --- |
| Orchestration | Apache Airflow |
| Ingestion and export | Python 3, boto3, psycopg2, requests |
| Transformation | dbt Core, dbt-postgres, SQL |
| Operational warehouse | PostgreSQL |
| Analytical serving layer | ClickHouse |
| Object storage | S3-compatible Yandex Object Storage |
| Visualization | Yandex DataLens |

## Architecture

```mermaid
flowchart LR
    S3["S3 flight files<br/>CSV.GZ by date"] --> PY["Python batch loaders"]
    OA["OurAirports CSV"] --> PY
    PY --> STG["PostgreSQL STG<br/>raw source-shaped tables"]
    STG --> DBT["dbt transformations"]
    DBT --> DDS["PostgreSQL DDS<br/>airport dimension and flight facts"]
    DDS --> DM["PostgreSQL DM<br/>airport daily performance"]
    DM --> EXP["Python export task"]
    EXP --> CH["ClickHouse serving table"]
    CH --> DL["Yandex DataLens dashboard"]
    AF["Apache Airflow"] -. orchestrates .-> PY
    AF -. orchestrates .-> DBT
    AF -. orchestrates .-> EXP
```

## Business Goal

The warehouse supports analysis of:

- flight volume by airport, carrier, region, and date;
- cancellation counts and cancellation rates;
- departure delay frequency by airport;
- carrier delay performance;
- total delay minutes split by carrier, weather, NAS, security, and late
  aircraft causes.

The current demonstration dataset contains one loaded flight date, so the
dashboard focuses on comparisons between airports, carriers, and states rather
than a time-series chart.

## Source Data

### Flights

Compressed CSV files are read incrementally from:

```text
s3://gsbdwhdata/flights_us_data/YYYY-MM-DD/*.csv.gz
```

Selected source fields include the flight date, carrier, aircraft tail number,
flight number, origin and destination airport codes, scheduled departure and
arrival times, delay minutes, cancellation status, cancellation reason,
distance, and delay-cause components.

### Airports

Airport reference data is downloaded from
[OurAirports](https://ourairports.com/data/airports.csv). The selected
attributes include IATA and ICAO codes, airport name and type, country, region,
municipality, coordinates, elevation, and derived timezone.

## Warehouse Layers

### STG: Staging

STG preserves the source structure and keeps most incoming fields as text.
This minimizes ingestion failures caused by malformed or missing source values.

```text
team_kkkk_stg.airports_raw
team_kkkk_stg.flights_raw
team_kkkk_stg.stg_airports
team_kkkk_stg.stg_flights
```

The Python loader deletes and reloads only the requested flight date, making
the ingestion idempotent and suitable for repeated Airflow runs.

### DDS: Detailed Data Store

DDS contains cleaned and integrated business entities:

```text
team_kkkk_dds.dim_airport
team_kkkk_dds.fct_flights_completed
team_kkkk_dds.fct_flights_cancelled
```

`dim_airport` maps source IATA codes to warehouse airport keys and stores
location and timezone attributes. Completed and cancelled flights are separated
into two fact tables because they have different analytical properties and
measures.

Scheduled local departure is built from the flight date and source time.
PostgreSQL timezone conversion produces `timestamptz` values using the origin
airport timezone. For completed flights, estimated actual departure is
calculated as scheduled departure plus departure delay minutes.

### DM: Data Mart

The final mart is:

```text
team_kkkk_dm.dm_airport_daily_performance
```

Its grain is:

```text
flight date + origin airport + carrier
```

It contains dimensions for airport, region, city, carrier, and date, together
with measures for total, completed, cancelled, and delayed flights; cancellation
and delay rates; average delay and distance; and delay-cause totals.

## Airflow Pipeline

The DAG is named:

```text
team_kkkk_flights_dwh_pipeline
```

Tasks run sequentially:

```mermaid
flowchart LR
    A["init_postgres"] --> B["load_airports"]
    B --> C["load_flights"]
    C --> D["init_dbt_env"]
    D --> E["dbt_run_staging"]
    E --> F["dbt_run_dds"]
    F --> G["dbt_run_dm"]
    G --> H["export_dm_to_clickhouse"]
```

1. `init_postgres` creates team-specific schemas and raw STG tables, then
   removes previously built dbt relations so the transformation is repeatable.
2. `load_airports` downloads and reloads the airport reference dataset.
3. `load_flights` reads the requested S3 date prefix, decompresses CSV.GZ files,
   normalizes source column names, and inserts rows in batches.
4. `init_dbt_env` creates an isolated temporary Python environment on the
   Airflow worker and installs pinned dbt PostgreSQL packages.
5. `dbt_run_staging` casts and normalizes raw source values.
6. `dbt_run_dds` builds the airport dimension and completed/cancelled facts.
7. `dbt_run_dm` creates the analytical airport-performance mart.
8. `export_dm_to_clickhouse` recreates the serving dataset in ClickHouse and
   writes records in JSONEachRow batches.

The default demonstration load date is `2026-03-01`. A different available
source date can be supplied when triggering the DAG:

```json
{
  "load_date": "2026-03-02"
}
```

## ClickHouse and DataLens

The PostgreSQL mart is exported to:

```text
default.team_kkkk_dm_airport_daily_performance
```

ClickHouse acts as the BI-facing serving layer. The DataLens dashboard contains
four charts:

1. Top airports by number of departures
2. Airports with the highest departure-delay rate
3. Carriers with the highest departure-delay rate
4. States with the highest number of cancellations

The ClickHouse connection uses its HTTP interface. SSL must match the selected
endpoint and port; the course HTTP endpoint does not use HTTPS.

## Repository Structure

```text
.
|-- external_airflow/
|   `-- team_kkkk/
|       |-- flights_dwh_dag.py
|       |-- scripts/
|       |-- dbt_flights/
|       `-- profiles/
|-- scripts/
|   `-- upload_external_airflow.py
|-- docs/
|-- .env.example
|-- .gitignore
|-- requirements.txt
`-- README.md
```

`external_airflow/team_kkkk` is the complete package synchronized to the
course Airflow DAG bucket. The root `scripts` directory contains only the local
deployment utility.

## Configuration and Secret Management

No credentials are stored in tracked source files. Runtime values are read from
`.env`, which is excluded by `.gitignore`. `.env.example` documents all required
variables without containing real credentials.

The upload utility sends the DAG package and publishes the local `.env` as
`runtime.env` inside the restricted team prefix in the course DAG bucket. The
DAG reads that runtime configuration after Airflow synchronization. PostgreSQL credentials are
normally obtained from the existing Airflow connection named
`edu_dwh_postgres`; optional `.env` PostgreSQL values are only a fallback.

Before committing, verify that the secret file is ignored:

```bash
git check-ignore .env
```

Never commit `.env` or paste credentials into the DAG, dbt profile, README, or
Git history.

## Deployment

### 1. Prepare the local uploader

```bash
git clone https://github.com/Siuuuuuu0/Airflow.git
cd Airflow
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
```

Fill `.env` with the course S3, ClickHouse, and runtime configuration.

### 2. Upload the Airflow package

```bash
python3 scripts/upload_external_airflow.py
```

Files are uploaded under:

```text
s3://gsb2024airflow/team_kkkk/
```

Existing objects are overwritten using stable keys, so code updates do not
require new versioned folders or duplicate DAGs.

### 3. Run the pipeline

Open the course Airflow UI, wait for DAG synchronization, enable
`team_kkkk_flights_dwh_pipeline`, and trigger it. A successful run finishes
with all tasks green and reports the number of rows exported to ClickHouse.

## Design Decisions

- **Source-shaped STG:** ingestion remains tolerant of imperfect CSV values.
- **Integrated DDS:** business keys, airport references, timezones, and typed
  measures are resolved before reporting.
- **Separate flight facts:** completed and cancelled flights expose different
  attributes and are modeled independently.
- **Aggregated DM:** DataLens reads a compact table instead of repeatedly
  joining detailed flight facts.
- **Idempotent date loads:** rerunning a date replaces that date in raw staging
  rather than duplicating it.
- **Pinned dbt environment:** Airflow workers install known compatible dbt
  versions for reproducible execution.
- **ClickHouse serving layer:** BI queries are isolated from transformation
  workloads in PostgreSQL.

## Documentation

The `docs` directory contains the detailed Russian-language project report,
logical DDS model, Airflow execution evidence, and DataLens dashboard
screenshots.
