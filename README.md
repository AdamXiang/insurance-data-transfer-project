# Insurance Data Pipeline

![Python](https://img.shields.io/badge/Python-3.12-3776AB?style=flat&logo=python&logoColor=white)
![dbt](https://img.shields.io/badge/dbt--core-1.11-FF694B?style=flat&logo=dbt&logoColor=white)
![Snowflake](https://img.shields.io/badge/Snowflake-Data_Warehouse-29B5E8?style=flat&logo=snowflake&logoColor=white)
![MongoDB](https://img.shields.io/badge/MongoDB_Atlas-Document_Store-47A248?style=flat&logo=mongodb&logoColor=white)
![Airbyte](https://img.shields.io/badge/Airbyte-EL_Connector-615EFF?style=flat&logo=airbyte&logoColor=white)
![Power BI](https://img.shields.io/badge/Power_BI-Visualization-F2C811?style=flat&logo=powerbi&logoColor=black)

> A batch ELT pipeline that continuously generates synthetic insurance claim data, transfers it from MongoDB Atlas to Snowflake via Airbyte, transforms it with dbt, and surfaces fraud analytics in Power BI.

---

## Architecture

```
┌─────────────────┐     ┌───────────────────-┐     ┌──────────────────────────────────────┐     ┌───────────┐
│  Python Faker   │────▶│  MongoDB Atlas     │────▶│            Airbyte Cloud             │────▶│ Snowflake │
│  (Simulator)    │     │  insurance.claims  │     │  MongoDB → Snowflake (every 6 hrs)   │     │ RAW layer │
│  generator_data │     │  insurance.customer│     │  Incremental Sync + Deduplication    │     │           │
└─────────────────┘     └───────────────────-┘     └──────────────────────────────────────┘     └─────┬─────┘
                                                                                                       │
                                                                                                       ▼
                                                                                              ┌─────────────────┐
                                                                                              │   dbt-core      │
                                                                                              │  stg_claims     │
                                                                                              │  (type casting) │
                                                                                              │       ▼         │
                                                                                              │  mart_claims    │
                                                                                              │  (aggregation)  │
                                                                                              └────────┬────────┘
                                                                                                       │
                                                                                                       ▼
                                                                                              ┌─────────────────┐
                                                                                              │    Power BI     │
                                                                                              │  DirectQuery    │
                                                                                              │  Fraud Dashboard│
                                                                                              └─────────────────┘
```

### Data Flow

| Stage | Tool | Schema/Layer | Description |
|---|---|---|---|
| **Ingestion** | Python + Faker | — | Generates synthetic customer & claim records every 2 seconds |
| **Storage** | MongoDB Atlas | `insurance.claims` / `insurance.customers` | Raw document store; acts as the operational data source |
| **Extract & Load** | Airbyte Cloud | Snowflake `RAW` | Batch sync every 6 hours; handles incremental state via `airbyte_internal` |
| **Transform** | dbt-core | `staging` → `mart` | Type casting in staging; monthly fraud aggregation in mart |
| **Visualization** | Power BI | `mart_claims` | DirectQuery mode for live Snowflake reads |

---

## 🛠️ Tech Stack & Design Decisions

### Why Airbyte over a custom Python ETL script?

Writing a custom MongoDB → Snowflake connector requires handling three non-trivial problems: incremental cursor management, schema evolution, and write idempotency. Airbyte solves all three out of the box. The `airbyte_internal` schema it creates in Snowflake stores sync state — do not delete it, or your next run will fall back to a full refresh and duplicate records.

### Why batch (6-hour) instead of streaming?

This is a deliberate trade-off. Snowflake charges per warehouse compute-second. A continuous streaming ingestion pattern (e.g. Kafka → Snowflake Snowpipe) would keep the warehouse warm at all times, burning free-trial credits. For an analytics use case where data freshness of 6 hours is acceptable, scheduled batch is the cost-rational choice.

### Why dbt with only two layers (staging → mart)?

For a single-source pipeline with one primary entity (`claims`), an intermediate layer adds complexity without adding clarity. The staging layer enforces type contracts (`TO_DATE`, `::float`, `::boolean`) on Airbyte's raw JSON output. The mart layer aggregates directly from staging. An intermediate layer becomes justified when you need to join multiple staging models before aggregating.

---

## 📁 Project Structure

```
adamxiang-insurance-data-transfer-project/
├── config.py                        # Connection config — populate from env vars
├── generator_data.py                # Faker-based continuous data simulator
├── requirements.txt                 # Pinned dependencies
├── pyproject.toml                   # Project metadata (Python 3.12+)
└── Insurance_Pipeline/              # dbt project root
    ├── dbt_project.yml              # dbt config: profile, model paths, materialization
    └── models/
        ├── source.yml               # Declares Snowflake RAW.CLAIMS as dbt source
        ├── staging/
        │   └── stg_claims.sql       # VIEW: type casting + column standardization
        └── mart/
            └── mart_claims.sql      # TABLE: monthly aggregation by claim_type & fraud
```

### Key File Roles

**`generator_data.py`** — Runs a `while True` loop that generates one customer + one claim record every 2 seconds and inserts them into MongoDB. Uses `random.randint` for discrete IDs and `random.uniform` for continuous claim amounts. Fraud rate is set at 5% (`random.random() < 0.05`).

**`stg_claims.sql`** — The data contract layer. Casts MongoDB's string-encoded date to `DATE`, ensures `amount` is `FLOAT`, and coerces `is_fraud` to `BOOLEAN`. Materialized as a `view` to avoid redundant storage.

**`mart_claims.sql`** — The gold table. Aggregates claims monthly by `claim_type`, producing `claims_count`, `total_amount`, and `fraud_count`. Materialized as a `table` for query performance in Power BI.

---

## Prerequisites

- Python >= 3.12
- [MongoDB Atlas](https://www.mongodb.com/cloud/atlas) account (Free Tier available)
- [Snowflake](https://www.snowflake.com/) account (30-day free trial)
- [Airbyte Cloud](https://airbyte.com/) account (30-day free trial)
- [Power BI Desktop](https://powerbi.microsoft.com/) (Windows) or Power BI Service

---

## Setup & Installation

### Step 1 — Clone the repository and install dependencies

```bash
git clone https://github.com/adamxiang/insurance-data-transfer-project.git
cd insurance-data-transfer-project
pip install -r requirements.txt
```

### Step 2 — Set up MongoDB Atlas

1. Create a free-tier cluster on [MongoDB Atlas](https://cloud.mongodb.com)
2. Create a database user with `atlasAdmin` permissions
3. Copy your connection string (Python driver, v4.7+)
4. Whitelist your local IP under **Network Access**

> ⚠️ **Airbyte IP Whitelist:** When you configure Airbyte in Step 4, you must also whitelist all Airbyte egress IPs in MongoDB Atlas Network Access. Airbyte displays the full IP list during connector setup. The fastest approach is to add them as a CIDR range rather than one-by-one.

### Step 3 — Set up Snowflake

Run the following in a Snowflake worksheet using `ACCOUNTADMIN`:

```sql
USE ROLE ACCOUNTADMIN;
CREATE DATABASE INSURANCE;
CREATE SCHEMA INSURANCE.RAW;
```

### Step 4 — Configure Airbyte

1. Log in to [Airbyte Cloud](https://cloud.airbyte.com)
2. Create a new **Source**: select `MongoDB Atlas`, enter your connection string, database name (`insurance`), username, and password
3. Whitelist all listed Airbyte IPs in MongoDB Atlas (see Step 2 note)
4. Create a new **Destination**: select `Snowflake`, enter your account host, warehouse (`COMPUTE_WH`), database (`INSURANCE`), schema (`RAW`), username, and password
5. Create a **Connection**: select `claims` and `customers` streams; set sync mode to `Replicate Source (Full Refresh)` or `Append Historical Changes`
6. Set **Schedule**: `Every 6 hours`
7. Set **Destination Namespace**: `Destination-defined` (maps to `RAW`)
8. Click **Finish & Sync**

### Step 5 — Configure the data generator

Populate `config.py` with your MongoDB connection string:

```python
configurations = {
    'USERNAME': 'your_username',
    'PASSWORD': 'your_password',
    'CONNECTION_STRING': 'mongodb+srv://...',
}
```

> ⚠️ Never commit credentials. Use environment variables or a `.env` file in production.

### Step 6 — Run the data generator

```bash
python generator_data.py
```

The simulator inserts one customer + one claim record every 2 seconds. Verify data appears in MongoDB Atlas Data Explorer under `insurance > claims`.

### Step 7 — Run dbt transformations

Configure your dbt profile in `~/.dbt/profiles.yml`:

```yaml
Insurance_Pipeline:
  target: dev
  outputs:
    dev:
      type: snowflake
      account: <your_snowflake_account>
      user: <your_username>
      password: <your_password>
      role: ACCOUNTADMIN
      database: INSURANCE
      warehouse: COMPUTE_WH
      schema: PUBLIC
      threads: 4
```

Then run:

```bash
cd Insurance_Pipeline
dbt debug      # Verify connection
dbt run        # Build staging + mart models
```

### Step 8 — Connect Power BI

1. Open Power BI Desktop → **Get Data** → **Snowflake**
2. Enter your Snowflake account host and warehouse
3. Select `INSURANCE > PUBLIC > MART_CLAIMS`
4. Choose **DirectQuery** mode for live data refresh

> [建議在此處插入 Power BI Dashboard 截圖]

---

## Output: mart_claims

The final gold table exposes the following fields, queryable directly from Power BI:

| Column | Type | Description |
|---|---|---|
| `month` | DATE | Truncated to first day of each month |
| `claim_type` | VARCHAR | `Accident`, `Theft`, or `Fire` |
| `claims_count` | INTEGER | Total claims in that month/type |
| `total_amount` | FLOAT | Sum of claim amounts |
| `fraud_count` | INTEGER | Claims where `is_fraud = TRUE` |

---

## Known Limitations & v2 Roadmap

| Item | Current State | v2 Plan |
|---|---|---|
| Data quality tests | None | Add `dbt test` (not_null, unique, accepted_values) |
| Airbyte IP management | Manual IP-by-IP whitelist | Use CIDR range notation |
| Pipeline orchestration | Manual / Airbyte scheduler | Apache Airflow DAG |
| Ingestion latency | 6-hour batch | Kafka + Snowpipe for near-realtime |
| dbt layers | staging → mart | Add intermediate layer for multi-source joins |

---

## Acknowledgments

* **Data with Jay** for providing this amazing project [tutorial](https://www.youtube.com/watch?v=JCDrvXwh4BQ&t=230s) | [Linkedin](https://www.linkedin.com/in/jayachandrakadiveti/)
---

## 📄 License

MIT License — see [LICENSE](LICENSE) for details.
