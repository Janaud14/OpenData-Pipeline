# OpenData Pipeline

**Batch data engineering pipeline: from a public API to analytics-ready storage.**

OpenData Pipeline ingests French job postings from the France Travail public API, cleans and transforms them with **PySpark**, stores them efficiently in **Parquet**, and loads them into **MongoDB** for analytical queries. The whole flow is containerized and reproducible.

It's a compact, complete proof of the core batch data-engineering skills: authenticated API ingestion, distributed transformation, columnar storage, and NoSQL document analytics.

---

## Problem

Public data is rarely usable as-is. It comes from APIs as nested, heterogeneous JSON, in volumes that grow fast. Turning it into something analysts can query means **ingesting it reliably, cleaning and reshaping it, storing it efficiently, and exposing it for analysis**.

This pipeline does exactly that on a real dataset — 1,200 data-related job postings — and answers concrete questions: which technologies are most in demand, where the jobs are, and what contract types dominate.

---

## Architecture

```
France Travail API  →  Raw JSON  →  PySpark  →  Parquet  →  MongoDB  →  queries
   (OAuth2)            (raw layer)  (transform) (storage)   (analytics)
```

- **Ingestion** — authenticated calls (OAuth2) with pagination, saved as raw JSON.
- **PySpark** — flatten nested structs, detect technologies, aggregate.
- **Parquet** — columnar, compressed, typed storage.
- **MongoDB** — document store queried with the Aggregation Pipeline.
- **Docker** — MongoDB runs in a container with a persistent volume.

---

## Tech stack

| Component | Role |
|-----------|------|
| **France Travail API** | Public data source (job postings), OAuth2-secured |
| **Python (requests)** | Ingestion + pagination + rate limiting |
| **Apache Spark (PySpark)** | Distributed cleaning, transformation, aggregation |
| **Parquet** | Columnar, compressed storage layer |
| **MongoDB** | NoSQL document store for analytical queries |
| **Docker Compose** | Containerized, reproducible MongoDB with persistence |

---

## Pipeline steps

### 1. Ingestion (`ingestion/fetch_offers.py`)
Authenticates via **OAuth2 client credentials** (credentials kept in a `.env`, never committed), then paginates through the API (150 offers per call, `Range` header) with a short delay between calls to respect rate limits. Saves ~1,200 raw offers as JSON.

### 2. Transformation (`spark/transform.py`)
Loads the raw JSON into a Spark DataFrame and:
- **flattens nested structs** (`lieuTravail.codePostal`, `entreprise.nom`, …),
- derives a `departement` column from the postal code,
- **detects technologies** mentioned in each offer (Python, SQL, Spark, Power BI, …),
- runs **`groupBy` aggregations** (contract type, department, top companies),
- writes the cleaned data to **Parquet**.

### 3. Loading (`mongo/load_to_mongo.py`)
Reads the Parquet, inserts each offer as a **document** into a MongoDB collection (idempotent: clears before reload).

### 4. Analytics (`mongo/queries.py`)
Queries MongoDB with the **Aggregation Pipeline** (`$match`, `$group`, `$sort`, `$limit`).

---

## Key results (on 1,200 data job postings)

**Most-demanded technologies:**

| Tech | Offers | Tech | Offers |
|------|--------|------|--------|
| SQL | 512 | AWS | 104 |
| Python | 424 | Snowflake | 96 |
| Tableau | 408 | Spark | 72 |
| Power BI | 328 | dbt | 72 |

**Geography:** more than a third of data jobs are in the Paris region — dept **75 (208 offers)** and **92 (144)** lead, ahead of Lyon (69), Lille (59) and Toulouse (31).

**Contracts:** 832 permanent (CDI, ~69%), the rest fixed-term / freelance.

*(Note: keyword detection uses simple substring matching, so counts are approximate — e.g. "sql" also matches "mysql". A word-boundary regex would refine this.)*

---

## What this project demonstrates

Three concepts, each an interview classic:

- **Spark vs Pandas** — same code runs on one machine or a cluster; Spark distributes work when data exceeds memory. Here the volume is modest, but the code scales unchanged.
- **Lazy evaluation** — transformations (`select`, `withColumn`, `groupBy`) build a plan; nothing runs until an action (`show`, `count`, `write`) triggers it. Spark optimizes the whole plan first.
- **Why Parquet** — columnar, compressed, typed. The dataset shrank from **7 MB (JSON) to ~300 KB (Parquet)**, ~24× smaller.
- **Why MongoDB over PostgreSQL** — flexible schema fits heterogeneous, nested API data with no rigid schema to define upfront.

---

## Running the project

### Prerequisites
- Docker Desktop
- Python 3.12+ and Java 17 (required by Spark)
- France Travail API credentials (free — register at francetravail.io)

### 1. Configure credentials
Create a `.env` file at the project root (never committed):
```
FT_CLIENT_ID=your_client_id
FT_CLIENT_SECRET=your_client_secret
```

### 2. Set up the environment
```bash
python -m venv .venv
.venv\Scripts\Activate.ps1        # Windows
pip install -r requirements.txt
```

### 3. Start MongoDB
```bash
docker compose up -d
```

### 4. Run the pipeline
```bash
python ingestion/fetch_offers.py   # API -> raw JSON
python spark/transform.py          # transform -> Parquet
python mongo/load_to_mongo.py      # Parquet -> MongoDB
python mongo/queries.py            # analytics
```

---

## Project structure

```
opendata-pipeline/
├── docker-compose.yml
├── requirements.txt
├── .env                     # not committed
├── .gitignore
├── ingestion/
│   └── fetch_offers.py
├── spark/
│   └── transform.py
├── mongo/
│   ├── load_to_mongo.py
│   └── queries.py
└── data/
    ├── raw/                 # raw JSON
    └── processed/           # Parquet
```

---

## Limitations (V1)

- **Keyword detection** uses substring matching (false positives possible); a word-boundary regex would refine it.
- **Missing values** shift representation across tools (NULL in Spark → NaN in Pandas) — a known pitfall when chaining technologies.
- **MongoDB credentials** are inline in the compose file for simplicity; production would use secrets / `.env`.
- **No orchestration** — steps are run manually.

## Future improvements

- Orchestrate the steps (Airflow or Prefect) to run on a schedule with dependency management.
- Single entry point (`main.py` / Makefile) to run the full pipeline in one command.
- Word-boundary regex for cleaner technology detection.
- Incremental loads instead of full reloads.

---

*Built as a hands-on data engineering project — from a public API to analytics-ready NoSQL storage, with distributed processing in between.*
