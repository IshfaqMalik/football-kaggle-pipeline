# Football Analytics Pipeline

A modular, production-grade ETL pipeline built with Python and Apache Airflow, processing the [Kaggle Football Dataset](https://www.kaggle.com/datasets/davidcariboo/player-scores/data) through a **Medallion Architecture** (Bronze → Silver → Gold).

---

## Architecture

```
Kaggle CSVs → Bronze (raw parquet) → Data Quality → Silver (star schema) → Gold (aggregations)
                                                          ↑
                                                    SCD Type 2
```

Orchestrated by **Apache Airflow**, containerised with **Docker**, and tested with **pytest**.

---

## Pandas vs PySpark — Design Decision

**Choice: Pandas**

### Rationale

The Kaggle Football Dataset contains approximately 50,000–500,000 rows across all tables. This volume fits comfortably in memory on a standard laptop (under 1GB total). Pandas is the appropriate choice for this scale for the following reasons:

| Criteria | Pandas | PySpark |
|----------|--------|---------|
| **Data volume** | Ideal for datasets under ~10GB | Designed for datasets exceeding single-machine memory |
| **Setup complexity** | `pip install pandas` | Requires JVM, Spark cluster, driver/executor config |
| **Docker packaging** | Lightweight image (~500MB) | Heavy image (~2GB+) with Java runtime |
| **Development speed** | Fast iteration, instant feedback | Slower startup, lazy evaluation debugging |
| **Unit testing** | Simple DataFrame assertions | Requires SparkSession setup/teardown |
| **Execution overhead** | None — runs natively | JVM startup, serialisation between Python and JVM |

### When I would switch to PySpark

- Any single table exceeds approximately 10GB (Pandas struggles with memory)
- The pipeline needs distributed execution across multiple nodes
- Real-time or streaming ingestion is required (Structured Streaming)
- The data volume grows to billions of rows
- The pipeline needs to run on a Spark-native platform (e.g. Databricks, EMR)

### Modularity for framework swap

The pipeline uses a modular class-based architecture where transformation logic is isolated in dedicated methods. The Pandas-specific operations (`.groupby()`, `.merge()`, `.to_parquet()`) are contained within the class methods. Swapping to PySpark would require replacing the internals of these methods while the function signatures, config loading, orchestration layer, and test structure remain unchanged.

---

## Project Structure

```
football-pipeline/
├── config/
│   └── pipeline_config.yml          # All config: schemas, paths, DQ rules, mappings
├── dags/
│   └── football_pipeline_dag.py     # Airflow DAG
├── data/
│   ├── raw/                         # Day 1 Kaggle CSVs (place files here)
│   ├── raw/day2/                    # Day 2 snapshot (for incremental testing)
│   ├── bronze/                      # Raw parquet with schema enforcement
│   ├── silver/                      # Star schema (facts + dimensions)
│   └── gold/                        # Business aggregations
├── docker/
│   └── Dockerfile
├── logs/
│   └── dq/                          # DQ reports (JSON)
├── src/
│   ├── ingestion/
│   │   ├── bronze_table.py          # CSV → parquet ingestion
│   │   └── incremental.py           # Delta/incremental load logic
│   ├── data_quality/
│   │   └── data_quality.py          # DQ checks with structured reporting
│   ├── silver/
│   │   └── transformation.py        # Star schema, SCD2, transformations
│   ├── gold/
│   │   └── aggregation.py           # Business aggregations
│   └── utils/
│       └── helpers.py               # Config loader
├── tests/
│   ├── test_ingestion.py
│   ├── test_data_quality.py
│   ├── test_transformations.py
│   └── test_incremental.py
├── docker-compose.yaml
├── requirements.txt
├── conftest.py
└── README.md
```

---

## Quick Start

### 1. Clone and set up data

```bash
git clone https://github.com/IshfaqMalik/football-kaggle-pipeline
cd football-pipeline
```

Download the [Kaggle Football Dataset](https://www.kaggle.com/datasets/davidcariboo/player-scores/data) and place these CSVs in `data/raw/`:

- `players.csv`
- `games.csv`
- `appearances.csv`
- `clubs.csv`
- `competitions.csv`
- `player_valuations.csv`

### 2. Run with Docker (recommended)

```bash
docker-compose up
```

This starts:
- Airflow Webserver at **http://localhost:8080** (login: admin / admin)
- Airflow Scheduler
- PostgreSQL metadata database

The DAG `football_analytics_pipeline` is visible in the Airflow UI and can be triggered manually.

### 3. Run locally (without Docker)

```bash
python -m venv venv
source venv/bin/activate
pip install -r requirements.txt

# Run the full pipeline
python -m src.ingestion.bronze_table
python -m src.data_quality.data_quality
python -m src.silver.transformation
python -m src.gold.aggregation

# Run tests
pytest tests/ -v
```

---

## Pipeline Layers

### Bronze (Raw Ingestion)

- Reads CSVs from `data/raw/`
- Enforces column types from config schemas using `pd.to_numeric(errors='coerce')` for safe casting
- Adds ingestion metadata (`_source_file`, `_ingestion_timestamp`)
- Writes to `data/bronze/` as `.parquet`
- No business logic — minimal transformation to preserve raw data fidelity

### Data Quality

| Check Type | Rule | Implementation |
|------------|------|----------------|
| **Null checks** | `player_id` and `game_id` must not be null | `df[col].isnull().sum()` |
| **Referential integrity** | `appearances.player_id` must exist in `players` table | Set subtraction on unique keys to find orphans |
| **Valid ranges** | `minutes_played ≥ 0`, `goals ≥ 0`, `assists ≥ 0` | Conditional count of values below minimum |
| **Duplicate detection** | No duplicate rows per table | `df.duplicated().sum()` |

Results are written to a structured JSON report in `logs/dq/dq_report.json`.

### Silver (Star Schema)

**Transformations applied:**

| Transformation | Description | Method |
|----------------|-------------|--------|
| Normalise positions | Standardise player position labels (e.g. Attack → Forward) | `normalise_position()` |
| Standardise countries | Map raw country strings to consistent names (e.g. Türkiye → Turkey) | `standardise_country()` |
| Match outcome | Derive win/loss/draw from home and away goal counts | `derive_win_loss_draw()` |
| Season derivation | Extract season year from match date column | `extract_season()` |

**Star schema tables:**

| Table | Type | Description |
|-------|------|-------------|
| `fact_appearances` | Fact | Player appearances with goals, assists, minutes, derived season |
| `fact_games` | Fact | Match results with derived outcomes (win/loss/draw) |
| `dim_players` | Dimension (SCD2) | Player master with normalised positions, SCD Type 2 tracking |
| `dim_clubs` | Dimension | Club master data |
| `dim_competitions` | Dimension | Competition reference with standardised countries |
| `dim_date` | Dimension | Date dimension from game dates (year, month, day, day_of_week, quarter, is_weekend) |

### Gold (Aggregated)

| Table | Key Metrics |
|-------|-------------|
| `player_performance` | Total goals, assists, minutes, yellow/red cards, appearances by player by season |
| `club_performance` | Wins, losses, draws, goals scored/conceded, goal difference, points by club by season |
| `player_valuation_trend` | Market value over time with 3-period rolling average |

---

## Incremental & Historical Loads

### Delta / Incremental Load

Place modified CSVs in `data/raw/day2/` with:
- New rows (e.g. new game records)
- Updated rows (e.g. changed player valuations or club transfers)
- Optionally soft-deleted rows

Run:
```bash
python -m src.ingestion.incremental
```

The module compares day2 data against existing bronze parquet using primary keys:
- **Inserts**: keys present in new data but not in existing (set subtraction)
- **Updates**: common keys where non-key column values differ (string comparison)
- **Deletes**: keys present in existing but not in new data

The process is **idempotent** — re-running produces the same result without creating duplicates.

### SCD Type 2 (Slowly Changing Dimensions)

`dim_players` implements SCD Type 2 with the following tracking fields:

| Field | Description |
|-------|-------------|
| `effective_date` | When this version became active |
| `end_date` | When this version was superseded (`9999-12-31` if current) |
| `is_current` | Boolean flag for the active version |

**Tracked columns:** `current_club_id`, `current_club_name`, `market_value_in_eur`, `position`

Any change to these columns closes the existing record and creates a new version, preserving the full history of player changes.

**Example — player transfers from Arsenal to Chelsea:**

```
Before (Day 1):
player_id=1 | club=Arsenal | effective=2024-01-01 | end=9999-12-31 | is_current=True

After (Day 2):
player_id=1 | club=Arsenal | effective=2024-01-01 | end=2024-06-15 | is_current=False  ← closed
player_id=1 | club=Chelsea | effective=2024-06-15 | end=9999-12-31 | is_current=True   ← new version
```

---

## Airflow DAG

```
bronze_ingestion → data_quality_checks → silver_transformation → gold_aggregation
```

| Setting | Value |
|---------|-------|
| Schedule | `@hourly` (configurable) |
| Retries | 2 retries with 5-minute delay |
| Concurrency | `max_active_runs=1` (prevents concurrent executions) |
| Catchup | Disabled (skips historical runs) |
| Idempotent | Re-runs overwrite parquet files without creating duplicates |

---

## Testing

```bash
pytest tests/ -v
```

| Test File | What Is Tested |
|-----------|----------------|
| `test_ingestion.py` | CSV to parquet conversion, metadata columns, empty CSV handling |
| `test_data_quality.py` | Null detection (pass/fail), referential integrity (orphan keys), range validation, duplicate detection |
| `test_transformations.py` | Position normalisation, country standardisation, match outcome derivation, season extraction |
| `test_incremental.py` | New record detection, update detection, delete detection, idempotent apply, initial load |

All tests use small synthetic DataFrames — no dependency on real data files. Tests run anywhere without additional setup.

---

## Configuration

All pipeline settings live in `config/pipeline_config.yml`:

- Table schemas and primary keys
- File paths and layer directories
- Position normalisation mappings
- Data quality rules (null checks, referential integrity, range checks)
- Incremental load primary keys and strategy

No hard-coded values in the codebase. Adding a new table or DQ rule is a config change, not a code change.

---

## Docker Setup

The Docker setup uses **4 services** (simplified from the official Airflow template):

| Service | Purpose |
|---------|---------|
| `postgres` | Airflow metadata database |
| `airflow-init` | Database initialisation and admin user creation |
| `airflow-webserver` | Web UI on port 8080 (login: admin / admin) |
| `airflow-scheduler` | Executes the DAG on schedule |

Uses **LocalExecutor** (single-machine, no Redis/Celery needed). Extended from the official `apache/airflow:2.9.1-python3.11` base image.

---

## Documentation & References

| Topic | Link |
|-------|------|
| Kaggle Football Dataset | https://www.kaggle.com/datasets/davidcariboo/player-scores/data |
| Pandas documentation | https://pandas.pydata.org/docs/ |
| PyArrow (parquet) | https://arrow.apache.org/docs/python/ |
| Apache Airflow docs | https://airflow.apache.org/docs/apache-airflow/2.9.1/index.html |
| Airflow Docker Compose guide | https://airflow.apache.org/docs/apache-airflow/2.9.1/howto/docker-compose/index.html |
| Extending Airflow Docker image | https://airflow.apache.org/docs/docker-stack/build.html |
| Airflow CLI reference | https://airflow.apache.org/docs/apache-airflow/2.9.1/cli-and-env-variables-ref.html |
| Docker Compose docs | https://docs.docker.com/compose/ |
| Dockerfile reference | https://docs.docker.com/reference/dockerfile/ |
| pytest documentation | https://docs.pytest.org/en/stable/ |
| Medallion architecture | https://www.databricks.com/glossary/medallion-architecture |
| SCD Type 2 pattern | https://en.wikipedia.org/wiki/Slowly_changing_dimension#Type_2:_add_new_row |
| Star schema design | https://en.wikipedia.org/wiki/Star_schema |
| Python logging module | https://docs.python.org/3/library/logging.html |
| PyYAML | https://pyyaml.org/wiki/PyYAMLDocumentation |

---

## Requirements

```
pandas>=2.0.0
pyarrow>=14.0.0
pyyaml>=6.0
pytest>=7.0.0
```
