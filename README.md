# 🚲 Ecobici CDMX — End-to-end Data Platform

[![CI](https://github.com/brmorgar7/ecobici-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/brmorgar7/ecobici-pipeline/actions/workflows/ci.yml)
[![CD](https://github.com/brmorgar7/ecobici-pipeline/actions/workflows/cd.yml/badge.svg)](https://github.com/brmorgar7/ecobici-pipeline/actions/workflows/cd.yml)

A production-style data pipeline that turns the open data of **Ecobici** (Mexico City's
public bike-share system) into a reliable analytical model, and answers a real operational
question: **which stations run out of bikes, which ones overflow, and at what time?**

| | |
|---|---|
| **Volume** | 71.4 M trips · 48 months (Dec 2022 – Nov 2026) |
| **Processing** | PySpark (bronze, silver) · dbt + DuckDB (gold) |
| **Orchestration** | Dagster: assets, asset checks, monthly schedule |
| **Cloud** | AWS S3 data lake provisioned with Terraform · short-lived credentials only |
| **Delivery** | Docker · CI/CD on GitHub Actions · image published to GHCR |
| **Quality** | Integrity rules + quarantine · layer reconciliation · 21 unit tests · 27 dbt data tests |

![Net bike flow per station](docs/mapa.png)

---

## Key finding

On weekday mornings (7–9 h), the biggest imbalance in the system is at **mass-transit hubs**,
not in residential areas:

- **They empty out:** the cluster of stations next to **Buenavista** (suburban train, metro,
  BRT) loses ≈ 8,300 net bikes in September 2026; station 271-272 alone, −4,141. Same for
  Metro Balderas and Av. Cuauhtémoc.
- **They fill up:** the **Reforma corridor** (Río de Plata: +1,872) and the office areas of
  **Polanco and Nuevo Polanco**.

People arrive by mass transit and ride Ecobici for the last mile to the office. In the
evening (17–20 h) it reverses. **Operational implication:** daily rebalancing should move
bikes from Reforma and Polanco back to Buenavista.

---

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        P[Open data portal<br/>monthly CSV]
        G[GBFS API<br/>stations]
    end

    subgraph Dagster["Dagster (orchestration)"]
        L[landing/csv<br/>Python]
        B[lake_bronze/trips<br/>Spark · all strings]
        S[lake_silver/trips<br/>Spark · types, rules,<br/>quarantine, dedup]
        ST[bronze/stations_raw<br/>Python]
        D[gold<br/>dbt + DuckDB]
    end

    subgraph AWS["AWS (Terraform)"]
        S3[(S3 data lake<br/>versioned · private)]
    end

    P --> L --> B --> S --> D
    G --> ST --> D
    S -. sync / s3a .-> S3
    S3 -. httpfs · dbt target s3 .-> D
    D --> APP[Streamlit<br/>dashboard]
```

| Layer | What it does | Owner |
|---|---|---|
| Landing | Monthly CSVs downloaded from the portal, idempotent | Python (`ingest/`) |
| Bronze | Partitioned Parquet, everything as text, with lineage (`source_file`, `ingested_at`) | Spark |
| Silver | Types, integrity rules (`ecobici/rules.py`), quarantine, dedup, local time | Spark |
| Gold | Facts, dimensions and aggregates (daily, hourly, flow per station) | dbt + DuckDB |
| Serving | Dashboard with historical trend, heatmap and flow map | Streamlit |
| Lake in the cloud | Same bronze/silver layout in S3, readable by DuckDB, dbt and Spark | Terraform + AWS |

**Stack:** Python · PySpark · dbt · DuckDB · Dagster · Docker · Terraform · AWS S3 ·
GitHub Actions · Streamlit · uv · pytest

---

## Design decisions

- **One layer, one owner.** Spark owns bronze and silver (the heavy, messy part: monthly
  CSVs with changing formats); dbt owns gold (SQL aggregates with declarative tests). There
  used to be two silvers with different rules: a bug fixed in one was still alive in the other.
- **Rules as a contract.** Every silver rule lives in `ecobici/rules.py`, with no Spark
  dependency: the job, the tests and the Dagster checks all use the same definitions.
- **Rules decided with data.** Each rule was profiled on the full history first. Example:
  trips under 1 min turned out to be real (neighbouring stations ~120 m apart), so the rule
  became `> 0 and ≤ 24 h`, not `1 min – 3 h`.
- **Quarantine, not deletion.** Rows that fail a rule go to `quarantine/` with a `dq_reason`;
  the reconciliation `bronze = silver + quarantine + duplicates` matches exactly.
- **Local time without zone (`TIMESTAMP_NTZ`).** Spark stored UTC instants and DuckDB read
  them 6 h off. Now 12:10 in the CSV is 12:10 in every engine (a test guarantees it).
- **Deterministic key.** `trip_id` = SHA-256 of 7 raw columns.
- **Migration with parity.** Moving gold from Spark to dbt, both ran in parallel and were
  compared key by key (3 tables, zero differences) before the Spark job was deleted.
- **Configuration by environment.** `ECOBICI_DATA_DIR` sets where the data lives, and
  `ECOBICI_LAKE_URI` switches dbt between the local lake and S3: same code on a Mac, in
  Docker and against the cloud.
- **No long-lived keys, anywhere.** AWS access uses `aws login` (temporary credentials) and a
  `credential_process` profile that DuckDB and Spark read through the AWS SDK. The code only
  knows a profile *name*.
- **Deploy only what passed.** CD is triggered by the CI finishing green on `main`
  (`workflow_run`), never by a push alone.
- **Pinned dependencies.** `pyproject.toml` declares direct dependencies; `uv.lock` freezes the
  exact versions (the same locally, in CI and in the image).

---

## Data quality

- **21 unit tests** (pytest + local Spark) on the silver rules: quarantine reasons, gender and
  age normalisation, deterministic key, local-time storage, file-name parsing.
- **27 dbt data tests** on the real data (`not_null`, `unique`, `relationships`, accepted values).
- **Dagster asset check** `silver_reconciliation`: bronze = silver + quarantine + duplicates,
  with a maximum quarantine rate (`MAX_QUARANTINE_PCT`).
- **Verification across engines:** the S3 copy of silver is checked against the local one
  (`scripts/check_s3_lake.py`): 71,443,337 trips · 48 months on both sides.

---

## Cloud and CI/CD

**Infrastructure as code (`infra/`).** Terraform creates the lake bucket in `us-east-2` with
public access blocked, versioning enabled and a lifecycle rule (old versions expire after 7
days, incomplete uploads after 1). Default tags mark every resource as `Project=ecobici`,
`ManagedBy=terraform`.

**Three engines, one lake.**

| Engine | How it reaches S3 | Proof |
|---|---|---|
| DuckDB | `httpfs` + secret `credential_chain` (profile) | `scripts/check_s3_lake.py` |
| dbt | target `s3` in `dbt/profiles.yml` + `ECOBICI_LAKE_URI` | `dbt show --target s3 …` |
| Spark | `s3a://` with `hadoop-aws` 3.5.0 + AWS SDK v2 profile provider | `scripts/s3a_demo.py` (reads and writes) |

**Pipeline on every change.**

```
PR ──► CI: pytest (Java 17, Spark) ──► docker build ──► smoke test (dbt parse + dagster validate)
merge to main ──► CI green ──► CD: build and push ghcr.io/brmorgar7/ecobici-pipeline:{latest, sha-xxxxxxx}
```

---

## Performance findings

Measured while moving the lake to S3 (DuckDB, `count(*)` over silver, from a laptop in Mexico
City to `us-east-2`):

| Query | Files touched | Time |
|---|---|---|
| Full silver, local disk | 9,421 | **0.5 s** |
| Full silver, S3 | 9,421 | **525 s** |
| One month, S3 (partition pruning on `year`/`month`) | ~205 | **21 s** |

- **Small files problem.** The dedup shuffle leaves 200 partitions and `partitionBy(year,
  month)` writes one file per task in every month: 9,421 files of ~0.65 MB. In object storage
  the cost is the number of requests, not the bytes. Fix planned: `repartition("year",
  "month")` before writing, then measure again.
- **Partition pruning works:** filtering by the partition columns skips ~98 % of the files.
- **Compute belongs next to the data.** Reading S3 from a laptop is latency-bound (16 % CPU
  during the query); the next step is running the compute in the same region as the lake.

---

## How to run

### With Docker (recommended)
```bash
docker compose up --build
```
- **Dagster** at http://localhost:3000: materialise the `pipeline_mensual` job
  (download → Spark → dbt). The first run processes the whole history.
- **Dashboard** at http://localhost:8501.

Data lives in `data/` (a volume), outside the image.

Or pull the published image:
```bash
docker pull --platform linux/amd64 ghcr.io/brmorgar7/ecobici-pipeline:latest
```

### Local (macOS/Linux, Python 3.12 + Java 17)
```bash
make setup       # exact dependencies from uv.lock
make pipeline    # download → Spark bronze/silver → stations → dbt
make dagster     # or orchestrated, UI at http://localhost:3000
make app         # dashboard at http://localhost:8501
make test        # unit tests
```

### Against the S3 lake (optional, needs AWS access)
```bash
aws login --profile ecobici
terraform -chdir=infra init && terraform -chdir=infra apply
export ECOBICI_DATA_DIR="$PWD/data"
export ECOBICI_LAKE_URI="s3://$(terraform -chdir=infra output -raw lake_bucket_name)"
.venv/bin/dbt run --project-dir dbt --profiles-dir dbt --target s3 --select stg_trips fct_trips
```

---

## Repository layout

```
ingest/        downloads (portal CSVs, GBFS stations)
jobs/          Spark jobs: bronze_trips.py, silver_trips.py
ecobici/       rules.py (data contract) · orchestration/ (Dagster definitions)
dbt/           staging (views over silver) · marts (gold) · history
app/           Streamlit dashboard
infra/         Terraform: S3 lake bucket
scripts/       S3 checks and demos
tests/         pytest (Spark rules, parsing)
.github/       CI and CD workflows
```

---

## Roadmap

- [ ] Fix small files in silver and publish before/after numbers.
- [ ] GitHub Actions → AWS with **OIDC** and a least-privilege role; Terraform state in S3.
- [ ] Run the compute in AWS, next to the lake.
- [ ] dbt unit tests and `ruff` in CI.
- [ ] Monthly partitions in Dagster (a month's CSV also contains trips from the previous month).

---

Data: [Ecobici open data](https://ecobici.cdmx.gob.mx/datos-abiertos/), Government of Mexico City.
