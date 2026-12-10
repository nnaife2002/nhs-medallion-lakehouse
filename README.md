# NHS GP Appointments — Medallion Lakehouse

An end-to-end medallion lakehouse built on **real NHS England open data**: every
GP appointment in England for October 2026, ingested through **bronze → silver → gold**
with PySpark and Delta Lake, modelled with dbt, and designed to port 1:1 onto
Databricks with Unity Catalog.

> A personal portfolio project by **Ike Emodi, Senior Data Engineer**.
> Built to show how I design and run a production-shaped data platform —
> ingestion, validation, modelling, testing and CI — on real public data.

## What it answers

- How many GP appointments happened, and where? (by practice, ICB and region)
- How are patients being seen — face-to-face, telephone, video, home visit?
- Who is seeing them — GPs or other practice staff?
- How long do patients wait, and how many appointments are missed (DNA)?

## Source data

| | |
|---|---|
| **Dataset** | Appointments in General Practice, October 2026 release |
| **Publisher** | NHS England (NHS Digital) |
| **URL** | <https://files.digital.nhs.uk/83/F0D40D/Practice_Level_Crosstab_Oct_26.zip> |
| **Licence** | Open Government Licence v3.0 |
| **Grain** | One row per practice / month / HCP type / contact mode / national category / waiting-time band / appointment status |
| **Rows** | 1,089,899 (plus a 6,108-row practice mapping file) |

The raw files are downloaded at run time, not committed — see
`scripts/download_data.py`. A small committed sample (`data/sample/`, 2,180 rows)
lets the tests and a quick run work without the download.

## Architecture

```mermaid
flowchart LR
    NHS[NHS England\nGP appointments CSV\n+ practice mapping] --> DL[scripts/download_data.py]
    DL --> BR[bronze\nDelta Lake\nraw, as published\n+ ingestion metadata]
    BR --> SV[silver\nDelta Lake\ntyped, cleaned,\ndeduplicated]
    SV --> Q[quarantine\nDelta Lake\nfailed validation\n+ reason codes]
    SV --> EX[Parquet exports]
    EX --> DBT[dbt gold\nstaging + marts\n+ tests]
    DBT --> GOLD[gold marts\nCSV exports\n+ DuckDB]
    GOLD --> PBI[Power BI\nsee docs/power-bi-guide.md]
```

```mermaid
flowchart TB
    subgraph gold [Gold layer — dbt]
        STG[stg_appointments\nstg_practices] --> DIM[dim_practice]
        STG --> FCT[fct_appointments]
        FCT --> M1[mart_monthly_icb]
        FCT --> M2[mart_mode_share]
        FCT --> M3[mart_hcp_mix]
        FCT --> M4[mart_attendance]
    end
```

**Layers**

- **Bronze** (`data/warehouse/bronze_*`, Delta): the published CSVs exactly as
  released, plus `load_id`, `source_file` and `ingested_at` columns. No
  transformation, no rows dropped.
- **Silver** (`data/warehouse/silver_*`, Delta): typed columns
  (`appointment_month` as a date, counts as integers), trimmed strings,
  normalised double spaces in waiting-time bands, deduplication on the full
  natural key, and data-quality expectations. Rows that fail an expectation
  (null practice code, negative count, unparseable month) go to
  `quarantine_appointments` with a reason code instead of being silently
  dropped.
- **Gold** (dbt, DuckDB locally): `dim_practice`, `fct_appointments`, and four
  marts — monthly appointments by ICB, contact-mode share, HCP mix, and
  attendance by waiting-time band — with `not_null`, `unique`,
  `accepted_values` and `relationships` tests plus custom singular tests
  (counts non-negative, rates within 0–100, mart totals positive). The gold
  marts are exported as CSVs in `data/exports/gold/`.

**Unity Catalog / Databricks porting:** `docs/unity-catalog.md` maps every local
Delta path to a `nhs_analytics.<bronze|silver|gold>` table, and
`databricks/databricks.yml` is a Databricks Asset Bundle that runs the same
pipeline as a job in a real workspace (the dbt task needs its sources
re-pointed at the Unity Catalog silver tables — the mapping is in the doc).

## Stack

| Component | Version |
|---|---|
| Python | 3.12 |
| Java (Spark) | 17 |
| PySpark | 3.5.3 |
| Delta Lake (delta-spark) | 3.2.0 |
| dbt-core / dbt-duckdb | 1.12.8 / 1.9.1 |
| DuckDB | 2.0.1 |
| pytest | 8.3.4 |
| CI | GitHub Actions (`.github/workflows/ci.yml`) |

No Databricks workspace, cloud account or credentials are needed to run this
locally. There are no secrets anywhere in the repo.

## Run it from a clean clone

```bash
git clone https://github.com/<your-username>/nhs-medallion-lakehouse.git
cd nhs-medallion-lakehouse

python3.12 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# Java 17 is required for Spark. If JAVA_HOME is unset, the runner looks in
# ~/.local/jdk17, /usr/lib/jvm/java-17-openjdk* and /opt/jdk17.
# Delta Lake jars are fetched from Maven Central (they are not on PyPI):
python scripts/fetch_delta_jars.py

# Download the real October 2026 release (~40 MB zip)
python scripts/download_data.py

# Full run: bronze -> silver -> dbt gold -> CSV exports
python run_pipeline.py
```

Or use the Makefile: `make download`, `make run`, `make test`, `make dbt`.

**Quick run without the download** — the committed sample (2,180 rows):

```bash
python run_pipeline.py --sample --skip-dbt   # bronze + silver only, ~3 minutes
```

The full run takes about 8 minutes on a 2-CPU VM (Spark startup dominates);
the sample run takes about 3 minutes. Run outputs and row counts are written
to `data/warehouse/manifest.json` on every run.

## Tests

```bash
python -m pytest -q
```

10 tests: 9 unit tests for the silver transformations (typing, dedup,
quarantine rules, mapping join) plus 1 end-to-end integration test that runs
the sample pipeline and a full `dbt build`. The dbt project itself carries 27
checks (models + generic and singular tests).

CI runs the same suite on every push and pull request, then runs the full
pipeline on the real data and uploads the gold marts as an artifact.

## Sample results — full run, 10 December 2026

Source: Appointments in General Practice, October 2026. Run time 474.9 s.

| Measure | Value |
|---|---|
| Source rows | 1,089,899 |
| Practices | 6,108 |
| ICBs | 36 |
| **Total appointments** | **38,868,945** |
| Silver rows after cleaning | 1,089,899 |
| Rows quarantined | 0 |
| Duplicates removed | 0 |
| Attended | 34,259,324 (88.1%) |
| Did not attend (DNA) | 1,918,479 (4.94%) |
| Same-day appointments | 15,462,218 (39.78%) |

**Top 5 ICBs by appointments**

| ICB | Appointments | DNA rate | Same-day rate |
|---|---|---|---|
| NHS West and North London | 2,479,163 | 5.49% | 45.57% |
| NHS Central East | 2,194,800 | 4.00% | 41.44% |
| NHS North East and North Cumbria | 2,151,574 | 4.45% | 36.89% |
| NHS Surrey and Sussex | 1,966,149 | 4.34% | 39.63% |
| NHS West Yorkshire | 1,817,343 | 3.84% | 41.91% |

**How patients were seen**

| Contact mode | Appointments | Share |
|---|---|---|
| Face-to-Face | 25,227,401 | 64.9% |
| Telephone | 8,012,217 | 20.6% |
| Video Conference / Online | 4,187,622 | 10.8% |
| Unknown | 961,189 | 2.5% |
| Home Visit | 480,516 | 1.2% |

**Who saw them**

| HCP type | Appointments | Share |
|---|---|---|
| Other Practice staff | 21,765,740 | 56.0% |
| GP | 16,138,275 | 41.5% |
| Unknown | 964,930 | 2.5% |

**Waiting time** — Same Day 15,462,218; 2–7 Days 6,203,112; 8–14 Days
4,809,107; More than 28 Days 4,037,569; 15–21 Days 3,172,846; 1 Day 2,674,397;
22–28 Days 2,480,511; Unknown / Data Issue 29,185.

The full gold marts from this run are in `data/sample-outputs/` (the four
marts in full, plus 1,000-row and 500-row excerpts of the fact table and
practice dimension — the full fact export is 134 MB and is not committed).

## Project layout

```text
.
├── run_pipeline.py            # end-to-end runner (bronze -> silver -> dbt -> CSVs)
├── src/lakehouse/             # pipeline code: config, spark, bronze, silver, export
├── scripts/
│   ├── download_data.py       # fetch the NHS England release
│   ├── fetch_delta_jars.py    # fetch Delta Lake jars from Maven Central
│   └── make_sample.py         # regenerate the committed sample
├── dbt/                       # gold layer: staging + marts, schema tests, singular tests
│   ├── models/staging/        # stg_appointments, stg_practices
│   ├── models/marts/          # dim_practice, fct_appointments, 4 marts
│   └── profiles.yml           # duckdb (dev) + spark/Databricks template
├── databricks/databricks.yml  # Databricks Asset Bundle for a real workspace
├── docs/
│   ├── unity-catalog.md       # catalog/schema design + porting guide
│   └── power-bi-guide.md      # dashboard build guide + suggested measures
├── data/
│   ├── sample/                # committed sample input (2,180 rows)
│   └── sample-outputs/        # gold marts from the verified full run
├── tests/                     # pytest: unit + end-to-end integration
└── .github/workflows/ci.yml   # tests + full pipeline on real data
```

## Design notes

- **Quarantine, don't drop.** Silver validation failures land in a quarantine
  table with a reason code, so data quality is auditable instead of invisible.
- **Deterministic grain.** Every layer documents its grain; the fact table is
  keyed to `dim_practice` and the dbt `relationships` test enforces it.
- **Local-first, workspace-ready.** Delta Lake runs locally via delta-spark;
  the same code and the same dbt models deploy to Databricks through the Asset
  Bundle, with Unity Catalog as the target.
- **Honest scope.** This is a portfolio project on one month of published
  open data. It is not a production NHS system, and the October 2026 release
  is a snapshot — a new monthly release is a fresh `make download && make run`.

## Licence

MIT — see [LICENSE](LICENSE).
