# Unity Catalog design

This project runs locally on Delta Lake, but it is designed to map 1:1
onto Unity Catalog in a Databricks workspace. No workspace is needed to
run it here; this document is the porting guide.

## Catalog and schemas

| Catalog | Schema | Contents |
|---|---|---|
| `nhs_analytics` | `bronze` | Raw data exactly as published, plus ingestion metadata |
| `nhs_analytics` | `silver` | Cleaned, validated, deduplicated data |
| `nhs_analytics` | `gold` | dbt marts and the practice dimension (the semantic layer) |

## Tables

| Local Delta path | Unity Catalog table | Grain |
|---|---|---|
| `data/warehouse/bronze_appointments` | `nhs_analytics.bronze.appointments` | One row per published crosstab row |
| `data/warehouse/bronze_practices` | `nhs_analytics.bronze.practices` | One row per practice in the mapping file |
| `data/warehouse/silver_appointments` | `nhs_analytics.silver.appointments` | One row per practice / month / HCP type / mode / category / time band / status |
| `data/warehouse/silver_practices` | `nhs_analytics.silver.practices` | One row per practice |
| `data/warehouse/quarantine_appointments` | `nhs_analytics.silver.quarantine_appointments` | Rows that failed silver validation, with reason codes |
| dbt `dim_practice` | `nhs_analytics.gold.dim_practice` | One row per practice |
| dbt `fct_appointments` | `nhs_analytics.gold.fct_appointments` | Same grain as silver appointments, keyed to `dim_practice` |
| dbt `mart_monthly_icb` | `nhs_analytics.gold.mart_monthly_icb` | One row per month / ICB |
| dbt `mart_mode_share` | `nhs_analytics.gold.mart_mode_share` | One row per month / region / contact mode |
| dbt `mart_hcp_mix` | `nhs_analytics.gold.mart_hcp_mix` | One row per month / region / HCP type |
| dbt `mart_attendance` | `nhs_analytics.gold.mart_attendance` | One row per month / region / waiting-time band |

## Governance notes

* **No patient-identifiable data.** The source is aggregate appointment
  counts published by NHS England under the Open Government Licence.
  There is nothing to pseudonymise and no DPIA trigger in this dataset.
* **Access model (recommended):** engineers write to `bronze` and
  `silver`; analysts and Power BI read `gold` only. The quarantine table
  is visible to engineers so bad rows can be investigated, not hidden.
* **Lineage:** every bronze row carries `_source_file` and `_load_id`,
  so any silver or gold figure can be traced back to the published file.
  On Databricks, Unity Catalog lineage covers the Spark and dbt steps.
* **Retention:** monthly releases supersede each other; keep one
  `load_id` per release and drop older bronze partitions when a new
  release lands, or keep history and partition by `appointment_month`.

## Pointing dbt at Unity Catalog

Locally, the dbt sources read the Parquet exports in `data/exports/`
(see `dbt/models/staging/sources.yml`). In a workspace, replace each
`external_location` with the catalog table:

```yaml
sources:
  - name: silver
    database: nhs_analytics
    schema: silver
    tables:
      - name: appointments
      - name: practices
```

and run with the `databricks` target in `dbt/profiles.yml`
(`DATABRICKS_HOST` and `DATABRICKS_TOKEN` set). The models themselves
are engine-agnostic SQL and do not change.
