# Power BI dashboard guide

The pipeline exports the gold marts as CSVs in `data/exports/gold/`
(one file per mart). They are small, clean aggregates — no modelling
work is needed in Power BI beyond the measures below.

## Load the data

1. Power BI Desktop → **Get data → Text/CSV**, and load all six files
   from `data/exports/gold/`.
2. Join the marts to `dim_practice` on `practice_key` where needed
   (`mart_monthly_icb` already carries `icb_name` and `region_name`).
3. Mark `appointment_month` as a date column. The data covers
   October 2026 in this release; a new monthly release just replaces
   the CSVs.

## Suggested pages

### 1. Overview — how much GP activity, and how is it accessed?
* **KPI cards:** total appointments, attended, DNA rate %, same-day %.
* **Bar chart:** total appointments by ICB (`mart_monthly_icb`).
* **Donut:** appointments by contact mode (`mart_mode_share`).
* **Line/bar:** appointments by waiting-time band (`mart_attendance`).

### 2. Access — how quickly are patients seen?
* **Stacked bar:** appointments by waiting-time band and region
  (`mart_attendance`), with DNA rate as a tooltip.
* **Table:** DNA rate by waiting-time band — the story in this data is
  that longer waits correlate with higher DNA rates.

### 3. Workforce — who is delivering the appointments?
* **Donut:** appointments by HCP type (`mart_hcp_mix`).
* **Bar:** GP share of appointments by region.

## DAX measures

```dax
Total appointments = SUM(mart_monthly_icb[total_appointments])

DNA rate % =
DIVIDE (
    SUM ( mart_monthly_icb[dna_appointments] ),
    SUM ( mart_monthly_icb[total_appointments] )
)

Same-day rate % =
DIVIDE (
    SUM ( mart_monthly_icb[same_day_appointments] ),
    SUM ( mart_monthly_icb[total_appointments] )
)

GP share % =
DIVIDE (
    CALCULATE (
        SUM ( mart_hcp_mix[appointments] ),
        mart_hcp_mix[hcp_type] = "GP"
    ),
    SUM ( mart_hcp_mix[appointments] )
)
```

## Refresh

The CSVs are a snapshot of one monthly release. When a new release of
*Appointments in General Practice* is published, re-run the pipeline
(`python run_pipeline.py`) and refresh the dataset in the Power BI
service, or point Power BI at the gold Delta tables through the
Databricks connector for a live connection.
