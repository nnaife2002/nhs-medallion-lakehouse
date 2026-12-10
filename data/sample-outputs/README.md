# Sample gold outputs

Gold-layer outputs from the full pipeline run on the real October 2026 data
(run 10 December 2026, `data/warehouse/manifest.json`).

- `mart_monthly_icb.csv` — full (36 rows: 1 month x 36 ICBs)
- `mart_mode_share.csv` — full (35 rows)
- `mart_hcp_mix.csv` — full (21 rows)
- `mart_attendance.csv` — full (56 rows)
- `fct_appointments_sample_1000.csv` — first 1,000 rows of the 1,089,899-row
  fact table (the full export is 134 MB and is not committed)
- `dim_practice_sample_500.csv` — first 500 rows of the 6,108-row practice
  dimension

The live gold tables are produced by `python run_pipeline.py` in
`data/exports/gold/`; they are git-ignored. Reproduce them with:

```bash
python scripts/download_data.py
python run_pipeline.py
```
