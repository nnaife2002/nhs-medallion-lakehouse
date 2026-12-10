.PHONY: download run test dbt clean

# Download the source data (NHS England GP appointments, Oct 2026 release)
download:
	python scripts/download_data.py

# Full pipeline: bronze -> silver -> dbt gold -> CSV exports
run:
	python run_pipeline.py

# Unit + integration tests (uses the committed sample data)
test:
	python -m pytest -q

# dbt only (requires a prior pipeline run for the silver export)
dbt:
	cd dbt && dbt build --profiles-dir . --project-dir .

clean:
	rm -rf data/warehouse data/exports dbt/gold.duckdb dbt/logs dbt/target .spark-tmp
