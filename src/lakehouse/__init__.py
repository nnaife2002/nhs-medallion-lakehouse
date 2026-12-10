"""NHS GP appointments medallion lakehouse.

Bronze -> Silver (PySpark + Delta Lake) -> Gold (dbt models).
"""

__all__ = ["config", "spark", "bronze", "silver", "export", "pipeline"]
