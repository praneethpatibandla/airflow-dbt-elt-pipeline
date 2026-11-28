"""Extract and load code for the weather ELT pipeline.

The package holds the plain Python parts of the pipeline (API client,
extractor, loader). Airflow DAGs in `dags/` import from here, so the logic
can be unit tested without starting Airflow.
"""

__version__ = "0.1.0"
