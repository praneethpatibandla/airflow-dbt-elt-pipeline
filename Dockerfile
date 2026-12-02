# The Airflow image used by every Airflow service in docker-compose.yml:
# the official image plus dbt.
#
# dbt goes into its own virtual environment instead of Airflow's Python.
# Airflow pins hundreds of packages (with a constraints file), and dbt
# brings its own pins; installed side by side they can force each other to
# incompatible versions. In a separate venv neither can break the other,
# and the DAG runs dbt as a command (`dbt build`), not as a Python import.
FROM apache/airflow:3.0.6

USER root
COPY requirements-dbt.txt /tmp/requirements-dbt.txt
RUN python -m venv /opt/dbt-venv \
    && /opt/dbt-venv/bin/pip install --no-cache-dir -r /tmp/requirements-dbt.txt \
    && rm /tmp/requirements-dbt.txt \
    # The containers run as AIRFLOW_UID (any user id), so make the venv
    # readable and runnable by everyone.
    && chmod -R a+rX /opt/dbt-venv

# Appended (not prepended) to PATH: `dbt` is found, while `python` and
# `pip` still mean Airflow's own interpreter.
ENV PATH="${PATH}:/opt/dbt-venv/bin"

USER airflow
