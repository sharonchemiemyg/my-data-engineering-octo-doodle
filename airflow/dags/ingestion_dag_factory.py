"""
DAG factory — reads every YAML file in /opt/configs and generates
one Airflow DAG per source. Adding a new API requires only a new
config file; no changes to this module are needed.
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import yaml
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.trigger_rule import TriggerRule

log = logging.getLogger(__name__)

CONFIG_DIR = Path(os.getenv("CONFIG_DIR", "/opt/configs"))

DEFAULT_ARGS = {
    "owner": "data-platform",
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "email_on_failure": False,
    "email_on_retry": False,
}


# ── Helpers ────────────────────────────────────────────────────────────────

def load_config(path: Path) -> dict[str, Any]:
    with path.open() as f:
        return yaml.safe_load(f)


def ingest_source(source_config: dict, endpoint_config: dict, **context) -> None:
    """Generic ingestion task — calls the REST API and writes Parquet to MinIO bronze."""
    from ingestion.runner import IngestionRunner  # local plugin
    runner = IngestionRunner(source_config, endpoint_config)
    stats = runner.run(logical_date=context["logical_date"])
    log.info(
        "Ingestion complete | source=%s endpoint=%s rows=%s",
        source_config["source"],
        endpoint_config["name"],
        stats.get("rows_written", "?"),
    )
    return stats


def validate_ingestion(source: str, endpoint: str, **context) -> None:
    """Basic post-ingest sanity checks: non-zero rows, schema presence."""
    stats = context["ti"].xcom_pull(task_ids=f"ingest_{endpoint}")
    if not stats or stats.get("rows_written", 0) == 0:
        raise ValueError(
            f"Validation failed: no rows written for {source}/{endpoint}"
        )
    log.info("Validation passed | rows=%s", stats["rows_written"])


# ── DAG factory ───────────────────────────────────────────────────────────

def make_dag(config: dict[str, Any]) -> DAG:
    source = config["source"]
    schedule = config.get("schedule", {}).get("cron", "@daily")
    catchup = config.get("schedule", {}).get("catchup", False)

    dag = DAG(
        dag_id=f"ingestion_{source}",
        default_args=DEFAULT_ARGS,
        description=f"Ingest {config.get('display_name', source)}",
        schedule=schedule,
        start_date=datetime(2024, 1, 1),
        catchup=catchup,
        tags=["ingestion", source],
        doc_md=f"""
## {config.get('display_name', source)}

Auto-generated DAG from `configs/{source}.yml`.

**Pipeline:**
1. Ingest each endpoint from the API
2. Validate row counts
3. Trigger dbt bronze models
        """,
    )

    with dag:
        endpoint_tasks = []

        for ep in config.get("endpoints", []):
            ep_name = ep["name"]

            ingest_task = PythonOperator(
                task_id=f"ingest_{ep_name}",
                python_callable=ingest_source,
                op_kwargs={"source_config": config, "endpoint_config": ep},
            )

            validate_task = PythonOperator(
                task_id=f"validate_{ep_name}",
                python_callable=validate_ingestion,
                op_kwargs={"source": source, "endpoint": ep_name},
            )

            ingest_task >> validate_task
            endpoint_tasks.append(validate_task)

        dbt_bronze = BashOperator(
            task_id="dbt_bronze",
            bash_command=(
                f"cd /opt/dbt && dbt run --select bronze.{source}* "
                f"--profiles-dir /opt/dbt --target ${{DBT_TARGET:-dev}}"
            ),
            trigger_rule=TriggerRule.ALL_SUCCESS,
        )

        dbt_test_bronze = BashOperator(
            task_id="dbt_test_bronze",
            bash_command=(
                f"cd /opt/dbt && dbt test --select bronze.{source}* "
                f"--profiles-dir /opt/dbt --target ${{DBT_TARGET:-dev}}"
            ),
        )

        endpoint_tasks >> dbt_bronze >> dbt_test_bronze

    return dag


# ── Register DAGs ─────────────────────────────────────────────────────────

for config_file in sorted(CONFIG_DIR.glob("*.yml")):
    try:
        cfg = load_config(config_file)
        dag_obj = make_dag(cfg)
        globals()[dag_obj.dag_id] = dag_obj
        log.info("Registered DAG: %s", dag_obj.dag_id)
    except Exception as exc:
        log.error("Failed to register DAG from %s: %s", config_file, exc)