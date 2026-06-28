"""
dbt transformation DAG — runs Silver and Gold layers after ingestion.
Triggered daily after all ingestion DAGs complete, or manually.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

DEFAULT_ARGS = {
    "owner": "data-platform",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

DBT_CMD = "cd /opt/dbt && dbt {cmd} {selector} --profiles-dir /opt/dbt --target ${DBT_TARGET:-dev}"

with DAG(
    dag_id="dbt_transform",
    default_args=DEFAULT_ARGS,
    description="Run dbt Silver and Gold transformations",
    schedule="30 6 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["dbt", "transform"],
) as dag:

    source_freshness = BashOperator(
        task_id="source_freshness",
        bash_command="cd /opt/dbt && dbt source freshness --profiles-dir /opt/dbt",
    )

    run_silver = BashOperator(
        task_id="run_silver",
        bash_command=DBT_CMD.format(cmd="run", selector="--select silver"),
    )

    test_silver = BashOperator(
        task_id="test_silver",
        bash_command=DBT_CMD.format(cmd="test", selector="--select silver"),
    )

    run_dims = BashOperator(
        task_id="run_dimensions",
        bash_command=DBT_CMD.format(cmd="run", selector="--select gold.dim*"),
    )

    run_facts = BashOperator(
        task_id="run_facts",
        bash_command=DBT_CMD.format(cmd="run", selector="--select gold.fact*"),
    )

    test_gold = BashOperator(
        task_id="test_gold",
        bash_command=DBT_CMD.format(cmd="test", selector="--select gold"),
    )

    generate_docs = BashOperator(
        task_id="generate_docs",
        bash_command=DBT_CMD.format(cmd="docs generate", selector=""),
    )

    (
        source_freshness
        >> run_silver
        >> test_silver
        >> run_dims
        >> run_facts
        >> test_gold
        >> generate_docs
    )