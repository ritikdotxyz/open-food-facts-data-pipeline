from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param

PROJECT_DIR = "/opt/project"

with DAG(
    dag_id="off_pipeline",
    description="Open Food Facts: ingest -> bronze -> silver (Spark) -> gold (dbt)",
   
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    params={
        "search_terms": Param(
            "chocolate",
            type="string",
            description="Comma-separated search terms, for example: chocolate, peanut butter",
        ),
        "pages": Param(3, type="integer", minimum=1, maximum=50, description="Result pages to fetch per term"),
        "page_size": Param(50, type="integer", minimum=1, maximum=100, description="Products per page"),
    },
    tags=["open-food-facts"],
    doc_md=__doc__,
) as dag:
    ingest_to_bronze = BashOperator(
        task_id="ingest_to_bronze",
        bash_command=f'cd {PROJECT_DIR} && "$PIPELINE_PYTHON" ingestion/off_ingest.py',
        env={
            "SEARCH_TERMS": "{{ params.search_terms }}",
            "PAGES": "{{ params.pages }}",
            "PAGE_SIZE": "{{ params.page_size }}",
        },
        append_env=True,
        execution_timeout=timedelta(hours=2),
    )

    bronze_to_silver = BashOperator(
        task_id="bronze_to_silver",
        bash_command=f'cd {PROJECT_DIR} && "$PIPELINE_PYTHON" transformation/bronze_to_silver.py',
        execution_timeout=timedelta(hours=1),
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f'cd {PROJECT_DIR}/dbt_off && "$DBT_BIN" deps && "$DBT_BIN" build',
        execution_timeout=timedelta(hours=1),
    )

    dbt_docs = BashOperator(
        task_id="dbt_docs",
        bash_command=f'cd {PROJECT_DIR}/dbt_off && "$DBT_BIN" docs generate',
        execution_timeout=timedelta(minutes=30),
    )

    ingest_to_bronze >> bronze_to_silver >> dbt_build >> dbt_docs