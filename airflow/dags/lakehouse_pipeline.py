"""Hourly lakehouse batch layer.

    quality_gate (Great Expectations on silver)
        -> build_gold_aggregates
        -> refresh_dim_customer (SCD2)

RUN_MODE=local  runs each step as a local Spark job (docker compose).
RUN_MODE=aws    submits the same entrypoints to EMR Serverless.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

RUN_MODE = os.getenv("RUN_MODE", "local")

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "sla": timedelta(minutes=45),
}

STEPS = {
    "quality_gate": "lakehouse.quality.checks",
    "build_gold_aggregates": "lakehouse.jobs.gold_batch",
    "refresh_dim_customer": "lakehouse.jobs.customer_dim_scd2",
}

with DAG(
    dag_id="lakehouse_batch_layer",
    description="Silver quality gate, gold aggregates and SCD2 customer dimension",
    start_date=datetime(2026, 1, 1),
    schedule="@hourly",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["lakehouse", "delta", "gold"],
) as dag:
    tasks = {}

    if RUN_MODE == "aws":
        from airflow.providers.amazon.aws.operators.emr import EmrServerlessStartJobOperator

        app_id = os.environ["EMR_SERVERLESS_APP_ID"]
        role_arn = os.environ["EMR_JOB_ROLE_ARN"]
        code_uri = os.environ["CODE_S3_URI"]  # s3://bucket/code/

        for task_id, module in STEPS.items():
            tasks[task_id] = EmrServerlessStartJobOperator(
                task_id=task_id,
                application_id=app_id,
                execution_role_arn=role_arn,
                job_driver={
                    "sparkSubmit": {
                        "entryPoint": f"{code_uri}entrypoint.py",
                        "entryPointArguments": [module],
                        "sparkSubmitParameters": (
                            f"--py-files {code_uri}lakehouse.zip "
                            "--conf spark.jars.packages=io.delta:delta-spark_2.12:3.2.1"
                        ),
                    }
                },
                configuration_overrides={
                    "monitoringConfiguration": {"s3MonitoringConfiguration": {"logUri": f"{code_uri}logs/"}}
                },
            )
    else:
        for task_id, module in STEPS.items():
            tasks[task_id] = BashOperator(task_id=task_id, bash_command=f"python -m {module}")

    tasks["quality_gate"] >> tasks["build_gold_aggregates"] >> tasks["refresh_dim_customer"]
