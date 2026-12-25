"""Airflow controls ordering. The Windows bridge executes only named pilot steps."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
from time import monotonic, sleep
import logging

from airflow import DAG
from airflow.operators.python import PythonOperator


def request(stage, **context):
    run = context["run_id"]
    if not run.startswith("pilot_") or not run[6:].isalnum():
        raise ValueError("Use scripts/phase5.ps1 run to start the local bridge")
    ticket = Path("/tmp") / run / f"{stage}_{context['ti'].try_number}"
    ticket.parent.mkdir(exist_ok=True)
    ticket.touch()
    logging.info("Requested %s", stage)
    end = monotonic()+3600
    while monotonic() < end:
        if ticket.with_suffix(".ok").exists():
            return stage
        if ticket.with_suffix(".error").exists():
            raise RuntimeError(f"{stage} failed. See data/phase5/{run} on the host")
        sleep(4)
    raise TimeoutError(stage)


with DAG("rainpulse", schedule=None, start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
         catchup=False, max_active_runs=1, default_args=dict(retries=1, retry_delay=timedelta(seconds=30),
                                                           execution_timeout=timedelta(minutes=61))) as dag:
    previous = None
    for step in ("availability", "extract", "bronze", "quality_silver_gold_cube",
                 "features_training_predictions", "publish", "metadata"):
        task = PythonOperator(task_id=step, python_callable=request, op_kwargs={"stage": step})
        if previous:
            previous >> task
        previous = task
