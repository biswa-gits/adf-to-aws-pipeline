"""Airflow DAG - Converted from: PL_ForEach"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.utils.task_group import TaskGroup

default_args = {"owner": "data-engineering", "retries": 1, "retry_delay": timedelta(minutes=5)}

with DAG(dag_id="pl_foreach", default_args=default_args, start_date=datetime(2024, 1, 1), schedule_interval=None, catchup=False, tags=["adf-migrated"]) as dag:
    items = ['Customer', 'Product', 'ProductDescription', 'Address', 'CustomerAddress']
    with TaskGroup(group_id="foreach1") as foreach1:
        for item in items:
            GlueJobOperator(task_id=f"copy_{item}", job_name=f"copy_{item}_job", script_args={"--SOURCE_PATH": f"s3://YOUR_BUCKET/raw/{item}/", "--SINK_PATH": f"s3://YOUR_BUCKET/curated/{item}/"}, aws_conn_id="aws_default")
