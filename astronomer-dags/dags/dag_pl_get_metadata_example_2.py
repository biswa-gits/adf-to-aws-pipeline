"""Airflow DAG - Converted from: PL_Get-Metadata-Example_2"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import BranchPythonOperator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator

default_args = {"owner": "data-engineering", "retries": 1, "retry_delay": timedelta(minutes=5)}

with DAG(dag_id="pl_get_metadata_example_2", default_args=default_args, start_date=datetime(2024, 1, 1), schedule_interval=None, catchup=False, tags=["adf-migrated"]) as dag:
    get_info = S3KeySensor(task_id="get_file_info", bucket_key="s3://YOUR_BUCKET/path/", aws_conn_id="aws_default", poke_interval=60)
    check = BranchPythonOperator(task_id="check_file_exists", python_callable=lambda: "copy_if_exists")
    copy_if_exists = GlueJobOperator(task_id="copy_if_exists", job_name="copy_if_exists_job", script_args={"--SOURCE_PATH": "s3://YOUR_BUCKET/source/"}, aws_conn_id="aws_default")
    get_info >> check >> copy_if_exists
