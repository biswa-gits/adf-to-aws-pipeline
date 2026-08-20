"""Airflow DAG - Converted from: PL_Get_Metadata"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import BranchPythonOperator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator

default_args = {"owner": "data-engineering", "retries": 1, "retry_delay": timedelta(minutes=5)}

with DAG(dag_id="pl_get_metadata", default_args=default_args, start_date=datetime(2024, 1, 1), schedule_interval=None, catchup=False, tags=["adf-migrated"]) as dag:
    get_metadata = S3KeySensor(task_id="get_metadata1", bucket_key="s3://YOUR_BUCKET/path/", aws_conn_id="aws_default", poke_interval=60)
    branch = BranchPythonOperator(task_id="if_condition1", python_callable=lambda: "copy_data")
    copy_data = GlueJobOperator(task_id="copy_data", job_name="copy_data_job", script_args={"--SOURCE_PATH": "s3://YOUR_BUCKET/source/"}, aws_conn_id="aws_default")
    get_metadata >> branch >> copy_data
