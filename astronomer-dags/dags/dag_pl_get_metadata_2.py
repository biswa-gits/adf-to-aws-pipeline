"""Airflow DAG - Converted from: PL_Get_Metadata_2"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.utils.task_group import TaskGroup

default_args = {"owner": "data-engineering", "retries": 1, "retry_delay": timedelta(minutes=5)}

with DAG(dag_id="pl_get_metadata_2", default_args=default_args, start_date=datetime(2024, 1, 1), schedule_interval=None, catchup=False, tags=["adf-migrated"]) as dag:
    get_metadata = S3KeySensor(task_id="get_file_metadata", bucket_key="s3://YOUR_BUCKET/path/", aws_conn_id="aws_default", poke_interval=60)
    with TaskGroup(group_id="foreach_file") as foreach:
        for item in ['file1', 'file2', 'file3']:
            GlueJobOperator(task_id=f"copy_{item}", job_name=f"copy_{item}_job", script_args={"--SOURCE_PATH": f"s3://YOUR_BUCKET/raw/{item}/"}, aws_conn_id="aws_default")
    get_metadata >> foreach
