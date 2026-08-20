"""
Astronomer Airflow DAG
Converted from: ADF Pipeline - PL_Get_Metadata_2
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.task_group import TaskGroup

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": True,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="pl_get_metadata_2",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["adf-migrated"],
) as dag:

    # --- GetMetadata: Get file metadata ---
    get_file_metadata = S3KeySensor(
        task_id="get_file_metadata",
        bucket_key="s3://YOUR_BUCKET/path/",
        aws_conn_id="aws_default",
        poke_interval=60,
    )

    # --- ForEach: ForEach file ---
    items_list = ['file1', 'file2', 'file3']

    with TaskGroup(group_id="foreach_file") as foreach_file_group:
        for item in items_list:
            GlueJobOperator(
                task_id=f"copy_{item}",
                job_name=f"copy_{item}_job",
                script_args={"--SOURCE_PATH": f"s3://YOUR_BUCKET/raw/{item}/", "--SINK_PATH": f"s3://YOUR_BUCKET/curated/{item}/"},
                aws_conn_id="aws_default",
            )

    # --- Dependencies ---
    get_file_metadata >> foreach_file_group
