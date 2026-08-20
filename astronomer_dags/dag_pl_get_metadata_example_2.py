"""
Astronomer Airflow DAG
Converted from: ADF Pipeline - PL_Get-Metadata-Example_2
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
    dag_id="pl_get_metadata_example_2",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["adf-migrated"],
) as dag:

    # --- GetMetadata: Get file info ---
    get_file_info = S3KeySensor(
        task_id="get_file_info",
        bucket_key="s3://YOUR_BUCKET/path/",
        aws_conn_id="aws_default",
        poke_interval=60,
    )

    # --- IfCondition: Check file exists ---
    check_file_exists = BranchPythonOperator(
        task_id="check_file_exists",
        python_callable=lambda: "copy_if_exists",  # TODO: implement condition
    )

    # --- Copy: copy_if_exists ---
    copy_if_exists = GlueJobOperator(
        task_id="copy_if_exists",
        job_name="copy_if_exists_glue_job",
        script_args={"--SOURCE_PATH": "s3://YOUR_BUCKET/source/", "--SINK_PATH": "s3://YOUR_BUCKET/target/"},
        aws_conn_id="aws_default",
    )

    # --- Dependencies ---
    get_file_info >> check_file_exists
    check_file_exists >> copy_if_exists
