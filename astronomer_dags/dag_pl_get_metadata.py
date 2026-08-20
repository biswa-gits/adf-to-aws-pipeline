"""
Astronomer Airflow DAG
Converted from: ADF Pipeline - PL_Get_Metadata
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
    dag_id="pl_get_metadata",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["adf-migrated"],
) as dag:

    # --- GetMetadata: Get Metadata1 ---
    get_metadata1 = S3KeySensor(
        task_id="get_metadata1",
        bucket_key="s3://YOUR_BUCKET/path/",
        aws_conn_id="aws_default",
        poke_interval=60,
    )

    # --- Copy: Copy data ---
    copy_data = GlueJobOperator(
        task_id="copy_data",
        job_name="copy_data_glue_job",
        script_args={"--SOURCE_PATH": "s3://YOUR_BUCKET/source/", "--SINK_PATH": "s3://YOUR_BUCKET/target/"},
        aws_conn_id="aws_default",
    )

    # --- IfCondition: If Condition1 ---
    if_condition1 = BranchPythonOperator(
        task_id="if_condition1",
        python_callable=lambda: "if_condition1_true",  # TODO: implement condition
    )

    # --- Dependencies ---
    get_metadata1 >> if_condition1
    if_condition1 >> copy_data
