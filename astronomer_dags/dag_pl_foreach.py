"""
Astronomer Airflow DAG
Converted from: ADF Pipeline - PL_ForEach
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
    dag_id="pl_foreach",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["adf-migrated"],
) as dag:

    # --- ForEach: ForEach1 ---
    items_list = ['Customer', 'Product', 'ProductDescription', 'Address', 'CustomerAddress']

    with TaskGroup(group_id="foreach1") as foreach1_group:
        for item in items_list:
            GlueJobOperator(
                task_id=f"copy_data1_{item}",
                job_name=f"copy_{item}_job",
                script_args={"--SOURCE_PATH": f"s3://YOUR_BUCKET/raw/{item}/", "--SINK_PATH": f"s3://YOUR_BUCKET/curated/{item}/"},
                aws_conn_id="aws_default",
            )

    # --- Dependencies ---
