"""
Astronomer Airflow DAG
Converted from: ADF Pipeline - PL_Ingestion_Product_Addres_To_JSON_Child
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
    dag_id="pl_ingestion_product_addres_to_json_child",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["adf-migrated"],
) as dag:

    # --- Copy: Copy Product to JSON ---
    copy_product_to_json = GlueJobOperator(
        task_id="copy_product_to_json",
        job_name="copy_product_to_json_glue_job",
        script_args={"--SOURCE_PATH": "s3://YOUR_BUCKET/source/", "--SINK_PATH": "s3://YOUR_BUCKET/target/"},
        aws_conn_id="aws_default",
    )

    # --- Copy: Copy Address to JSON ---
    copy_address_to_json = GlueJobOperator(
        task_id="copy_address_to_json",
        job_name="copy_address_to_json_glue_job",
        script_args={"--SOURCE_PATH": "s3://YOUR_BUCKET/source/", "--SINK_PATH": "s3://YOUR_BUCKET/target/"},
        aws_conn_id="aws_default",
    )

    # --- Dependencies ---
    copy_product_to_json >> copy_address_to_json
