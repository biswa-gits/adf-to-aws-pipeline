"""Airflow DAG - Converted from: PL_Lookup_Threshold_value_and_Copy"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator

default_args = {"owner": "data-engineering", "retries": 1, "retry_delay": timedelta(minutes=5)}

with DAG(dag_id="pl_lookup_threshold_value_and_copy", default_args=default_args, start_date=datetime(2024, 1, 1), schedule_interval=None, catchup=False, tags=["adf-migrated"]) as dag:
    get_threshold = PythonOperator(task_id="get_threshold", python_callable=lambda **ctx: ctx["ti"].xcom_push(key="threshold", value=100))
    get_count = PythonOperator(task_id="get_source_count", python_callable=lambda **ctx: ctx["ti"].xcom_push(key="count", value=200))
    check = BranchPythonOperator(task_id="check_threshold", python_callable=lambda: "copy_data")
    copy_data = GlueJobOperator(task_id="copy_data", job_name="copy_data_job", script_args={"--SOURCE_PATH": "s3://YOUR_BUCKET/source/", "--SINK_PATH": "s3://YOUR_BUCKET/target/"}, aws_conn_id="aws_default")
    get_threshold >> get_count >> check >> copy_data
