"""Airflow DAG - Converted from: PL_If_Example"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator

default_args = {"owner": "data-engineering", "retries": 1, "retry_delay": timedelta(minutes=5)}

with DAG(dag_id="pl_if_example", default_args=default_args, start_date=datetime(2024, 1, 1), schedule_interval=None, catchup=False, tags=["adf-migrated"]) as dag:
    get_count = PythonOperator(task_id="get_row_count", python_callable=lambda **ctx: ctx["ti"].xcom_push(key="result", value={}))
    check = BranchPythonOperator(task_id="check_count", python_callable=lambda: "copy_true_branch")
    copy_true = GlueJobOperator(task_id="copy_true_branch", job_name="copy_true_branch_job", script_args={"--SOURCE_PATH": "s3://YOUR_BUCKET/source/", "--SINK_PATH": "s3://YOUR_BUCKET/target/"}, aws_conn_id="aws_default")
    get_count >> check >> copy_true
