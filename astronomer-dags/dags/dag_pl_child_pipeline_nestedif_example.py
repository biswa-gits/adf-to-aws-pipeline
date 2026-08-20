"""Airflow DAG - Converted from: PL_Child-Pipeline-NestedIf-example"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator

default_args = {"owner": "data-engineering", "retries": 1, "retry_delay": timedelta(minutes=5)}

with DAG(dag_id="pl_child_pipeline_nestedif_example", default_args=default_args, start_date=datetime(2024, 1, 1), schedule_interval=None, catchup=False, tags=["adf-migrated"]) as dag:
    get_count = PythonOperator(task_id="get_customer_count", python_callable=lambda **ctx: ctx["ti"].xcom_push(key="result", value={}))
    check = BranchPythonOperator(task_id="if_condition1", python_callable=lambda: "if_condition1_true")
    get_count >> check
