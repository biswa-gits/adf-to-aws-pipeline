"""Airflow DAG - Converted from: PL_NestedIf"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

default_args = {"owner": "data-engineering", "retries": 1, "retry_delay": timedelta(minutes=5)}

with DAG(dag_id="pl_nestedif", default_args=default_args, start_date=datetime(2024, 1, 1), schedule_interval=None, catchup=False, tags=["adf-migrated"]) as dag:
    get_count = PythonOperator(task_id="get_product_count", python_callable=lambda **ctx: ctx["ti"].xcom_push(key="result", value={}))
    check = BranchPythonOperator(task_id="if_condition1", python_callable=lambda: "execute_child")
    execute_child = TriggerDagRunOperator(task_id="execute_child", trigger_dag_id="pl_child_pipeline_nestedif", wait_for_completion=True)
    get_count >> check >> execute_child
