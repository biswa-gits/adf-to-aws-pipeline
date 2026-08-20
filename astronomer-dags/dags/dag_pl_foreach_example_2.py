"""Airflow DAG - Converted from: PL_Foreach_Example_2"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator

default_args = {"owner": "data-engineering", "retries": 1, "retry_delay": timedelta(minutes=5)}

with DAG(dag_id="pl_foreach_example_2", default_args=default_args, start_date=datetime(2024, 1, 1), schedule_interval=None, catchup=False, tags=["adf-migrated"]) as dag:
    lookup = PythonOperator(task_id="act_lookup_table", python_callable=lambda **ctx: ctx["ti"].xcom_push(key="result", value={}))
    check = BranchPythonOperator(task_id="if_condition1", python_callable=lambda: "if_condition1_true")
    lookup >> check
