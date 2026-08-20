"""Airflow DAG - Converted from: PL_Lookup_and_Foreach_Example"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.utils.task_group import TaskGroup

default_args = {"owner": "data-engineering", "retries": 1, "retry_delay": timedelta(minutes=5)}

with DAG(dag_id="pl_lookup_and_foreach_example", default_args=default_args, start_date=datetime(2024, 1, 1), schedule_interval=None, catchup=False, tags=["adf-migrated"]) as dag:
    lookup = PythonOperator(task_id="get_table_list", python_callable=lambda **ctx: ctx["ti"].xcom_push(key="result", value={}))
    with TaskGroup(group_id="foreach_table") as foreach:
        for item in ['Customer', 'Product', 'Address']:
            GlueJobOperator(task_id=f"copy_{item}", job_name=f"copy_{item}_job", script_args={"--TABLE_NAME": item}, aws_conn_id="aws_default")
    lookup >> foreach
