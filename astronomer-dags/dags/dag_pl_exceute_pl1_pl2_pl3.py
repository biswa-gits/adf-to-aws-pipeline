"""Airflow DAG - Converted from: PL_Exceute_PL1_PL2_PL3"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

default_args = {"owner": "data-engineering", "retries": 1, "retry_delay": timedelta(minutes=5)}

with DAG(dag_id="pl_exceute_pl1_pl2_pl3", default_args=default_args, start_date=datetime(2024, 1, 1), schedule_interval=None, catchup=False, tags=["adf-migrated"]) as dag:
    t1 = TriggerDagRunOperator(task_id="execute_pl1", trigger_dag_id="pl_1_customer", wait_for_completion=True)
    t2 = TriggerDagRunOperator(task_id="execute_pl2", trigger_dag_id="pl_2_product", wait_for_completion=True)
    t3 = TriggerDagRunOperator(task_id="execute_pl3", trigger_dag_id="pl_3_address", wait_for_completion=True)
    t1 >> t2 >> t3
