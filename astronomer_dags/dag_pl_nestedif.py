"""
Astronomer Airflow DAG
Converted from: ADF Pipeline - PL_NestedIf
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
    dag_id="pl_nestedif",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["adf-migrated"],
) as dag:

    # --- Lookup: Get Product Count ---
    get_product_count = PythonOperator(
        task_id="get_product_count",
        python_callable=lambda **ctx: ctx["ti"].xcom_push(key="result", value={}),
    )

    # --- IfCondition: If Condition1 ---
    if_condition1 = BranchPythonOperator(
        task_id="if_condition1",
        python_callable=lambda: "if_condition1_true",  # TODO: implement condition
    )

    # --- ExecutePipeline: Execute Child -> PL_Child_Pipeline_NestedIf ---
    execute_child = TriggerDagRunOperator(
        task_id="execute_child",
        trigger_dag_id="pl_child_pipeline_nestedif",
        wait_for_completion=True,
    )

    # --- Dependencies ---
    get_product_count >> if_condition1
    if_condition1 >> execute_child
