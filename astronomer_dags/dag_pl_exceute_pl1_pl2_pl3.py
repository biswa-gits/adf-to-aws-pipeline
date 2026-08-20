"""
Astronomer Airflow DAG
Converted from: ADF Pipeline - PL_Exceute_PL1_PL2_PL3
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
    dag_id="pl_exceute_pl1_pl2_pl3",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["adf-migrated"],
) as dag:

    # --- ExecutePipeline: Execute Pipeline1 -> PL_1_Customer ---
    execute_pipeline1 = TriggerDagRunOperator(
        task_id="execute_pipeline1",
        trigger_dag_id="pl_1_customer",
        wait_for_completion=True,
    )

    # --- ExecutePipeline: Execute Pipeline1_copy1 -> PL_2_Product ---
    execute_pipeline1_copy1 = TriggerDagRunOperator(
        task_id="execute_pipeline1_copy1",
        trigger_dag_id="pl_2_product",
        wait_for_completion=True,
    )

    # --- ExecutePipeline: Execute Pipeline1_copy1_copy1 -> PL_3_Address ---
    execute_pipeline1_copy1_copy1 = TriggerDagRunOperator(
        task_id="execute_pipeline1_copy1_copy1",
        trigger_dag_id="pl_3_address",
        wait_for_completion=True,
    )

    # --- Dependencies ---
    execute_pipeline1 >> execute_pipeline1_copy1
    execute_pipeline1_copy1 >> execute_pipeline1_copy1_copy1
