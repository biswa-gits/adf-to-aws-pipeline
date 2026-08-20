"""
Astronomer Airflow DAG
Converted from: ADF Pipeline - PL_Ingestion_Product_Addres_To_JSON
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
    dag_id="pl_ingestion_product_addres_to_json",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["adf-migrated"],
) as dag:

    # --- Lookup: ACT_Get_Product_Count ---
    act_get_product_count = PythonOperator(
        task_id="act_get_product_count",
        python_callable=lambda **ctx: ctx["ti"].xcom_push(key="result", value={}),
    )

    # --- IfCondition: ACT_Check_Count ---
    act_check_count = BranchPythonOperator(
        task_id="act_check_count",
        python_callable=lambda: "act_check_count_true",  # TODO: implement condition
    )

    # --- ExecutePipeline: ACT_Exceute_Product_Address_Json_To_Child -> PL_Ingestion_Product_Addres_To_JSON_Child ---
    act_exceute_product_address_json_to_child = TriggerDagRunOperator(
        task_id="act_exceute_product_address_json_to_child",
        trigger_dag_id="pl_ingestion_product_addres_to_json_child",
        wait_for_completion=True,
    )

    # --- Dependencies ---
    act_get_product_count >> act_check_count
    act_check_count >> act_exceute_product_address_json_to_child
