"""
Astronomer Airflow DAG
Converted from: ADF Pipeline - PL_Ingestion_Product_To_JSON_copy1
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
    dag_id="pl_ingestion_product_to_json_copy1",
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

    # --- IfCondition: Check count ---
    check_count = BranchPythonOperator(
        task_id="check_count",
        python_callable=lambda: "copy_product",  # TODO: implement condition
    )

    # --- Copy: Copy Product ---
    copy_product = GlueJobOperator(
        task_id="copy_product",
        job_name="copy_product_to_json_glue_job",
        script_args={"--SOURCE_PATH": "s3://YOUR_BUCKET/source/", "--SINK_PATH": "s3://YOUR_BUCKET/target/product.json"},
        aws_conn_id="aws_default",
    )

    # --- Dependencies ---
    get_product_count >> check_count
    check_count >> copy_product
