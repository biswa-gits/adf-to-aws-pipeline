"""
Astronomer Airflow DAG
Converted from: ADF Pipeline - PL_Lookup_and_Foreach_Example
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
    dag_id="pl_lookup_and_foreach_example",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=["adf-migrated"],
) as dag:

    # --- Lookup: Get table list ---
    get_table_list = PythonOperator(
        task_id="get_table_list",
        python_callable=lambda **ctx: ctx["ti"].xcom_push(key="result", value={}),
    )

    # --- ForEach: ForEach table ---
    items_list = ['Customer', 'Product', 'Address']

    with TaskGroup(group_id="foreach_table") as foreach_table_group:
        for item in items_list:
            GlueJobOperator(
                task_id=f"copy_{item}",
                job_name=f"copy_{item}_job",
                script_args={"--SOURCE_PATH": f"s3://YOUR_BUCKET/raw/{item}/", "--SINK_PATH": f"s3://YOUR_BUCKET/curated/{item}/"},
                aws_conn_id="aws_default",
            )

    # --- Dependencies ---
    get_table_list >> foreach_table_group
