"""Airflow DAG - Converted from: PL_Ingestion_Product_Addres_To_JSON_Child"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator

default_args = {"owner": "data-engineering", "retries": 1, "retry_delay": timedelta(minutes=5)}

with DAG(dag_id="pl_ingestion_product_addres_to_json_child", default_args=default_args, start_date=datetime(2024, 1, 1), schedule_interval=None, catchup=False, tags=["adf-migrated"]) as dag:
    copy_product = GlueJobOperator(task_id="copy_product_json", job_name="copy_product_json_job", script_args={"--SINK_PATH": "s3://YOUR_BUCKET/target/product.json"}, aws_conn_id="aws_default")
    copy_address = GlueJobOperator(task_id="copy_address_json", job_name="copy_address_json_job", script_args={"--SINK_PATH": "s3://YOUR_BUCKET/target/address.json"}, aws_conn_id="aws_default")
    copy_product >> copy_address
