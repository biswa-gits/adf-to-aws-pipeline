"""
AWS Glue 4.0 PySpark script
Converted from: ADF Pipeline - PL_Rest_API_Pagination
"""
import sys
import requests
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ["JOB_NAME", "SOURCE_PATH", "SINK_PATH"])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

# --- Activity: Copy from REST API with pagination ---
all_data = []
page = 1
while True:
    response = requests.get(f"https://api.example.com/data?page={page}")  # TODO: replace
    data = response.json()
    if not data:
        break
    all_data.extend(data if isinstance(data, list) else [data])
    page += 1

source_df = spark.createDataFrame(all_data) if all_data else spark.createDataFrame([], schema="id STRING")

source_df.write.mode("overwrite").json(args["SINK_PATH"])

job.commit()
