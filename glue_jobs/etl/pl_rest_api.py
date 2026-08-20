"""
AWS Glue 4.0 PySpark script
Converted from: ADF Pipeline - PL_Rest_Api
"""
import sys
import json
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

# --- Activity: Copy from REST API ---
# SOURCE: DS_Rest_Api (REST endpoint)
# Original: LS_Rest_Api linked service
response = requests.get("https://api.example.com/data")  # TODO: replace with actual endpoint
data = response.json()
source_df = spark.createDataFrame(data if isinstance(data, list) else [data])

# SINK: JSON to S3
source_df.write.mode("overwrite").json(args["SINK_PATH"])

job.commit()
