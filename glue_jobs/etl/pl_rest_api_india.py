"""
AWS Glue 4.0 PySpark script
Converted from: ADF Pipeline - PL_Rest_Api_India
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

# --- Activity: Copy from REST API (India endpoint) ---
response = requests.get("https://api.example.com/india/data")  # TODO: replace with actual endpoint
data = response.json()
source_df = spark.createDataFrame(data if isinstance(data, list) else [data])

source_df.write.mode("overwrite").json(args["SINK_PATH"])

job.commit()
