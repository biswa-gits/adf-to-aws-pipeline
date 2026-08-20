"""AWS Glue 4.0 - Converted from: PL_Rest_Api_India"""
import sys, requests
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
args = getResolvedOptions(sys.argv, ["JOB_NAME", "SOURCE_PATH", "SINK_PATH"])
sc = SparkContext(); glueContext = GlueContext(sc); spark = glueContext.spark_session
job = Job(glueContext); job.init(args["JOB_NAME"], args)
response = requests.get("https://api.example.com/india/data")  # TODO: replace
data = response.json()
source_df = spark.createDataFrame(data if isinstance(data, list) else [data])
source_df.write.mode("overwrite").json(args["SINK_PATH"])
job.commit()
