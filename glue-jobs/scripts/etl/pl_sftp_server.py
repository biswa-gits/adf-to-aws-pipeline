"""AWS Glue 4.0 - Converted from: PL_SFTP_Server"""
import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
args = getResolvedOptions(sys.argv, ["JOB_NAME", "SOURCE_PATH", "SINK_PATH"])
sc = SparkContext(); glueContext = GlueContext(sc); spark = glueContext.spark_session
job = Job(glueContext); job.init(args["JOB_NAME"], args)
# TODO: Use AWS Transfer Family or paramiko for SFTP source
source_df = spark.read.option("header", "true").csv(args["SOURCE_PATH"])
source_df.write.mode("overwrite").parquet(args["SINK_PATH"])
job.commit()
