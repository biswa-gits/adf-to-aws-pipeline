"""
AWS Glue 4.0 PySpark script
Converted from: ADF Pipeline - PL_SFTP_Server
"""
import sys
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

# --- Activity: Copy from SFTP ---
# SOURCE: DS_SFTP_Server (SFTP via AWS Transfer Family)
# TODO: Configure AWS Transfer Family endpoint or use paramiko
source_df = spark.read.option("header", "true").csv(args["SOURCE_PATH"])

# SINK: DS_SFTP_Binary (Binary to S3)
source_df.write.mode("overwrite").parquet(args["SINK_PATH"])

job.commit()
