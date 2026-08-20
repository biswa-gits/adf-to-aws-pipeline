"""
AWS Glue 4.0 PySpark script
Converted from: ADF Pipeline - PL_Increamental_Pipeline_using_HW_Table
"""
import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ["JOB_NAME", "SOURCE_PATH", "SINK_PATH", "JDBC_URL", "DB_USER", "DB_PASSWORD"])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

# --- Activity: Get High WaterMark from table ---
# lookup_result = spark.read... (get last processed timestamp from HW table)

# --- Activity: Get Last Modified Timestamp ---
# lookup_result = spark.read... (get max ModifiedDate from source)

# --- Activity: Copy incremental data ---
source_df = spark.read.format("jdbc").options(
    url=args.get("JDBC_URL", "jdbc:sqlserver://YOUR_RDS_ENDPOINT:1433;databaseName=YOUR_DB"),
    dbtable="(SELECT * FROM saleslt.customer WHERE ModifiedDate > '@HIGH_WATERMARK') as subq",
    user=args.get("DB_USER", "admin"),
    password=args.get("DB_PASSWORD", ""),
).load()

source_df.write.mode("overwrite").option("header", "true").csv(args["SINK_PATH"])

# --- Activity: Update High WaterMark table ---
# TODO: Update watermark in HW tracking table

job.commit()
