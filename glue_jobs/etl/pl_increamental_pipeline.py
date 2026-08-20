"""
AWS Glue 4.0 PySpark script
Converted from: ADF Pipeline - PL_Increamental_Pipeline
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

# --- Activity: ACT_LKP_Get_High_WaterMark_TimeStamp ---
# lookup_result = spark.read... (implement based on source)

# --- Activity: ACT_LKP_Get_Last_Modified_TimeStamp ---
# lookup_result = spark.read... (implement based on source)

# --- Activity: ACT_Copy_Data ---
# SOURCE: DS_SQL_DB_Customer (SQL via JDBC)
source_df = spark.read.format("jdbc").options(
    url=args.get("JDBC_URL", "jdbc:sqlserver://YOUR_RDS_ENDPOINT:1433;databaseName=YOUR_DB"),
    dbtable="(select * from saleslt.customer where ModifiedDate > '@HIGH_WATERMARK' and ModifiedDate <= '@LAST_MODIFIED') as subq",
    user=args.get("DB_USER", "admin"),
    password=args.get("DB_PASSWORD", ""),
).load()

# SINK: DS_ADLS_CSV_generic (CSV to S3)
source_df.write.mode("overwrite").option("header", "true").csv(args["SINK_PATH"])

# --- Activity: ACT_Update_High_WaterMark ---
# SOURCE: Update watermark file with latest timestamp
# TODO: Write new watermark value to S3

job.commit()
