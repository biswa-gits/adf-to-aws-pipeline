"""
AWS Glue 4.0 PySpark script
Converted from: ADF Pipeline - PL_Copy_3_tables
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

# --- Activity: Copy Customer ---
# SOURCE: DS_SQL_DB_Customer (SQL Table)
customer_df = spark.read.format("jdbc").options(
    url=args.get("JDBC_URL", "jdbc:sqlserver://YOUR_RDS_ENDPOINT:1433;databaseName=YOUR_DB"),
    dbtable="saleslt.Customer",
    user=args.get("DB_USER", "admin"),
    password=args.get("DB_PASSWORD", ""),
).load()
# SINK: CSV to S3
customer_df.write.mode("overwrite").option("header", "true").csv(args["SINK_PATH"] + "/customer/")

# --- Activity: Copy Product ---
product_df = spark.read.format("jdbc").options(
    url=args.get("JDBC_URL", "jdbc:sqlserver://YOUR_RDS_ENDPOINT:1433;databaseName=YOUR_DB"),
    dbtable="saleslt.Product",
    user=args.get("DB_USER", "admin"),
    password=args.get("DB_PASSWORD", ""),
).load()
product_df.write.mode("overwrite").option("header", "true").csv(args["SINK_PATH"] + "/product/")

# --- Activity: Copy Address ---
address_df = spark.read.format("jdbc").options(
    url=args.get("JDBC_URL", "jdbc:sqlserver://YOUR_RDS_ENDPOINT:1433;databaseName=YOUR_DB"),
    dbtable="saleslt.Address",
    user=args.get("DB_USER", "admin"),
    password=args.get("DB_PASSWORD", ""),
).load()
address_df.write.mode("overwrite").option("header", "true").csv(args["SINK_PATH"] + "/address/")

job.commit()
