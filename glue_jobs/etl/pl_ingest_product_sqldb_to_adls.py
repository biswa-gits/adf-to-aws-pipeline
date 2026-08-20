"""
AWS Glue 4.0 PySpark script
Converted from: ADF Pipeline - PL_Ingest_Product_Sqldb_to_ADLS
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

# --- Activity: Copy Product ---
# SOURCE: DS_Product_SQL (SQL Table)
source_df = spark.read.format("jdbc").options(
    url=args.get("JDBC_URL", "jdbc:sqlserver://YOUR_RDS_ENDPOINT:1433;databaseName=YOUR_DB"),
    dbtable="saleslt.Product",
    user=args.get("DB_USER", "admin"),
    password=args.get("DB_PASSWORD", ""),
).load()

# SINK: DS_Product_CSV (CSV to S3)
source_df.write.mode("overwrite").option("header", "true").csv(args["SINK_PATH"])

job.commit()
