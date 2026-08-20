"""AWS Glue 4.0 - Converted from: PL_ForEach (inner Copy activity per table)"""
import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ["JOB_NAME", "SOURCE_PATH", "SINK_PATH", "JDBC_URL", "DB_USER", "DB_PASSWORD", "TABLE_NAME"])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

table_name = args["TABLE_NAME"]
source_df = spark.read.format("jdbc").options(url=args.get("JDBC_URL", ""), dbtable=f"saleslt.{table_name}", user=args.get("DB_USER", ""), password=args.get("DB_PASSWORD", "")).load()
source_df.write.mode("overwrite").option("header", "true").csv(f"{args['SINK_PATH']}/{table_name}/")

job.commit()
