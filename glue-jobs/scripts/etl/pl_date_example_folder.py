"""AWS Glue 4.0 - Converted from: PL_Date-Example-folder"""
import sys
from datetime import datetime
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

today = datetime.now().strftime("%Y/%m/%d")
source_df = spark.read.format("jdbc").options(url=args.get("JDBC_URL", ""), dbtable="saleslt.Customer", user=args.get("DB_USER", ""), password=args.get("DB_PASSWORD", "")).load()
source_df.write.mode("overwrite").option("header", "true").csv(f"{args['SINK_PATH']}/{today}/")

job.commit()
