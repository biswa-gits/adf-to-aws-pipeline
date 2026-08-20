"""AWS Glue 4.0 - Converted from: PL_Without_Foreach_Example"""
import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
args = getResolvedOptions(sys.argv, ["JOB_NAME", "SOURCE_PATH", "SINK_PATH", "JDBC_URL", "DB_USER", "DB_PASSWORD"])
sc = SparkContext(); glueContext = GlueContext(sc); spark = glueContext.spark_session
job = Job(glueContext); job.init(args["JOB_NAME"], args)

for table in ["Customer", "Product", "Address"]:
    df = spark.read.format("jdbc").options(url=args.get("JDBC_URL", ""), dbtable=f"saleslt.{table}", user=args.get("DB_USER", ""), password=args.get("DB_PASSWORD", "")).load()
    df.write.mode("overwrite").option("header", "true").csv(f"{args['SINK_PATH']}/{table}/")

job.commit()
