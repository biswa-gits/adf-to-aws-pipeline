"""AWS Glue 4.0 - Converted from: PL_Increamental_Pipeline"""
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

# Lookup: Get high watermark (TODO: read from S3/DynamoDB state)
# Lookup: Get last modified timestamp from source
# Copy: Incremental data between watermarks
source_df = spark.read.format("jdbc").options(
    url=args.get("JDBC_URL", ""),
    dbtable="(SELECT * FROM saleslt.customer WHERE ModifiedDate > '@HIGH_WATERMARK') as subq",
    user=args.get("DB_USER", ""), password=args.get("DB_PASSWORD", ""),
).load()
source_df.write.mode("overwrite").option("header", "true").csv(args["SINK_PATH"])

# Update watermark (TODO: write new watermark to state store)

job.commit()
