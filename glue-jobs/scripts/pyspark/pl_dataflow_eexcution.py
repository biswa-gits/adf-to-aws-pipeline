"""AWS Glue 4.0 - Converted from: PL_Dataflow_Eexcution (wrapper for DF_Copy_Product)"""
import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
args = getResolvedOptions(sys.argv, ["JOB_NAME", "SOURCE_PATH", "SINK_PATH"])
sc = SparkContext(); glueContext = GlueContext(sc); spark = glueContext.spark_session
job = Job(glueContext); job.init(args["JOB_NAME"], args)
# In AWS, the dataflow IS the Glue job. See: df_copy_product_to_db.py
job.commit()
