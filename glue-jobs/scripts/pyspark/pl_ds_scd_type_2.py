"""AWS Glue 4.0 - Converted from: PL_DS_SCD_Type-2 (wrapper for DF_SCD_Type_2)"""
import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
args = getResolvedOptions(sys.argv, ["JOB_NAME", "SOURCE_PATH", "SINK_PATH"])
sc = SparkContext(); glueContext = GlueContext(sc); spark = glueContext.spark_session
job = Job(glueContext); job.init(args["JOB_NAME"], args)
# In AWS, the dataflow IS the Glue job. See: df_scd_type_2.py
job.commit()
