"""
AWS Glue 4.0 PySpark script
Converted from: ADF Pipeline - PL_Dataflow_Eexcution (Dataflow execution wrapper)
"""
import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ["JOB_NAME", "SOURCE_PATH", "SINK_PATH"])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

# This pipeline wraps the DF_Copy_Product_to_DB dataflow execution
# In AWS Glue, this is simply the Glue job itself (no wrapper needed)
# The dataflow logic is in: glue_jobs/pyspark/df_copy_product_to_db.py

job.commit()
