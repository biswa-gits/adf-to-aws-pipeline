"""AWS Glue 4.0 PySpark - Converted from: DF_SCD_Type_2"""
import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ["JOB_NAME", "SOURCE_PATH", "SINK_PATH"])
sc = SparkContext(); glueContext = GlueContext(sc); spark = glueContext.spark_session
job = Job(glueContext); job.init(args["JOB_NAME"], args)

# SOURCE: Employee + existing dimension
employee_source = spark.read.option("header", "true").csv(args["SOURCE_PATH"])
existing_dim = spark.read.option("header", "true").csv(f"{args['SINK_PATH']}/existing/")

# Lookup + detect changes
lookup = employee_source.alias("src").join(existing_dim.alias("dim"), "EmployeeID", "left")
changes = lookup.filter((F.col("dim.Name") != F.col("src.Name")) | (F.col("dim.Department") != F.col("src.Department")))

# Mark expired records
expired = changes.select(
    F.col("dim.EmployeeID"), F.col("dim.Name"), F.col("dim.Department"),
    F.col("dim.StartDate"), F.current_date().alias("EndDate"), F.lit(False).alias("IsActive"),
)

# Insert new versions
new_records = changes.select(
    F.col("src.EmployeeID"), F.col("src.Name"), F.col("src.Department"),
    F.current_date().alias("StartDate"), F.lit(None).cast("date").alias("EndDate"), F.lit(True).alias("IsActive"),
)

expired.write.mode("overwrite").parquet(f"{args['SINK_PATH']}/expired/")
new_records.write.mode("append").parquet(f"{args['SINK_PATH']}/current/")
job.commit()
