"""
AWS Glue 4.0 PySpark script
Converted from: ADF Mapping Data Flow - DF_SCD_Type_2
"""
import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.window import Window

args = getResolvedOptions(sys.argv, ["JOB_NAME", "SOURCE_PATH", "SINK_PATH"])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

# SOURCE: EmployeeSource (DS_Employee_scd)
employee_source = spark.read.option("header", "true").csv(args["SOURCE_PATH"])

# SOURCE: ExistingDimension (DS_SCD_Type_2)
existing_dim = spark.read.option("header", "true").csv(f"{args['SINK_PATH']}/existing/")

# TRANSFORM: lookupExisting - check if record exists in dimension
lookup_result = employee_source.join(
    existing_dim,
    employee_source["EmployeeID"] == existing_dim["EmployeeID"],
    "left"
)

# TRANSFORM: checkForChanges - identify changed records
changes = lookup_result.filter(
    (F.col("existing_dim.Name") != F.col("employee_source.Name")) |
    (F.col("existing_dim.Department") != F.col("employee_source.Department"))
)

# TRANSFORM: markExpired - set EndDate and IsActive=false on changed records
expired_records = changes.select(
    F.col("existing_dim.EmployeeID"),
    F.col("existing_dim.Name"),
    F.col("existing_dim.Department"),
    F.col("existing_dim.StartDate"),
    F.current_date().alias("EndDate"),
    F.lit(False).alias("IsActive"),
)

# TRANSFORM: insertNew - new version of changed records
new_records = changes.select(
    F.col("employee_source.EmployeeID"),
    F.col("employee_source.Name"),
    F.col("employee_source.Department"),
    F.current_date().alias("StartDate"),
    F.lit(None).cast("date").alias("EndDate"),
    F.lit(True).alias("IsActive"),
)

# SINK: Write updates
expired_records.write.mode("overwrite").parquet(f"{args['SINK_PATH']}/expired/")
new_records.write.mode("append").parquet(f"{args['SINK_PATH']}/current/")

job.commit()
