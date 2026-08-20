"""AWS Glue 4.0 PySpark - Converted from: DF_Copy_Product_to_DB"""
import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.types import ShortType, StringType, DoubleType

args = getResolvedOptions(sys.argv, ["JOB_NAME", "SOURCE_PATH", "SINK_PATH"])
sc = SparkContext(); glueContext = GlueContext(sc); spark = glueContext.spark_session
job = Job(glueContext); job.init(args["JOB_NAME"], args)

# SOURCE: inputProductFile
input_product_file = spark.read.option("header", "true").csv(args["SOURCE_PATH"]).select(
    F.col("ProductID").cast(ShortType()), F.col("Name").cast(StringType()),
    F.col("ProductNumber").cast(StringType()), F.col("Color").cast(StringType()),
    F.col("StandardCost").cast(DoubleType()), F.col("ListPrice").cast(DoubleType()),
    F.col("Size").cast(StringType()), F.col("Weight").cast(DoubleType()),
    F.col("ModifiedDate").cast(StringType()),
)

# TRANSFORM: filterproduct - ProductID > 800
filter_product = input_product_file.filter(F.col("ProductID") > 800)

# TRANSFORM: addcolorflag
add_color_flag = filter_product.withColumn("isColorFlag", F.when(F.upper(F.col("Color")) == F.lit("BLACK"), F.lit(True)).otherwise(F.lit(False)))

# TRANSFORM: select + aggregate + remove null + sort
select_cols = add_color_flag.select(F.col("ProductID").alias("ProdID"), "Name", "ProductNumber", "Color", "StandardCost", "ListPrice", "Size", "Weight", "ModifiedDate", "isColorFlag")
find_maximum = select_cols.groupBy("Color").agg(F.max("ListPrice").alias("HighestPrice"), F.count("ProdID").alias("ProductCount"))
result = find_maximum.filter(F.col("Color").isNotNull()).orderBy(F.col("HighestPrice").desc())

# SINK
result.write.mode("overwrite").parquet(args["SINK_PATH"])
job.commit()
