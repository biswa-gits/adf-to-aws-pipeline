"""
AWS Glue 4.0 PySpark script
Converted from: ADF Mapping Data Flow - DF_Copy_Product_to_DB

Transformation pipeline:
  1. Read product CSV from S3
  2. Filter: ProductID > 800
  3. Derive: isColorFlag (true if Color == 'BLACK')
  4. Select: subset of columns, rename ProductID -> ProdID
  5. Aggregate: group by Color, max(ListPrice), count(ProdID)
  6. Remove Null: filter out null Color
  7. Sort: descending by HighestPrice
  8. Write: Parquet to S3
"""
import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.types import ShortType, StringType, DoubleType

args = getResolvedOptions(sys.argv, ["JOB_NAME", "SOURCE_PATH", "SINK_PATH"])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

SOURCE_PATH = args["SOURCE_PATH"]  # e.g. s3://bucket/data/input/
SINK_PATH = args["SINK_PATH"]      # e.g. s3://bucket/data/output/product_by_color/

# ---------------------------------------------------------------------------
# SOURCE: inputProductFile (DS_Product_CSV_File)
# ---------------------------------------------------------------------------
input_product_file = (
    spark.read.option("header", "true")
    .csv(SOURCE_PATH)
    .select(
        F.col("ProductID").cast(ShortType()).alias("ProductID"),
        F.col("Name").cast(StringType()).alias("Name"),
        F.col("ProductNumber").cast(StringType()).alias("ProductNumber"),
        F.col("Color").cast(StringType()).alias("Color"),
        F.col("StandardCost").cast(DoubleType()).alias("StandardCost"),
        F.col("ListPrice").cast(DoubleType()).alias("ListPrice"),
        F.col("Size").cast(StringType()).alias("Size"),
        F.col("Weight").cast(DoubleType()).alias("Weight"),
        F.col("ProductCategoryID").cast(ShortType()).alias("ProductCategoryID"),
        F.col("ProductModelID").cast(ShortType()).alias("ProductModelID"),
        F.col("SellStartDate").cast(StringType()).alias("SellStartDate"),
        F.col("SellEndDate").cast(StringType()).alias("SellEndDate"),
        F.col("DiscontinuedDate").cast(StringType()).alias("DiscontinuedDate"),
        F.col("ThumbNailPhoto").cast(StringType()).alias("ThumbNailPhoto"),
        F.col("ThumbnailPhotoFileName").cast(StringType()).alias("ThumbnailPhotoFileName"),
        F.col("rowguid").cast(StringType()).alias("rowguid"),
        F.col("ModifiedDate").cast(StringType()).alias("ModifiedDate"),
    )
)

# ---------------------------------------------------------------------------
# TRANSFORM: filterproduct – Filter Product ID greater than 800
# ---------------------------------------------------------------------------
filter_product = input_product_file.filter(F.col("ProductID") > 800)

# ---------------------------------------------------------------------------
# TRANSFORM: addcolorflag – derived column isColorFlag
# equalsIgnoreCase(Color, 'Black') → true/false flag
# ---------------------------------------------------------------------------
add_color_flag = filter_product.withColumn(
    "isColorFlag",
    F.when(F.upper(F.col("Color")) == F.lit("BLACK"), F.lit(True)).otherwise(F.lit(False)),
)

# ---------------------------------------------------------------------------
# TRANSFORM: Selectrequiredcolumns – rename ProductID → ProdID, keep subset
# ---------------------------------------------------------------------------
select_required_columns = add_color_flag.select(
    F.col("ProductID").alias("ProdID"),
    F.col("Name"),
    F.col("ProductNumber"),
    F.col("Color"),
    F.col("StandardCost"),
    F.col("ListPrice"),
    F.col("Size"),
    F.col("Weight"),
    F.col("ModifiedDate"),
    F.col("isColorFlag"),
)

# ---------------------------------------------------------------------------
# TRANSFORM: findmaximum – aggregate grouped by Color
# ---------------------------------------------------------------------------
find_maximum = select_required_columns.groupBy("Color").agg(
    F.max("ListPrice").alias("HighestPrice"),
    F.count("ProdID").alias("ProductCount"),
)

# ---------------------------------------------------------------------------
# TRANSFORM: RemoveNull – filter out rows where Color IS NULL
# ---------------------------------------------------------------------------
remove_null = find_maximum.filter(F.col("Color").isNotNull())

# ---------------------------------------------------------------------------
# TRANSFORM: SortPrice – sort descending by HighestPrice
# ---------------------------------------------------------------------------
sort_price = remove_null.orderBy(F.col("HighestPrice").desc())

# ---------------------------------------------------------------------------
# SINK: write to S3 as Parquet
# ---------------------------------------------------------------------------
sort_price.write.mode("overwrite").parquet(SINK_PATH)

job.commit()
