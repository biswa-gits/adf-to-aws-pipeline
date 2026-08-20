# AWS Glue Job: df-copy-product-to-db

## Source
- **ADF Dataflow**: DF_Copy_Product_to_DB
- **Category**: DataFlow/Transformation
- **Complexity**: High (6 transforms: filter, derive, select, aggregate, remove null, sort)

## What It Does
Reads product data from CSV, filters products with ID > 800, adds a color flag, aggregates by color to find highest price and product count, removes nulls, sorts by price descending, and writes to Parquet.

## Prerequisites
- AWS account with Glue access
- S3 bucket for scripts, input data, and output
- Input: `product.csv` uploaded to the SOURCE_PATH in S3

## Quick Deploy

```bash
# 1. Create the stack
aws cloudformation deploy \
  --template-file cloudformation/df-copy-product-to-db.yaml \
  --stack-name df-copy-product-to-db-dev \
  --parameter-overrides \
    Environment=dev \
    S3BucketName=my-glue-etl-bucket \
  --capabilities CAPABILITY_NAMED_IAM

# 2. Upload the script to S3
aws s3 cp scripts/df_copy_product_to_db.py s3://my-glue-etl-bucket-dev/scripts/

# 3. Upload sample data (if available)
aws s3 cp data/product.csv s3://my-glue-etl-bucket-dev/data/input/

# 4. Run the job
aws glue start-job-run \
  --job-name df-copy-product-to-db-dev \
  --arguments '{"--SOURCE_PATH":"s3://my-glue-etl-bucket-dev/data/input/","--SINK_PATH":"s3://my-glue-etl-bucket-dev/data/output/product_by_color/"}'
```

## Parameters
| Parameter | Description | Example |
|---|---|---|
| `SOURCE_PATH` | S3 path to input CSV | `s3://bucket/data/input/` |
| `SINK_PATH` | S3 output path (Parquet) | `s3://bucket/data/output/product_by_color/` |

## Worker Configuration
- **Glue Version**: 4.0
- **Worker Type**: G.2X (8 vCPU, 32 GB RAM — transformation workload)
- **Number of Workers**: 4
- **Timeout**: 60 minutes

## Transformation Logic
```
CSV Input → Filter (ProductID > 800) → Derive (isColorFlag) → Select columns
→ Aggregate (groupBy Color: max price, count) → Remove Nulls → Sort (price desc)
→ Parquet Output
```

## Monitoring
```bash
# Check job run status
aws glue get-job-run --job-name df-copy-product-to-db-dev --run-id <RUN_ID>

# View CloudWatch logs
aws logs tail /aws-glue/jobs/df-copy-product-to-db-dev --follow
```

## Cleanup
```bash
aws cloudformation delete-stack --stack-name df-copy-product-to-db-dev
```
