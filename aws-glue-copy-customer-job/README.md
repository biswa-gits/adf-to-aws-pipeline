# AWS Glue Job: copy-customer-job

## Source
- **ADF Pipeline**: PL_Copy_Customer
- **Category**: Simple Copy/ETL
- **Complexity**: Low

## What It Does
Copies customer data from a SQL database (via JDBC) to S3 as CSV files.

## Prerequisites
- AWS account with Glue access
- Source database accessible from Glue VPC
- S3 bucket for scripts and output

## Deployment

### Option 1: CloudFormation (Recommended)
```bash
aws cloudformation deploy \
  --template-file cloudformation/copy-customer-job.yaml \
  --stack-name copy-customer-job-dev \
  --parameter-overrides \
    Environment=dev \
    S3BucketName=my-glue-etl-bucket \
    JdbcUrl="jdbc:sqlserver://my-rds.xxx.us-east-1.rds.amazonaws.com:1433;databaseName=AdventureWorks" \
    DbUser=admin \
    DbPassword=YOUR_PASSWORD \
  --capabilities CAPABILITY_NAMED_IAM
```

### Option 2: Manual Steps
1. Create S3 bucket
2. Upload `scripts/pl_copy_customer.py` to `s3://BUCKET/scripts/`
3. Create IAM role using `iam/glue_trust_policy.json`
4. Create Glue job via console with the parameters below

## Parameters
| Parameter | Description | Example |
|---|---|---|
| `SOURCE_PATH` | S3 path for input data (if file-based) | `s3://bucket/raw/customer/` |
| `SINK_PATH` | S3 output path | `s3://bucket/curated/customer/` |
| `JDBC_URL` | JDBC connection string | `jdbc:sqlserver://host:1433;databaseName=DB` |
| `DB_USER` | Database username | `admin` |
| `DB_PASSWORD` | Database password | Use Secrets Manager |

## Worker Configuration
- **Glue Version**: 4.0
- **Worker Type**: G.1X (4 vCPU, 16 GB RAM)
- **Number of Workers**: 2
- **Timeout**: 30 minutes

## Running the Job
```bash
aws glue start-job-run --job-name copy-customer-job-dev
```
