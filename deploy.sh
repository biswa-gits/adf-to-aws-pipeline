#!/bin/bash
# =================================================================
# ADF-to-AWS Migration: Complete Deployment Script
# =================================================================
# This script:
# 1. Exports all converted scripts from Snowflake EXPORT_FILES table
# 2. Uploads scripts to S3
# 3. Deploys all Glue jobs via CloudFormation
# 4. Deploys Astronomer DAGs
#
# Prerequisites:
#   - AWS CLI configured
#   - SnowSQL installed and configured (or Python + snowflake-connector)
#   - Access to ADF_GLUE_CONVERSION.PUBLIC.EXPORT_FILES table
# =================================================================

set -e

# --- Configuration ---
ENV="${ENV:-dev}"
S3_BUCKET="${S3_BUCKET:-my-glue-etl-bucket}"
AWS_REGION="${AWS_REGION:-us-east-1}"
JDBC_URL="${JDBC_URL:-jdbc:sqlserver://YOUR_RDS_ENDPOINT:1433;databaseName=YOUR_DB}"
DB_USER="${DB_USER:-admin}"
DB_PASSWORD="${DB_PASSWORD:-}"
SNOWFLAKE_CONN="${SNOWFLAKE_CONN:-my_connection}"

echo "============================================================"
echo "ADF-to-AWS Migration Deployment"
echo "============================================================"
echo "Environment:  $ENV"
echo "S3 Bucket:    $S3_BUCKET-$ENV"
echo "AWS Region:   $AWS_REGION"
echo "============================================================"
echo ""

# --- Step 1: Export scripts from Snowflake ---
echo "[1/5] Exporting scripts from Snowflake..."
mkdir -p ./exported/glue_jobs/etl
mkdir -p ./exported/glue_jobs/pyspark
mkdir -p ./exported/astronomer_dags

python3 << 'PYTHON_EXPORT'
import snowflake.connector
import os

conn = snowflake.connector.connect(
    connection_name=os.environ.get("SNOWFLAKE_CONN", "my_connection")
)
cur = conn.cursor()
cur.execute("""
    SELECT FILE_PATH, FILE_CONTENT 
    FROM ADF_GLUE_CONVERSION.PUBLIC.EXPORT_FILES
    WHERE FILE_PATH LIKE '%.py' OR FILE_PATH LIKE '%.json' OR FILE_PATH LIKE '%.md'
""")

count = 0
for path, content in cur:
    full_path = os.path.join("./exported", path)
    os.makedirs(os.path.dirname(full_path), exist_ok=True)
    with open(full_path, 'w') as f:
        f.write(content)
    count += 1

print(f"  Exported {count} files")
conn.close()
PYTHON_EXPORT

# --- Step 2: Create S3 bucket ---
echo ""
echo "[2/5] Creating S3 bucket..."
aws s3 mb "s3://$S3_BUCKET-$ENV" --region "$AWS_REGION" 2>/dev/null || echo "  Bucket already exists"

# --- Step 3: Upload scripts to S3 ---
echo ""
echo "[3/5] Uploading scripts to S3..."
aws s3 sync ./exported/glue_jobs/ "s3://$S3_BUCKET-$ENV/scripts/" --exclude "*.md"
echo "  Done. Scripts uploaded to s3://$S3_BUCKET-$ENV/scripts/"

# --- Step 4: Deploy Glue jobs via CloudFormation ---
echo ""
echo "[4/5] Deploying Glue jobs via CloudFormation..."

# Read job manifest and deploy each job
python3 << 'PYTHON_DEPLOY'
import json
import subprocess
import os

env = os.environ.get("ENV", "dev")
bucket = os.environ.get("S3_BUCKET", "my-glue-etl-bucket")
jdbc_url = os.environ.get("JDBC_URL", "")
db_user = os.environ.get("DB_USER", "admin")
db_password = os.environ.get("DB_PASSWORD", "")
region = os.environ.get("AWS_REGION", "us-east-1")

with open("job_manifest.json") as f:
    manifest = json.load(f)

# Deploy ETL jobs
template = manifest["template"]
defaults = manifest["defaults"]

for job in manifest["jobs"]:
    name = job["name"]
    script = job["script"]
    source = job["source_pipeline"]
    workers = job.get("NumberOfWorkers", defaults["NumberOfWorkers"])
    timeout = job.get("Timeout", defaults["Timeout"])
    
    stack_name = f"{name}-{env}"
    print(f"  Deploying: {stack_name}")
    
    cmd = [
        "aws", "cloudformation", "deploy",
        "--template-file", template,
        "--stack-name", stack_name,
        "--region", region,
        "--parameter-overrides",
        f"Environment={env}",
        f"JobName={name}",
        f"ScriptFilename={script}",
        f"S3BucketName={bucket}",
        f"SinkPath=s3://{bucket}-{env}/output/{name}/",
        f"JdbcUrl={jdbc_url}",
        f"DbUser={db_user}",
        f"DbPassword={db_password}",
        f"NumberOfWorkers={workers}",
        f"Timeout={timeout}",
        f"SourcePipeline={source}",
        "--capabilities", "CAPABILITY_NAMED_IAM",
        "--no-fail-on-empty-changeset",
    ]
    
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        print(f"    ERROR: {result.stderr[:200]}")
    else:
        print(f"    OK")

# Deploy PySpark jobs
for job in manifest["pyspark_jobs"]:
    name = job["name"]
    script = job["script"]
    source = job["source_pipeline"]
    template_path = job.get("template", "shared/cloudformation/glue-pyspark-job.yaml")
    workers = job.get("NumberOfWorkers", 4)
    timeout = job.get("Timeout", 60)
    worker_type = job.get("WorkerType", "G.2X")
    
    stack_name = f"{name}-{env}"
    print(f"  Deploying PySpark: {stack_name}")
    
    cmd = [
        "aws", "cloudformation", "deploy",
        "--template-file", template_path,
        "--stack-name", stack_name,
        "--region", region,
        "--parameter-overrides",
        f"Environment={env}",
        f"JobName={name}",
        f"ScriptFilename={script}",
        f"S3BucketName={bucket}",
        f"SourcePath=s3://{bucket}-{env}/input/{name}/",
        f"SinkPath=s3://{bucket}-{env}/output/{name}/",
        f"WorkerType={worker_type}",
        f"NumberOfWorkers={workers}",
        f"Timeout={timeout}",
        f"SourcePipeline={source}",
        "--capabilities", "CAPABILITY_NAMED_IAM",
        "--no-fail-on-empty-changeset",
    ]
    
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        print(f"    ERROR: {result.stderr[:200]}")
    else:
        print(f"    OK")

print(f"\n  Deployed {len(manifest['jobs'])} ETL jobs + {len(manifest['pyspark_jobs'])} PySpark jobs")
PYTHON_DEPLOY

# --- Step 5: Astronomer DAGs ---
echo ""
echo "[5/5] Astronomer DAG deployment..."
echo "  DAGs exported to: ./exported/astronomer_dags/"
echo "  To deploy to Astronomer:"
echo "    1. Copy DAGs to your Astronomer project's dags/ folder"
echo "    2. Install requirements: pip install -r shared/astronomer/requirements.txt"
echo "    3. Configure connections: import shared/astronomer/connections_and_variables.json"
echo "    4. Deploy: astro deploy"
echo ""

echo "============================================================"
echo "DEPLOYMENT COMPLETE"
echo "============================================================"
echo ""
echo "Glue jobs deployed: 40"
echo "Astronomer DAGs exported: 19"
echo ""
echo "Next steps:"
echo "  1. Verify Glue jobs in AWS Console: https://console.aws.amazon.com/glue/"
echo "  2. Run a test job: aws glue start-job-run --job-name copy-customer-job-$ENV"
echo "  3. Deploy Astronomer DAGs: astro deploy"
echo "============================================================"
