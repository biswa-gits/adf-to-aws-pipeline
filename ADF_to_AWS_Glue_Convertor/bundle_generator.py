# AWS Glue deployment bundle generator
# Co-authored with CoCo
import json
import io
import zipfile


def generate_trust_policy(job_name: str) -> str:
    """Generate IAM trust policy for AWS Glue."""
    policy = {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Effect": "Allow",
                "Principal": {"Service": "glue.amazonaws.com"},
                "Action": "sts:AssumeRole",
            }
        ],
    }
    return json.dumps(policy, indent=2)


def generate_iam_policy(job_name: str, bucket_name: str) -> str:
    """Generate IAM permissions policy for the Glue job."""
    policy = {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Effect": "Allow",
                "Action": [
                    "s3:GetObject",
                    "s3:PutObject",
                    "s3:DeleteObject",
                    "s3:ListBucket",
                ],
                "Resource": [
                    f"arn:aws:s3:::{bucket_name}",
                    f"arn:aws:s3:::{bucket_name}/*",
                ],
            },
            {
                "Effect": "Allow",
                "Action": [
                    "glue:*",
                    "logs:CreateLogGroup",
                    "logs:CreateLogStream",
                    "logs:PutLogEvents",
                ],
                "Resource": "*",
            },
            {
                "Effect": "Allow",
                "Action": [
                    "secretsmanager:GetSecretValue",
                ],
                "Resource": "*",
            },
        ],
    }
    return json.dumps(policy, indent=2)


def generate_cloudformation(job_name: str, bucket_name: str, script_key: str) -> str:
    """Generate CloudFormation YAML for the Glue job."""
    return f"""AWSTemplateFormatVersion: '2010-09-09'
Description: AWS Glue Job - {job_name} (converted from Azure Data Factory)

Parameters:
  Environment:
    Type: String
    Default: dev
    AllowedValues:
      - dev
      - staging
      - prod
  S3BucketName:
    Type: String
    Default: {bucket_name}
  GlueJobName:
    Type: String
    Default: {job_name}
  NumberOfWorkers:
    Type: Number
    Default: 2
  WorkerType:
    Type: String
    Default: G.1X
    AllowedValues:
      - Standard
      - G.1X
      - G.2X
      - G.025X

Resources:
  GlueJobRole:
    Type: AWS::IAM::Role
    Properties:
      RoleName: !Sub "${{GlueJobName}}-role-${{Environment}}"
      AssumeRolePolicyDocument:
        Version: '2012-10-17'
        Statement:
          - Effect: Allow
            Principal:
              Service: glue.amazonaws.com
            Action: sts:AssumeRole
      ManagedPolicyArns:
        - arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole
      Policies:
        - PolicyName: !Sub "${{GlueJobName}}-s3-access"
          PolicyDocument:
            Version: '2012-10-17'
            Statement:
              - Effect: Allow
                Action:
                  - s3:GetObject
                  - s3:PutObject
                  - s3:DeleteObject
                  - s3:ListBucket
                Resource:
                  - !Sub "arn:aws:s3:::${{S3BucketName}}"
                  - !Sub "arn:aws:s3:::${{S3BucketName}}/*"

  GlueJob:
    Type: AWS::Glue::Job
    Properties:
      Name: !Sub "${{GlueJobName}}-${{Environment}}"
      Role: !GetAtt GlueJobRole.Arn
      Command:
        Name: glueetl
        ScriptLocation: !Sub "s3://${{S3BucketName}}/scripts/{script_key}"
        PythonVersion: '3'
      DefaultArguments:
        '--job-language': python
        '--TempDir': !Sub "s3://${{S3BucketName}}/temp/"
        '--enable-metrics': 'true'
        '--enable-continuous-cloudwatch-log': 'true'
        '--enable-spark-ui': 'true'
        '--spark-event-logs-path': !Sub "s3://${{S3BucketName}}/spark-logs/"
      GlueVersion: '4.0'
      NumberOfWorkers: !Ref NumberOfWorkers
      WorkerType: !Ref WorkerType
      Timeout: 120
      MaxRetries: 1

  GlueJobTrigger:
    Type: AWS::Glue::Trigger
    Properties:
      Name: !Sub "${{GlueJobName}}-trigger-${{Environment}}"
      Type: ON_DEMAND
      Actions:
        - JobName: !Ref GlueJob

Outputs:
  GlueJobName:
    Value: !Ref GlueJob
    Description: Name of the Glue Job
  GlueJobRoleArn:
    Value: !GetAtt GlueJobRole.Arn
    Description: ARN of the IAM Role for Glue Job
"""


def generate_readme(job_name: str, bucket_name: str, has_data_files: bool) -> str:
    """Generate README.md for the deployment bundle."""
    data_section = ""
    if has_data_files:
        data_section = """
## Data Files

Sample/reference data files are included in `data/`. Upload them to S3:
```bash
aws s3 cp data/ s3://{bucket}/data/ --recursive
```
""".format(bucket=bucket_name)

    return f"""# AWS Glue Job: {job_name}

Converted from Azure Data Factory ARM template.

## Directory Structure

```
{job_name}/
├── scripts/          # Glue ETL PySpark scripts
├── data/             # Data files (CSV, JSON, etc.)
├── iam/              # IAM trust and permission policies
├── cloudformation/   # CloudFormation deployment template
└── README.md         # This file
```

## Prerequisites

1. AWS CLI configured with appropriate credentials
2. S3 bucket created: `{bucket_name}`
3. AWS Glue service available in your region

## Deployment Steps

### 1. Create S3 Bucket (if not exists)
```bash
aws s3 mb s3://{bucket_name}
```

### 2. Upload Scripts to S3
```bash
aws s3 cp scripts/ s3://{bucket_name}/scripts/ --recursive
```
{data_section}
### 3. Create IAM Role
```bash
aws iam create-role \\
  --role-name {job_name}-glue-role \\
  --assume-role-policy-document file://iam/glue_trust_policy.json

aws iam put-role-policy \\
  --role-name {job_name}-glue-role \\
  --policy-name {job_name}-glue-permissions \\
  --policy-document file://iam/glue_permissions_policy.json
```

### 4. Deploy via CloudFormation
```bash
aws cloudformation deploy \\
  --template-file cloudformation/{job_name}-glue-job.yaml \\
  --stack-name {job_name}-stack \\
  --capabilities CAPABILITY_NAMED_IAM \\
  --parameter-overrides \\
    Environment=dev \\
    S3BucketName={bucket_name}
```

### 5. Run the Glue Job
```bash
aws glue start-job-run --job-name {job_name}-dev
```

## Job Parameters

| Parameter | Default | Description |
|-----------|---------|-------------|
| Environment | dev | Deployment environment |
| S3BucketName | {bucket_name} | S3 bucket for scripts and data |
| NumberOfWorkers | 2 | Number of Glue workers |
| WorkerType | G.1X | Worker instance type |

## Worker Configuration

- **Glue Version:** 4.0 (Spark 3.3, Python 3.10)
- **Worker Type:** G.1X (4 vCPU, 16 GB memory per worker)
- **Number of Workers:** 2 (configurable)
- **Timeout:** 120 minutes
- **Max Retries:** 1

## Notes

- Source/sink paths in scripts use placeholder values - update to match your S3 layout.
- For JDBC connections, store credentials in AWS Secrets Manager.
- Enable CloudWatch logging for monitoring (already configured in CloudFormation).
"""


def create_deployment_bundle(
    job_name: str,
    scripts: list[dict],
    bucket_name: str = "your-glue-bucket",
    data_files: list[dict] | None = None,
) -> bytes:
    """Create a ZIP deployment bundle with the full folder structure.

    Args:
        job_name: Name of the Glue job (used as root folder)
        scripts: List of dicts with 'name' and 'script' keys
        bucket_name: S3 bucket name for the job
        data_files: Optional list of dicts with 'name' and 'content' (bytes or str)

    Returns:
        bytes of the ZIP file
    """
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        root = f"aws-glue-{job_name}"

        # Scripts
        for s in scripts:
            script_filename = f"{s['name']}.py"
            zf.writestr(f"{root}/scripts/{script_filename}", s["script"])

        # Data files
        has_data = bool(data_files)
        if data_files:
            for df in data_files:
                content = df["content"]
                if isinstance(content, str):
                    content = content.encode("utf-8")
                zf.writestr(f"{root}/data/{df['name']}", content)
        else:
            zf.writestr(f"{root}/data/.gitkeep", "")

        # IAM policies
        zf.writestr(
            f"{root}/iam/glue_trust_policy.json",
            generate_trust_policy(job_name),
        )
        zf.writestr(
            f"{root}/iam/glue_permissions_policy.json",
            generate_iam_policy(job_name, bucket_name),
        )

        # CloudFormation
        primary_script = scripts[0]["name"] if scripts else job_name
        zf.writestr(
            f"{root}/cloudformation/{job_name}-glue-job.yaml",
            generate_cloudformation(job_name, bucket_name, f"{primary_script}.py"),
        )

        # README
        zf.writestr(
            f"{root}/README.md",
            generate_readme(job_name, bucket_name, has_data),
        )

    return buf.getvalue()
