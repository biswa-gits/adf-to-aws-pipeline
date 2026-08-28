# ADF ARM template to AWS Glue conversion engine
# Co-authored with CoCo
import json
import re


def parse_arm_template(content: str) -> dict:
    """Parse an ADF ARM template JSON and extract pipeline definitions."""
    try:
        template = json.loads(content)
    except json.JSONDecodeError as e:
        raise ValueError(f"Invalid JSON: {e}")

    resources = template.get("resources", [])
    pipelines = []
    datasets = []
    linked_services = []

    for resource in resources:
        rtype = resource.get("type", "")
        if "pipelines" in rtype.lower():
            pipelines.append(resource)
        elif "datasets" in rtype.lower():
            datasets.append(resource)
        elif "linkedservices" in rtype.lower() or "linkedServices" in rtype.lower():
            linked_services.append(resource)

    return {
        "pipelines": pipelines,
        "datasets": datasets,
        "linked_services": linked_services,
        "raw": template,
    }


def _extract_pipeline_name(resource: dict) -> str:
    name = resource.get("name", "unknown_pipeline")
    name = re.sub(r"\[concat\(.*?'([^']+)'\)\]", r"\1", name)
    name = re.sub(r"[^a-zA-Z0-9_]", "_", name)
    return name.lower()


def _map_activity_to_glue(activity: dict) -> str:
    """Convert a single ADF activity to Glue PySpark equivalent."""
    activity_type = activity.get("type", "")
    activity_name = activity.get("name", "UnnamedActivity")
    lines = []

    if activity_type == "Copy":
        source = activity.get("typeProperties", {}).get("source", {})
        sink = activity.get("typeProperties", {}).get("sink", {})
        source_type = source.get("type", "Unknown")
        sink_type = sink.get("type", "Unknown")

        lines.append(f"    # Activity: {activity_name} (Copy: {source_type} -> {sink_type})")
        lines.append(f"    source_df = glueContext.create_dynamic_frame.from_options(")
        lines.append(f'        connection_type="s3",')
        lines.append(f'        format="csv",')
        lines.append(f'        connection_options={{"paths": [SOURCE_PATH]}},')
        lines.append(f'        transformation_ctx="{activity_name}_source"')
        lines.append(f"    )")
        lines.append(f"")
        lines.append(f"    sink_df = glueContext.write_dynamic_frame.from_options(")
        lines.append(f"        frame=source_df,")
        lines.append(f'        connection_type="s3",')
        lines.append(f'        format="parquet",')
        lines.append(f'        connection_options={{"path": SINK_PATH}},')
        lines.append(f'        transformation_ctx="{activity_name}_sink"')
        lines.append(f"    )")

    elif activity_type == "ExecutePipeline":
        child = activity.get("typeProperties", {}).get("pipeline", {}).get("referenceName", "child_job")
        lines.append(f"    # Activity: {activity_name} (Execute Pipeline -> Glue Workflow trigger)")
        lines.append(f'    # Trigger child Glue job: {child}')
        lines.append(f'    client = boto3.client("glue")')
        lines.append(f'    client.start_job_run(JobName="{child}")')

    elif activity_type == "Lookup":
        lines.append(f"    # Activity: {activity_name} (Lookup)")
        lines.append(f"    lookup_df = glueContext.create_dynamic_frame.from_catalog(")
        lines.append(f'        database="default",')
        lines.append(f'        table_name="lookup_table",')
        lines.append(f'        transformation_ctx="{activity_name}_lookup"')
        lines.append(f"    )")

    elif activity_type == "ForEach":
        lines.append(f"    # Activity: {activity_name} (ForEach -> iterate items)")
        lines.append(f"    items = []  # TODO: populate from upstream activity output")
        lines.append(f"    for item in items:")
        lines.append(f"        pass  # TODO: convert inner activities")

    elif activity_type == "IfCondition":
        expression = activity.get("typeProperties", {}).get("expression", {}).get("value", "True")
        lines.append(f"    # Activity: {activity_name} (IfCondition)")
        lines.append(f"    # Original expression: {expression}")
        lines.append(f"    if True:  # TODO: translate ADF expression")
        lines.append(f"        pass  # true branch")
        lines.append(f"    else:")
        lines.append(f"        pass  # false branch")

    elif activity_type == "SetVariable":
        var_name = activity.get("typeProperties", {}).get("variableName", "var")
        lines.append(f"    # Activity: {activity_name} (SetVariable)")
        lines.append(f'    {var_name} = ""  # TODO: translate ADF expression value')

    elif activity_type in ("SqlServerStoredProcedure", "StoredProcedure"):
        proc_name = activity.get("typeProperties", {}).get("storedProcedureName", "sp_unknown")
        lines.append(f"    # Activity: {activity_name} (Stored Procedure: {proc_name})")
        lines.append(f"    # AWS Glue equivalent: use JDBC connection to call stored procedure")
        lines.append(f'    connection_options = {{')
        lines.append(f'        "url": JDBC_URL,')
        lines.append(f'        "dbtable": "EXEC {proc_name}",')
        lines.append(f'        "user": DB_USER,')
        lines.append(f'        "password": DB_PASSWORD')
        lines.append(f'    }}')

    elif activity_type == "WebActivity":
        url = activity.get("typeProperties", {}).get("url", "https://api.example.com")
        method = activity.get("typeProperties", {}).get("method", "GET")
        lines.append(f"    # Activity: {activity_name} (WebActivity -> HTTP call)")
        lines.append(f'    import requests')
        lines.append(f'    response = requests.{method.lower()}("{url}")')

    elif activity_type == "GetMetadata":
        lines.append(f"    # Activity: {activity_name} (GetMetadata)")
        lines.append(f"    # In AWS Glue, use boto3 S3 client to list/check objects")
        lines.append(f'    s3_client = boto3.client("s3")')
        lines.append(f'    response = s3_client.list_objects_v2(Bucket=BUCKET, Prefix=PREFIX)')

    elif activity_type == "Delete":
        lines.append(f"    # Activity: {activity_name} (Delete)")
        lines.append(f'    s3_client = boto3.client("s3")')
        lines.append(f'    s3_client.delete_object(Bucket=BUCKET, Key=OBJECT_KEY)')

    elif activity_type == "Wait":
        wait_secs = activity.get("typeProperties", {}).get("waitTimeInSeconds", 30)
        lines.append(f"    # Activity: {activity_name} (Wait {wait_secs}s)")
        lines.append(f"    import time")
        lines.append(f"    time.sleep({wait_secs})")

    else:
        lines.append(f"    # Activity: {activity_name} (Type: {activity_type})")
        lines.append(f"    # TODO: manually convert this activity type")
        lines.append(f"    pass")

    return "\n".join(lines)


def convert_pipeline_to_glue_script(pipeline_resource: dict) -> str:
    """Convert a single ADF pipeline resource to an AWS Glue PySpark script."""
    properties = pipeline_resource.get("properties", {})
    activities = properties.get("activities", [])
    pipeline_name = _extract_pipeline_name(pipeline_resource)
    parameters = properties.get("parameters", {})
    variables = properties.get("variables", {})

    lines = [
        '"""',
        f"AWS Glue ETL Job: {pipeline_name}",
        f"Converted from Azure Data Factory pipeline.",
        '"""',
        "import sys",
        "import boto3",
        "from awsglue.transforms import *",
        "from awsglue.utils import getResolvedOptions",
        "from pyspark.context import SparkContext",
        "from awsglue.context import GlueContext",
        "from awsglue.job import Job",
        "",
        "",
        "# Initialize Glue context",
        'args = getResolvedOptions(sys.argv, ["JOB_NAME"])',
        "sc = SparkContext()",
        "glueContext = GlueContext(sc)",
        "spark = glueContext.spark_session",
        'job = Job(glueContext)',
        'job.init(args["JOB_NAME"], args)',
        "",
        "# Configuration - update these for your environment",
        'SOURCE_PATH = "s3://your-source-bucket/input/"',
        'SINK_PATH = "s3://your-sink-bucket/output/"',
        'JDBC_URL = "jdbc:sqlserver://your-server:1433;databaseName=your-db"',
        'DB_USER = "admin"',
        'DB_PASSWORD = "changeme"  # Use AWS Secrets Manager in production',
        'BUCKET = "your-bucket"',
        'PREFIX = "your-prefix/"',
        'OBJECT_KEY = "your-key"',
        "",
    ]

    if parameters:
        lines.append("# Pipeline Parameters (from ADF)")
        for param_name, param_def in parameters.items():
            default = param_def.get("defaultValue", "")
            lines.append(f'{param_name} = "{default}"  # Parameter: {param_def.get("type", "String")}')
        lines.append("")

    if variables:
        lines.append("# Pipeline Variables (from ADF)")
        for var_name, var_def in variables.items():
            default = var_def.get("defaultValue", "")
            lines.append(f'{var_name} = "{default}"  # Variable: {var_def.get("type", "String")}')
        lines.append("")

    lines.append("")
    lines.append("def main():")

    if not activities:
        lines.append("    pass")
    else:
        for activity in activities:
            lines.append("")
            lines.append(_map_activity_to_glue(activity))

    lines.append("")
    lines.append("")
    lines.append("main()")
    lines.append('job.commit()')
    lines.append("")

    return "\n".join(lines)


def convert_arm_template(content: str) -> list[dict]:
    """Convert full ARM template to list of Glue job outputs.

    Returns list of dicts with keys: name, script
    """
    parsed = parse_arm_template(content)
    results = []

    if not parsed["pipelines"]:
        # Try treating the whole thing as a single pipeline definition
        if "activities" in parsed["raw"].get("properties", {}):
            name = parsed["raw"].get("name", "pipeline")
            name = re.sub(r"[^a-zA-Z0-9_]", "_", name).lower()
            script = convert_pipeline_to_glue_script(parsed["raw"])
            results.append({"name": name, "script": script})
        else:
            raise ValueError(
                "No pipelines found in the ARM template. "
                "Ensure the JSON contains ADF pipeline resources."
            )
    else:
        for pipeline in parsed["pipelines"]:
            name = _extract_pipeline_name(pipeline)
            script = convert_pipeline_to_glue_script(pipeline)
            results.append({"name": name, "script": script})

    return results
