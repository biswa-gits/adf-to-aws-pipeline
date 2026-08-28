# Assembles per-pipeline AWS Glue deployment bundles (scripts, data, IAM, CloudFormation, README) into a downloadable zip.
# Co-authored with CoCo
"""Deployment bundle builder.

Produces the folder layout the AWS team asked for, one bundle per ADF pipeline
plus a ``_shared`` bundle holding the S3 bucket and the Glue service role that
every job imports::

    adf-glue-deployment/
    |-- README.md                      deploy order + inventory
    |-- conversion_report.json
    |-- _shared/
    |   |-- cloudformation/00-core-bucket-and-role.yaml
    |   |-- iam/glue_trust_policy.json
    |   |-- iam/glue_service_role_permissions.json
    |   `-- README.md
    |-- aws-glue-<pipeline>-job/
    |   |-- scripts/df_<pipeline>.py
    |   |-- data/<seeded files>
    |   |-- iam/<pipeline>-least-privilege-policy.json
    |   |-- cloudformation/<pipeline>-glue-job.yaml
    |   `-- README.md
    `-- _review/<pipeline>.md          only for conversions that failed validation
"""

from __future__ import annotations

import io
import json
import zipfile
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from aws_templates import (
    GLUE_TRUST_POLICY,
    core_permissions_policy_json,
    core_stack_yaml,
    job_policy_json,
    job_stack_yaml,
    script_file_name,
)

ROOT_DIR = "adf-glue-deployment"


@dataclass
class BundleOptions:
    project_name: str = "adf-glue-migration"
    core_stack_name: str = "adf-glue-migration-core"
    bucket_name: str = "REPLACE-WITH-YOUR-BUCKET"
    aws_region: str = "us-east-1"
    secret_prefix: str = "glue/adf/"
    include_failed: bool = True


@dataclass
class BuiltBundle:
    """One pipeline's bundle, as a path -> text mapping for preview and zipping."""

    slug: str
    pipeline_name: str
    directory: str
    files: dict[str, str] = field(default_factory=dict)
    binary_files: dict[str, bytes] = field(default_factory=dict)


# ---------------------------------------------------------------------------
# READMEs
# ---------------------------------------------------------------------------


def _fmt_list(items: list[Any], empty: str = "_none identified_") -> str:
    if not items:
        return empty
    lines = []
    for item in items:
        if isinstance(item, dict):
            name = item.get("name") or item.get("sid") or ""
            kind = item.get("kind") or item.get("resource_kind") or ""
            detail = item.get("details") or item.get("description") or item.get("reason") or ""
            bits = [b for b in (f"`{name}`" if name else "", kind, detail) if b]
            lines.append("- " + " - ".join(bits))
        else:
            lines.append(f"- {item}")
    return "\n".join(lines)


def bundle_readme(
    result: Any,
    options: BundleOptions,
    data_files: list[str],
    data_hints: list[str],
) -> str:
    """Per-bundle README, structured as the five deployment steps."""
    plan = result.plan or {}
    worker = plan.get("worker_config") or {}
    script = script_file_name(result.slug)
    job_name = str(plan.get("glue_job_name") or result.glue_job_name)
    params = plan.get("job_parameters") or []

    param_rows = "\n".join(
        f"| `{p.get('name', '')}` | {p.get('description', '') or '-'} | `{p.get('default', '') or '(set at deploy)'}` |"
        for p in params
        if isinstance(p, dict)
    ) or "| _none_ | - | - |"

    data_section = (
        "\n".join(f"- `data/{name}`" for name in data_files)
        if data_files
        else (
            "No data file was seeded. "
            + (
                f"This job reads: {', '.join('`' + h + '`' for h in data_hints)}. "
                if data_hints
                else ""
            )
            + "Drop the file into `data/` and upload it in step 2."
        )
    )

    status_note = {
        "ok": "Passed syntax and structure validation.",
        "warning": "Passed syntax validation with warnings - review before deploying.",
        "failed": "**Did not pass validation.** Treat the script as a draft.",
    }.get(result.status, "")

    issues = ""
    if result.errors or result.warnings:
        issues = "\n### Validation findings\n\n" + "\n".join(
            f"- {'ERROR' if e in result.errors else 'WARNING'}: {e}"
            for e in (result.errors + result.warnings)
        ) + "\n"

    orchestration = ""
    if plan.get("requires_orchestration"):
        control = ", ".join(f"`{c}`" for c in plan.get("control_flow_activities") or []) or "control flow"
        orchestration = (
            f"\n## Orchestration required\n\n"
            f"The source pipeline uses {control}, which a single Glue job cannot express. "
            f"This bundle deploys the *unit of work*; an orchestrator (Step Functions, MWAA/Airflow, "
            f"or a Glue Workflow) must drive it.\n\n"
            f"{plan.get('orchestration_notes') or ''}\n"
        )

    risks = plan.get("risks") or []
    risk_section = ""
    if risks:
        risk_section = "\n## Confirm before production\n\n" + _fmt_list(risks) + "\n"

    return f"""# {result.bundle_dir}

Glue job **`{job_name}`**, migrated from Azure Data Factory pipeline **`{result.pipeline_name}`**.

{plan.get('description', '')}

- Job type: `{plan.get('job_type', 'glue_etl')}`
- Converted by: `{result.model}` via Snowflake Cortex
- Validation: {status_note}
{issues}
## Contents

```
{result.bundle_dir}/
├── scripts/{script}
├── data/
├── iam/{result.slug}-least-privilege-policy.json
├── cloudformation/{result.slug}-glue-job.yaml
└── README.md
```

## Step 1 - Create the S3 bucket

The bucket is created once by the shared core stack, not per job. If you have not
deployed it yet:

```bash
aws cloudformation deploy \\
  --stack-name {options.core_stack_name} \\
  --template-file ../_shared/cloudformation/00-core-bucket-and-role.yaml \\
  --capabilities CAPABILITY_NAMED_IAM \\
  --parameter-overrides ProjectBucketName={options.bucket_name}
```

## Step 2 - Load the script and data files

```bash
BUCKET={options.bucket_name}

aws s3 cp scripts/{script} s3://$BUCKET/scripts/{script}
aws s3 cp data/ s3://$BUCKET/data/{result.slug}/ --recursive
```

Data files in this bundle:

{data_section}

## Step 3 - IAM role and permissions

The shared Glue service role is created by the core stack and imported here by
name, so no per-job role is required.

`iam/{result.slug}-least-privilege-policy.json` is the least-privilege policy for
*this* job specifically. Replace `<BUCKET_NAME>`, `<AWS_REGION>`,
`<AWS_ACCOUNT_ID>` and `<SECRET_PREFIX>` if you attach it by hand. To let
CloudFormation attach it for you instead:

```bash
--parameter-overrides AttachLeastPrivilegePolicy=true
```

Secrets this job expects in AWS Secrets Manager:

{_fmt_list(plan.get('secrets') or [], '_none - this job uses no credentials_')}

## Step 4 - Configure job parameters

| Parameter | Purpose | Default |
|---|---|---|
{param_rows}

Each row above is also a CloudFormation parameter, so it can be overridden at
deploy time without editing the template.

## Step 5 - Worker configuration

| Setting | Value |
|---|---|
| Glue version | `{worker.get('glue_version', '4.0')}` |
| Worker type | `{worker.get('worker_type', 'G.1X')}` |
| Number of workers | `{worker.get('number_of_workers', 2)}` |
| Timeout (minutes) | `{worker.get('timeout_minutes', 60)}` |
| Max retries | `{worker.get('max_retries', 0)}` |
| Max concurrent runs | `{worker.get('max_concurrent_runs', 1)}` |

## Deploy the job

```bash
aws cloudformation deploy \\
  --stack-name {result.slug}-glue-job \\
  --template-file cloudformation/{result.slug}-glue-job.yaml \\
  --capabilities CAPABILITY_IAM \\
  --parameter-overrides CoreStackName={options.core_stack_name}

aws glue start-job-run --job-name {job_name}
```

## Sources and sinks

**Sources**

{_fmt_list(plan.get('sources') or [])}

**Sinks**

{_fmt_list(plan.get('sinks') or [])}
{orchestration}{risk_section}
---
Generated by **ADF_to_AWS_Glue_App**. Review all generated code and IAM policy
before deploying to a production account.
"""


def shared_readme(options: BundleOptions, bundle_dirs: list[str]) -> str:
    listed = "\n".join(f"- `{d}`" for d in bundle_dirs) or "- _none_"
    return f"""# _shared - deploy this first

Every per-job stack imports this stack's outputs, so it must exist before any
job stack is created.

## Contents

```
_shared/
├── cloudformation/00-core-bucket-and-role.yaml
├── iam/glue_trust_policy.json
├── iam/glue_service_role_permissions.json
└── README.md
```

- **`00-core-bucket-and-role.yaml`** - the S3 bucket (versioned, AES256, public
  access blocked, lifecycle rules on `temp/` and `spark-logs/`) and the shared
  Glue service role.
- **`glue_trust_policy.json`** - the role's trust relationship, allowing
  `glue.amazonaws.com` to assume it. Reference copy; the stack embeds it.
- **`glue_service_role_permissions.json`** - the role's baseline permissions as a
  reference document. Replace `<BUCKET_NAME>`, `<AWS_REGION>`,
  `<AWS_ACCOUNT_ID>` and `<SECRET_PREFIX>` if attaching manually.

## Deploy

```bash
aws cloudformation deploy \\
  --stack-name {options.core_stack_name} \\
  --template-file cloudformation/00-core-bucket-and-role.yaml \\
  --capabilities CAPABILITY_NAMED_IAM \\
  --parameter-overrides \\
      ProjectBucketName={options.bucket_name} \\
      SecretPrefix={options.secret_prefix}
```

Outputs exported for the job stacks:

| Export | Used by job stacks for |
|---|---|
| `{options.core_stack_name}-BucketName` | script location, `--TempDir`, Spark event logs |
| `{options.core_stack_name}-GlueRoleArn` | the Glue job's execution role |
| `{options.core_stack_name}-GlueRoleName` | attaching optional per-job policies |

## Create the secrets

Each JDBC source needs a secret whose name starts with `{options.secret_prefix}`:

```bash
aws secretsmanager create-secret \\
  --name {options.secret_prefix}sqlserver \\
  --secret-string '{{"username":"USER","password":"PASSWORD","host":"HOST","port":1433,"database":"DB"}}'
```

## Job bundles importing this stack

{listed}
"""


def root_readme(results: list[Any], options: BundleOptions, factory: Any, model: str) -> str:
    ok = [r for r in results if r.status == "ok"]
    warned = [r for r in results if r.status == "warning"]
    failed = [r for r in results if r.status == "failed"]

    rows = "\n".join(
        f"| `{r.pipeline_name}` | `{r.bundle_dir}` | "
        f"{(r.plan or {}).get('job_type', '-')} | "
        f"{(r.plan or {}).get('worker_config', {}).get('worker_type', '-')} x"
        f"{(r.plan or {}).get('worker_config', {}).get('number_of_workers', '-')} | "
        f"{'yes' if (r.plan or {}).get('requires_orchestration') else 'no'} | {r.status} |"
        for r in results
    )

    orchestrated = [r for r in results if (r.plan or {}).get("requires_orchestration")]
    orchestration_note = ""
    if orchestrated:
        names = "\n".join(f"- `{r.pipeline_name}` -> `{r.bundle_dir}`" for r in orchestrated)
        orchestration_note = f"""
## Pipelines that need an orchestrator

These source pipelines used ADF control flow (`ForEach`, `IfCondition`, `Until`,
`Switch`, `ExecutePipeline`). Each bundle deploys the unit of work only - you
still need Step Functions, MWAA/Airflow, or a Glue Workflow to drive iteration
and branching. Per-bundle READMEs describe the required behaviour.

{names}
"""

    review_note = ""
    if failed and options.include_failed:
        review_note = f"""
## Needs review before use

{len(failed)} conversion(s) failed automated validation. Their drafts and the
exact validation errors are in `_review/`. Re-run those pipelines in the app with
a stronger model, or fix them by hand.
"""

    return f"""# ADF to AWS Glue - deployment bundles

Generated by **ADF_to_AWS_Glue_App** on {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}.

| | |
|---|---|
| Source factory | `{getattr(factory, 'factory_name', '') or 'unknown'}` |
| Source ARM template(s) | {', '.join(f'`{s}`' for s in getattr(factory, 'source_files', [])) or 'n/a'} |
| Pipelines converted | {len(results)} |
| Clean / warnings / failed | {len(ok)} / {len(warned)} / {len(failed)} |
| Conversion model | `{model}` (Snowflake Cortex) |
| Target | AWS Glue + CloudFormation |

## Deploy order

1. **`_shared/`** - create the S3 bucket and the Glue service role. Once per account/environment.
2. **Per-job bundles** - upload `scripts/` and `data/`, then deploy the job stack. Any order, in parallel if you like.
3. **Orchestration** - wire up the pipelines listed below that need loops or branching.

```bash
cd _shared
aws cloudformation deploy \\
  --stack-name {options.core_stack_name} \\
  --template-file cloudformation/00-core-bucket-and-role.yaml \\
  --capabilities CAPABILITY_NAMED_IAM \\
  --parameter-overrides ProjectBucketName={options.bucket_name}
```

Then for each job bundle, follow its README (steps 1-5).

## Inventory

| ADF pipeline | Bundle | Job type | Workers | Needs orchestrator | Validation |
|---|---|---|---|---|---|
{rows}
{orchestration_note}{review_note}
## What was generated how

- **Glue PySpark scripts** - generated by the `{model}` LLM from the ADF activity
  graph, then validated with `ast.parse` and structural checks, with automatic
  repair rounds on failure.
- **CloudFormation and IAM** - rendered deterministically from the LLM's migration
  plan, not generated as free text, so no stack template can contain an invented
  resource type.
- **Secrets** - never copied out of Azure. Every credential is expected in AWS
  Secrets Manager under the `{options.secret_prefix}` prefix.

## Before production

Every generated script is a strong starting point, not a finished migration.
Confirm: JDBC drivers and connection details, network paths from Glue to your
data stores, partitioning and write modes, and each job's IAM policy.
"""


def review_note(result: Any) -> str:
    plan_text = json.dumps(result.plan, indent=2, default=str) if result.plan else "{}"
    errors = "\n".join(f"- {e}" for e in result.errors) or "- (none recorded)"
    warnings = "\n".join(f"- {w}" for w in result.warnings) or "- (none)"
    return f"""# Needs review: {result.pipeline_name}

Conversion did not pass automated validation after {result.repair_rounds} repair round(s).

- Model: `{result.model}`
- Intended bundle: `{result.bundle_dir}`

## Errors

{errors}

## Warnings

{warnings}

## Migration plan produced by the model

```json
{plan_text}
```

## Draft script

```python
{result.script or '# (empty - the model returned nothing usable)'}
```
"""


# ---------------------------------------------------------------------------
# Assembly
# ---------------------------------------------------------------------------


def build_bundle(
    result: Any,
    options: BundleOptions,
    data_files: dict[str, bytes] | None = None,
    data_hints: list[str] | None = None,
) -> BuiltBundle:
    """Build one pipeline's bundle as an in-memory file map."""
    data_files = data_files or {}
    bundle = BuiltBundle(
        slug=result.slug,
        pipeline_name=result.pipeline_name,
        directory=result.bundle_dir,
    )
    script = script_file_name(result.slug)

    bundle.files[f"scripts/{script}"] = result.script or "# conversion produced no script\n"
    bundle.files[f"iam/{result.slug}-least-privilege-policy.json"] = job_policy_json(result.plan or {})
    bundle.files[f"cloudformation/{result.slug}-glue-job.yaml"] = job_stack_yaml(
        result.plan or {}, result.slug, options.project_name, options.core_stack_name
    )
    bundle.files["README.md"] = bundle_readme(
        result, options, sorted(data_files.keys()), data_hints or []
    )
    bundle.files["plan.json"] = json.dumps(result.plan or {}, indent=2, default=str) + "\n"

    if data_files:
        for name, payload in data_files.items():
            bundle.binary_files[f"data/{name}"] = payload
    else:
        bundle.files["data/.gitkeep"] = (
            "# Place the source data files this job reads here, then upload with:\n"
            f"#   aws s3 cp data/ s3://{options.bucket_name}/data/{result.slug}/ --recursive\n"
        )
    return bundle


def build_zip(
    results: list[Any],
    factory: Any,
    options: BundleOptions,
    model: str,
    data_assignments: dict[str, dict[str, bytes]] | None = None,
    data_hints: dict[str, list[str]] | None = None,
) -> tuple[bytes, dict[str, BuiltBundle]]:
    """Build the full deployment archive.

    Returns ``(zip_bytes, {slug: BuiltBundle})`` so the app can both offer the
    download and preview individual files without rebuilding.

    All pipelines get a full bundle regardless of validation status. Failed ones
    are clearly marked (README, file names) so the user knows they need review,
    but the scripts, CFN templates and IAM policies are still included — a draft
    with one syntax error is more useful than nothing at all.
    """
    data_assignments = data_assignments or {}
    data_hints = data_hints or {}

    bundles: dict[str, BuiltBundle] = {}
    for result in results:
        # Build a full bundle for every pipeline that has at least a plan.
        if not result.plan and not result.script:
            continue
        bundles[result.slug] = build_bundle(
            result,
            options,
            data_files=data_assignments.get(result.slug, {}),
            data_hints=data_hints.get(result.slug, []),
        )

    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:

        def write_text(path: str, text: str) -> None:
            archive.writestr(f"{ROOT_DIR}/{path}", text)

        # Shared core
        write_text(
            "_shared/cloudformation/00-core-bucket-and-role.yaml",
            core_stack_yaml(options.project_name),
        )
        write_text(
            "_shared/iam/glue_trust_policy.json",
            json.dumps(GLUE_TRUST_POLICY, indent=2) + "\n",
        )
        write_text("_shared/iam/glue_service_role_permissions.json", core_permissions_policy_json())
        write_text(
            "_shared/README.md",
            shared_readme(options, [b.directory for b in bundles.values()]),
        )

        # Per-job bundles
        for bundle in bundles.values():
            for rel_path, text in bundle.files.items():
                write_text(f"{bundle.directory}/{rel_path}", text)
            for rel_path, payload in bundle.binary_files.items():
                archive.writestr(f"{ROOT_DIR}/{bundle.directory}/{rel_path}", payload)

        # Drafts that failed validation get a review note as well (the bundle
        # is already included above, so the user has the script + CFN either way).
        failed = [r for r in results if not r.ok]
        if failed and options.include_failed:
            for result in failed:
                write_text(f"_review/{result.slug}.md", review_note(result))

        write_text("README.md", root_readme(results, options, factory, model))
        write_text(
            "conversion_report.json",
            json.dumps(conversion_report(results, factory, options, model), indent=2, default=str) + "\n",
        )

    return buffer.getvalue(), bundles


def conversion_report(
    results: list[Any], factory: Any, options: BundleOptions, model: str
) -> dict[str, Any]:
    """Machine-readable summary of the run."""
    return {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "generator": "ADF_to_AWS_Glue_App",
        "conversion_model": model,
        "source": {
            "factory_name": getattr(factory, "factory_name", ""),
            "arm_templates": list(getattr(factory, "source_files", [])),
            "inventory": factory.counts() if hasattr(factory, "counts") else {},
        },
        "deployment": {
            "project_name": options.project_name,
            "core_stack_name": options.core_stack_name,
            "bucket_name": options.bucket_name,
            "aws_region": options.aws_region,
            "secret_prefix": options.secret_prefix,
        },
        "totals": {
            "converted": len(results),
            "clean": sum(1 for r in results if r.status == "ok"),
            "warnings": sum(1 for r in results if r.status == "warning"),
            "failed": sum(1 for r in results if r.status == "failed"),
            "needs_orchestration": sum(
                1 for r in results if (r.plan or {}).get("requires_orchestration")
            ),
        },
        "pipelines": [
            {
                "adf_pipeline": r.pipeline_name,
                "bundle": r.bundle_dir,
                "glue_job_name": (r.plan or {}).get("glue_job_name", r.glue_job_name),
                "job_type": (r.plan or {}).get("job_type"),
                "worker_config": (r.plan or {}).get("worker_config"),
                "job_parameters": [p.get("name") for p in (r.plan or {}).get("job_parameters", [])],
                "secrets": (r.plan or {}).get("secrets"),
                "requires_orchestration": (r.plan or {}).get("requires_orchestration", False),
                "status": r.status,
                "repair_rounds": r.repair_rounds,
                "errors": r.errors,
                "warnings": r.warnings,
                "elapsed_seconds": round(r.elapsed_seconds, 2),
            }
            for r in results
        ],
    }
