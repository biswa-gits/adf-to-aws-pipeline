# Agentic ADF-to-Glue conversion engine: plans, generates, validates and self-repairs Glue jobs using Snowflake Cortex AI_COMPLETE.
# Co-authored with CoCo
"""Conversion engine.

The engine runs a four-stage agent loop per pipeline:

1. **Plan**    - the model reads the redacted ADF pipeline context and emits a
   structured migration plan (sources, sinks, job parameters, worker sizing,
   the IAM actions the job will need).
2. **Generate** - the model writes the Glue 4.0/5.0 PySpark script from that plan
   plus the raw activity slice.
3. **Validate** - deterministic gates in Python: ``ast.parse`` for syntax, then
   structural checks for the Glue boilerplate that must be present.
4. **Repair**  - failures are fed back to the model with the exact error text,
   up to ``max_repair_rounds`` times.

Only the Python script is model-generated. CloudFormation and IAM documents are
rendered deterministically from the plan (see ``aws_templates``) because a
hallucinated resource type in a stack template fails far more expensively than a
slightly awkward line of PySpark.
"""

from __future__ import annotations

import ast
import json
import re
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from typing import Any, Callable, Iterable

# Models confirmed available on this account/region. The app probes these at
# runtime rather than trusting the list, because Cortex model availability
# changes and varies by region.
CANDIDATE_MODELS = [
    "claude-sonnet-4-5",
    "claude-haiku-4-5",
    "openai-gpt-5",
    "openai-gpt-5-mini",
    "claude-opus-4-5",
    "openai-gpt-5.1",
    "llama3.3-70b",
    "mistral-large2",
]

DEFAULT_MODEL = "openai-gpt-5-mini"

GLUE_VERSIONS = ["4.0", "5.0", "3.0"]
WORKER_TYPES = ["G.1X", "G.2X", "G.4X", "G.8X", "G.025X"]

# Boilerplate every generated Glue script must contain. Missing entries are
# warnings, not hard failures - a Lookup-only job legitimately may not write.
_REQUIRED_SNIPPETS = {
    "getResolvedOptions": "Glue argument parsing (getResolvedOptions)",
    "GlueContext": "GlueContext construction",
    "job.init": "Job bookmark initialisation (job.init)",
    "job.commit": "Job commit (job.commit)",
}


# ---------------------------------------------------------------------------
# Result types
# ---------------------------------------------------------------------------


@dataclass
class ConversionResult:
    pipeline_name: str
    slug: str
    bundle_dir: str
    glue_job_name: str
    plan: dict[str, Any] = field(default_factory=dict)
    script: str = ""
    status: str = "pending"  # ok | warning | failed
    errors: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    repair_rounds: int = 0
    model: str = ""
    elapsed_seconds: float = 0.0
    raw_plan_text: str = ""

    @property
    def ok(self) -> bool:
        return self.status in ("ok", "warning")


# ---------------------------------------------------------------------------
# Cortex plumbing
# ---------------------------------------------------------------------------


class CortexClient:
    """Thin wrapper over ``AI_COMPLETE`` with bound parameters.

    The model name is always taken from an allowlist and the prompt is always a
    bound parameter, so no user- or template-controlled text is ever concatenated
    into SQL.
    """

    def __init__(self, session: Any, allowed_models: Iterable[str] | None = None) -> None:
        self._session = session
        self._allowed = set(allowed_models or CANDIDATE_MODELS)

    def complete(self, model: str, prompt: str) -> str:
        if model not in self._allowed:
            raise ValueError(f"Model {model!r} is not in the allowlist.")
        rows = self._session.sql(
            "SELECT AI_COMPLETE(?, ?) AS RESPONSE", params=[model, prompt]
        ).collect()
        if not rows:
            return ""
        row = rows[0]
        # Snowpark Row objects may be indexed by position or by name depending
        # on version; try both to avoid breaking on upgrades.
        try:
            value = row["RESPONSE"]
        except (KeyError, TypeError, IndexError):
            try:
                value = row[0]
            except (IndexError, TypeError):
                return ""
        if value is None:
            return ""
        text = str(value)
        # AI_COMPLETE wraps the model output in a JSON string (outer double
        # quotes with escaped newlines and inner quotes). Unwrap repeatedly
        # until the result is no longer a JSON string literal.
        for _ in range(3):
            if not (text.startswith('"') and text.endswith('"')):
                break
            try:
                unwrapped = json.loads(text)
                if isinstance(unwrapped, str):
                    text = unwrapped
                else:
                    break
            except (json.JSONDecodeError, ValueError):
                break
        return text

    def probe(self, model: str) -> tuple[bool, str]:
        """Cheap availability check for the sidebar model picker."""
        try:
            reply = self.complete(model, "Reply with only: OK")
        except Exception as exc:  # noqa: BLE001 - surfaced verbatim to the user
            return False, _short_error(exc)
        return bool(reply.strip()), reply.strip()[:40]


def _short_error(exc: Exception) -> str:
    text = " ".join(str(exc).split())
    return text[:300]


def probe_models(session: Any, models: Iterable[str] | None = None) -> dict[str, dict[str, Any]]:
    """Probe each candidate model once; returns ``{model: {available, detail}}``."""
    candidates = list(models or CANDIDATE_MODELS)
    client = CortexClient(session, allowed_models=candidates)
    results: dict[str, dict[str, Any]] = {}
    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = {pool.submit(client.probe, m): m for m in candidates}
        for future in as_completed(futures):
            model = futures[future]
            try:
                available, detail = future.result()
            except Exception as exc:  # noqa: BLE001
                available, detail = False, _short_error(exc)
            results[model] = {"available": available, "detail": detail}
    return {m: results.get(m, {"available": False, "detail": "not probed"}) for m in candidates}


# ---------------------------------------------------------------------------
# Response cleaning
# ---------------------------------------------------------------------------

_FENCE_RE = re.compile(r"^\s*```[a-zA-Z0-9_+-]*\s*\n(.*?)\n?\s*```\s*$", re.DOTALL)


def strip_code_fence(text: str) -> str:
    """Remove wrapping markdown fences and JSON string encoding, repeatedly."""
    if not text:
        return ""

    working = text.strip()

    # Unwrap up to 3 layers of JSON string encoding and/or markdown fences.
    for _ in range(3):
        # JSON string layer: the response is wrapped in literal " quotes with
        # escaped newlines and inner quotes.
        if working.startswith('"') and working.endswith('"'):
            try:
                decoded = json.loads(working)
                if isinstance(decoded, str):
                    working = decoded.strip()
                    continue
            except (json.JSONDecodeError, ValueError):
                pass

        # Escaped-newline decode: if the text is effectively one long line but
        # contains literal \n (two chars: backslash + n), the model emitted
        # escaped newlines. Decode BEFORE fence matching so that fences on
        # escaped lines are recognised.
        if working.count("\n") < 5 and "\\n" in working and len(working) > 100:
            working = (
                working
                .replace("\\n", "\n")
                .replace("\\t", "\t")
                .replace('\\"', '"')
                .replace("\\'", "'")
            )
            # After decoding, loop again to try fence/JSON stripping on the
            # now-multiline text.
            continue

        # Markdown fence layer.
        match = _FENCE_RE.match(working)
        if match:
            working = match.group(1).strip()
            continue

        # Opening fence without a matching close.
        if working.startswith("```"):
            lines = working.split("\n")[1:]
            while lines and lines[-1].strip().startswith("```"):
                lines.pop()
            candidate = "\n".join(lines).strip()
            if candidate:
                working = candidate
                continue

        # Nothing left to strip.
        break

    return working


def extract_json(text: str) -> dict[str, Any]:
    """Best-effort JSON object extraction from a model response."""
    candidate = strip_code_fence(text).strip()
    if not candidate:
        raise ValueError("empty response")

    parsed: Any = None
    try:
        parsed = json.loads(candidate)
    except json.JSONDecodeError:
        parsed = None

    # Some transports hand back a JSON *string* containing the real payload
    # (double-encoded). Unwrap up to a couple of layers before giving up.
    for _ in range(2):
        if not isinstance(parsed, str):
            break
        inner = strip_code_fence(parsed).strip()
        try:
            parsed = json.loads(inner)
        except json.JSONDecodeError:
            candidate = inner
            parsed = None
            break

    if isinstance(parsed, dict):
        return parsed

    # Fall back to the outermost balanced brace span.
    start = candidate.find("{")
    end = candidate.rfind("}")
    if start == -1 or end <= start:
        raise ValueError("no JSON object found in response")
    result = json.loads(candidate[start : end + 1])
    if not isinstance(result, dict):
        raise ValueError("expected a JSON object at the top level")
    return result


# ---------------------------------------------------------------------------
# Prompts
# ---------------------------------------------------------------------------

_PLAN_SYSTEM = """You are a senior cloud data engineer migrating Azure Data Factory to AWS Glue.
You will be given one ADF pipeline, exported from an ARM template and redacted of all secrets.
Produce a migration PLAN as a single JSON object. Output JSON only - no prose, no markdown fence.

JSON schema (use exactly these keys):
{
  "glue_job_name": "kebab-case job name",
  "job_type": "glue_etl" | "glue_pyspark",
  "description": "one or two sentences",
  "sources": [{"name": "...", "kind": "jdbc_sqlserver|jdbc_mysql|jdbc_postgres|s3_csv|s3_json|s3_parquet|s3_binary|other", "details": "how to read it"}],
  "sinks":   [{"name": "...", "kind": "jdbc_sqlserver|jdbc_mysql|jdbc_postgres|s3_csv|s3_json|s3_parquet|s3_binary|other", "write_mode": "overwrite|append", "details": "how to write it"}],
  "job_parameters": [{"name": "--SOURCE_PATH", "description": "...", "default": "s3://BUCKET/prefix/"}],
  "secrets": [{"name": "glue/adf/<system>", "description": "what it holds"}],
  "worker_config": {"glue_version": "4.0", "worker_type": "G.1X", "number_of_workers": 2, "timeout_minutes": 60, "max_retries": 0, "max_concurrent_runs": 1},
  "iam_permissions": [{"sid": "AlphanumericSid", "actions": ["s3:GetObject"], "resource_kind": "data_bucket|scripts_bucket|secrets|glue_catalog|logs|kms", "reason": "..."}],
  "requires_orchestration": true,
  "orchestration_notes": "how ForEach/If/Until map to Step Functions or Airflow, or empty string",
  "expected_data_files": ["product.csv"],
  "risks": ["anything a human must confirm before running in production"]
}

Rules:
- Azure mappings: Azure SQL Database / SQL Server -> JDBC via Secrets Manager. ADLS Gen2 / Blob -> S3.
  DelimitedText -> CSV, Json -> JSON, Parquet -> Parquet, Binary -> raw copy.
- Every credential must come from AWS Secrets Manager. Never plan for inline passwords.
- Size workers from the real data movement: a single-table copy is G.1X / 2 workers.
  Only exceed 5 workers if the pipeline joins, aggregates, or handles many partitions.
- iam_permissions must be least-privilege: list only actions the job actually performs.
- If the pipeline is only control flow (ForEach / If / Until / ExecutePipeline) with no data
  movement of its own, still emit a plan, set requires_orchestration true, and explain in
  orchestration_notes which child jobs the orchestrator must invoke.
- expected_data_files: file names this job reads that a human may want to seed into data/.
"""

_CODE_SYSTEM = """You are a senior AWS Glue engineer. Write ONE complete AWS Glue PySpark script.
Output raw Python only. No markdown fence, no explanation before or after the code.

Hard requirements:
- Start with a docstring naming the source ADF pipeline.
- Use: import sys; from awsglue.transforms import *; from awsglue.utils import getResolvedOptions;
  from awsglue.context import GlueContext; from awsglue.job import Job; from pyspark.context import SparkContext.
- Parse arguments with getResolvedOptions(sys.argv, [...]) listing JOB_NAME plus every parameter in the plan
  (without the leading '--').
- Create SparkContext, GlueContext, spark session, Job; call job.init(args["JOB_NAME"], args).
- End with job.commit().
- Read database credentials from AWS Secrets Manager using boto3 and json.loads - never inline a password.
  Use a helper function get_secret(secret_name, region) and cache it in a module-level dict.
- Use Python logging (logging.getLogger) for step boundaries and row counts, not print().
- One clearly commented section per ADF activity, using the activity name from the plan.
- For control-flow activities that cannot live inside a single Glue job (ForEach, IfCondition, Until,
  ExecutePipeline), do NOT fake them. Emit a clearly marked ORCHESTRATION block: a comment explaining
  what the orchestrator must do, and make the script handle a single unit of work driven by job parameters.
- Wrap the main body in try/except, log the exception, and re-raise so Glue marks the run failed.
- The code must be valid Python 3 and must parse with ast.parse.
"""

_REPAIR_SYSTEM = """You are fixing an AWS Glue PySpark script that failed automated validation.
Output the corrected, complete Python file only. No markdown fence, no commentary.
Keep the original structure and intent; change only what is needed to clear the reported problems.
"""


def _json_block(label: str, payload: Any, limit: int = 24000) -> str:
    text = json.dumps(payload, indent=2, default=str)
    if len(text) > limit:
        text = text[:limit] + "\n... (truncated for prompt size)"
    return f"### {label}\n```json\n{text}\n```\n"


def build_plan_prompt(context: dict[str, Any]) -> str:
    return f"{_PLAN_SYSTEM}\n{_json_block('ADF pipeline', context)}\nReturn the JSON plan now."


def build_code_prompt(context: dict[str, Any], plan: dict[str, Any]) -> str:
    return (
        f"{_CODE_SYSTEM}\n"
        f"{_json_block('Migration plan', plan)}"
        f"{_json_block('ADF pipeline (source of truth)', context, limit=16000)}"
        "Write the Glue script now."
    )


def build_repair_prompt(script: str, problems: list[str]) -> str:
    bullets = "\n".join(f"- {p}" for p in problems)
    return (
        f"{_REPAIR_SYSTEM}\n### Validation problems\n{bullets}\n\n"
        f"### Current script\n```python\n{script}\n```\n\nReturn the corrected script now."
    )


# ---------------------------------------------------------------------------
# Deterministic validation gates
# ---------------------------------------------------------------------------


def validate_script(script: str) -> tuple[list[str], list[str]]:
    """Return ``(errors, warnings)`` for a generated Glue script."""
    errors: list[str] = []
    warnings: list[str] = []

    if not script.strip():
        return ["Model returned an empty script."], []

    try:
        ast.parse(script)
    except SyntaxError as exc:
        errors.append(f"SyntaxError on line {exc.lineno}: {exc.msg}")
    except ValueError as exc:  # e.g. null bytes
        errors.append(f"Script could not be parsed: {exc}")

    for snippet, label in _REQUIRED_SNIPPETS.items():
        if snippet not in script:
            warnings.append(f"Missing {label}.")

    if re.search(r"```", script):
        errors.append("Script still contains a markdown code fence.")

    # Credential smells: a quoted assignment to a password-ish name.
    leak = re.search(
        r"""(?i)\b(password|pwd|secret_key|access_key|account_key)\b\s*=\s*["'][^"']{3,}["']""",
        script,
    )
    if leak and "get_secret" not in leak.group(0):
        warnings.append(
            f"Possible hard-coded credential near: {leak.group(0)[:60]!r} - review before deploying."
        )

    return errors, warnings


def normalise_plan(plan: dict[str, Any], pipeline: Any) -> dict[str, Any]:
    """Fill gaps and clamp anything the model got wrong in the plan."""
    out = dict(plan)

    out["glue_job_name"] = str(out.get("glue_job_name") or pipeline.glue_job_name)
    out["source_adf_pipeline"] = pipeline.name
    if out.get("job_type") not in ("glue_etl", "glue_pyspark"):
        out["job_type"] = pipeline.job_kind if pipeline.job_kind != "orchestration_only" else "glue_etl"

    for key in ("sources", "sinks", "job_parameters", "secrets", "iam_permissions", "risks", "expected_data_files"):
        value = out.get(key)
        out[key] = value if isinstance(value, list) else []

    worker = out.get("worker_config")
    worker = worker if isinstance(worker, dict) else {}
    glue_version = str(worker.get("glue_version", "4.0"))
    worker_type = str(worker.get("worker_type", "G.1X"))
    out["worker_config"] = {
        "glue_version": glue_version if glue_version in GLUE_VERSIONS else "4.0",
        "worker_type": worker_type if worker_type in WORKER_TYPES else "G.1X",
        "number_of_workers": _clamp_int(worker.get("number_of_workers"), 2, 2, 100),
        "timeout_minutes": _clamp_int(worker.get("timeout_minutes"), 60, 5, 2880),
        "max_retries": _clamp_int(worker.get("max_retries"), 0, 0, 10),
        "max_concurrent_runs": _clamp_int(worker.get("max_concurrent_runs"), 1, 1, 50),
    }

    # The parser knows the ground truth about control flow; trust it over the model.
    out["requires_orchestration"] = bool(
        out.get("requires_orchestration") or pipeline.requires_orchestration
    )
    out["control_flow_activities"] = pipeline.control_flow_types
    out.setdefault("orchestration_notes", "")

    # Normalise job parameter names to Glue's --NAME form.
    params: list[dict[str, Any]] = []
    seen: set[str] = set()
    for entry in out["job_parameters"]:
        if isinstance(entry, str):
            entry = {"name": entry}
        if not isinstance(entry, dict):
            continue
        raw = str(entry.get("name", "")).strip()
        if not raw:
            continue
        name = raw if raw.startswith("--") else f"--{raw}"
        if name in ("--JOB_NAME", "--job-name") or name in seen:
            continue
        seen.add(name)
        params.append(
            {
                "name": name,
                "description": str(entry.get("description", "")),
                "default": str(entry.get("default", "")),
            }
        )
    out["job_parameters"] = params
    return out


def _clamp_int(value: Any, fallback: int, low: int, high: int) -> int:
    try:
        number = int(value)
    except (TypeError, ValueError):
        return fallback
    return max(low, min(high, number))


# ---------------------------------------------------------------------------
# The agent loop
# ---------------------------------------------------------------------------


def _ensure_real_newlines(script: str) -> str:
    """Guarantee a script string has real newline characters, not literal \\n.

    AI_COMPLETE sometimes returns the entire script as a JSON-escaped string:
    literal two-character ``\\n`` instead of 0x0A, ``\\"`` instead of ``"``, etc.
    This is a last-resort decoder that fires when the text is clearly still
    escaped.
    """
    if not script:
        return script

    real_newlines = script.count("\n")
    literal_nl = script.count("\\n")
    literal_quote = script.count('\\"')

    # Signature of a JSON-escaped string that lost its outer quotes:
    # very few real newlines, many escaped newlines, often escaped quotes too.
    needs_decode = (
        (real_newlines < 5 and literal_nl > 3)
        or (literal_nl > 5 and literal_quote > 2)
    )

    if needs_decode:
        # Try json.loads with wrapping quotes first — this handles ALL JSON
        # escape sequences correctly (\\, \/, \uXXXX, etc.) without breaking
        # regex patterns that legitimately contain backslashes.
        try:
            decoded = json.loads('"' + script + '"')
            if isinstance(decoded, str) and decoded.count("\n") > real_newlines:
                return decoded
        except (json.JSONDecodeError, ValueError):
            pass

        # Fallback: manual replacement for the common cases.
        script = (
            script
            .replace("\\n", "\n")
            .replace("\\t", "\t")
            .replace('\\"', '"')
            .replace("\\'", "'")
            .replace("\\\\", "\\")
        )

    return script


def convert_pipeline(
    client: CortexClient,
    model: str,
    pipeline: Any,
    context: dict[str, Any],
    max_repair_rounds: int = 2,
) -> ConversionResult:
    """Run plan -> generate -> validate -> repair for a single pipeline."""
    started = time.time()
    result = ConversionResult(
        pipeline_name=pipeline.name,
        slug=pipeline.slug,
        bundle_dir=pipeline.bundle_dir,
        glue_job_name=pipeline.glue_job_name,
        model=model,
    )

    # --- Stage 1: plan -----------------------------------------------------
    try:
        raw_plan = client.complete(model, build_plan_prompt(context))
        result.raw_plan_text = raw_plan
        plan = extract_json(raw_plan)
    except Exception as exc:  # noqa: BLE001
        result.status = "failed"
        result.errors.append(f"Planning stage failed: {_short_error(exc)}")
        result.elapsed_seconds = time.time() - started
        return result

    result.plan = normalise_plan(plan, pipeline)

    # --- Stage 2: generate -------------------------------------------------
    try:
        script = strip_code_fence(client.complete(model, build_code_prompt(context, result.plan)))
    except Exception as exc:  # noqa: BLE001
        result.status = "failed"
        result.errors.append(f"Code generation failed: {_short_error(exc)}")
        result.elapsed_seconds = time.time() - started
        return result

    # Final safety: guarantee the script has real newlines. If it's still a
    # single long line with literal \n sequences, decode them unconditionally.
    script = _ensure_real_newlines(script)

    # --- Stages 3 & 4: validate, then repair on failure --------------------
    errors, warnings = validate_script(script)
    rounds = 0
    while errors and rounds < max_repair_rounds:
        rounds += 1
        try:
            repaired = strip_code_fence(
                client.complete(model, build_repair_prompt(script, errors + warnings))
            )
        except Exception as exc:  # noqa: BLE001
            errors.append(f"Repair round {rounds} call failed: {_short_error(exc)}")
            break
        if not repaired.strip():
            errors.append(f"Repair round {rounds} returned an empty script.")
            break
        script = _ensure_real_newlines(repaired)
        errors, warnings = validate_script(script)

    result.script = script
    result.repair_rounds = rounds
    result.errors = errors
    result.warnings = warnings
    result.status = "failed" if errors else ("warning" if warnings else "ok")
    result.elapsed_seconds = time.time() - started
    return result


def convert_many(
    session: Any,
    model: str,
    jobs: list[tuple[Any, dict[str, Any]]],
    max_repair_rounds: int = 2,
    concurrency: int = 4,
    on_done: Callable[[ConversionResult, int, int], None] | None = None,
) -> list[ConversionResult]:
    """Convert many pipelines concurrently, reporting progress from the caller's thread.

    ``jobs`` is a list of ``(pipeline, context)`` pairs. ``on_done`` is invoked in
    the calling thread as each result lands, so Streamlit widgets stay happy.
    """
    client = CortexClient(session, allowed_models=[model])
    total = len(jobs)
    results: list[ConversionResult] = []
    if total == 0:
        return results

    workers = max(1, min(int(concurrency), 8, total))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {
            pool.submit(convert_pipeline, client, model, pipeline, context, max_repair_rounds): pipeline
            for pipeline, context in jobs
        }
        for index, future in enumerate(as_completed(futures), start=1):
            pipeline = futures[future]
            try:
                result = future.result()
            except Exception as exc:  # noqa: BLE001 - never lose a pipeline
                result = ConversionResult(
                    pipeline_name=pipeline.name,
                    slug=pipeline.slug,
                    bundle_dir=pipeline.bundle_dir,
                    glue_job_name=pipeline.glue_job_name,
                    model=model,
                    status="failed",
                    errors=[f"Unexpected engine error: {_short_error(exc)}"],
                )
            results.append(result)
            if on_done is not None:
                on_done(result, index, total)

    # Stable, human-friendly ordering for the results table.
    order = {pipeline.name: i for i, (pipeline, _) in enumerate(jobs)}
    results.sort(key=lambda r: order.get(r.pipeline_name, 0))
    return results
