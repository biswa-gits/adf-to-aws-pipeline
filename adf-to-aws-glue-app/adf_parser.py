# Parses an Azure Data Factory ARM template export into a normalised inventory of pipelines, datasets, linked services and dataflows.
# Co-authored with CoCo
"""ADF ARM template parser.

The Azure portal "Export ARM template" button produces a zip containing
``ARMTemplateForFactory.json`` (plus a parameters file). That template holds every
factory object as an entry in ``resources``, with names wrapped in ARM expressions
such as ``[concat(parameters('factoryName'), '/PL_Copy_Customer')]``.

This module flattens that into plain Python structures the conversion engine can
reason about, and redacts anything that looks like a credential before it is ever
put in an LLM prompt.
"""

from __future__ import annotations

import io
import json
import re
import zipfile
from dataclasses import dataclass, field
from typing import Any

# ---------------------------------------------------------------------------
# ADF activity taxonomy
# ---------------------------------------------------------------------------

#: Activity types that express control flow rather than data movement. Their
#: presence means the pipeline needs an orchestrator (Airflow / Step Functions /
#: Glue Workflow) in addition to one or more Glue jobs.
CONTROL_FLOW_ACTIVITIES = {
    "ForEach",
    "IfCondition",
    "Switch",
    "Until",
    "ExecutePipeline",
    "Filter",
    "Wait",
    "WebHook",
    "Validation",
}

#: Activity types that move or transform data and therefore map onto Glue.
DATA_ACTIVITIES = {
    "Copy",
    "ExecuteDataFlow",
    "Lookup",
    "GetMetadata",
    "SqlServerStoredProcedure",
    "Script",
    "Delete",
    "AzureFunctionActivity",
    "DatabricksNotebook",
    "HDInsightSpark",
}

#: Containers whose nested activities must be walked to find the real work.
#: Switch ``cases`` / ``defaultActivities`` are handled separately so that cases
#: are emitted before the default branch.
_NESTED_KEYS = (
    "activities",
    "ifTrueActivities",
    "ifFalseActivities",
)

#: Every container key, including the Switch-specific ones. Used when trimming
#: an activity for the LLM prompt.
_ALL_NESTED_KEYS = _NESTED_KEYS + ("defaultActivities", "cases")

#: Property names whose values must never leave the account in a prompt.
_SECRET_HINTS = (
    "password",
    "secret",
    "accountkey",
    "sasuri",
    "sastoken",
    "credential",
    "accesskey",
    "privatekey",
    "token",
    "connectionstring",
    "pwd",
)

_REDACTED = "<REDACTED>"


# ---------------------------------------------------------------------------
# ARM name / expression helpers
# ---------------------------------------------------------------------------


def arm_name(raw: Any) -> str:
    """Extract the bare object name from an ARM ``name`` value.

    ``[concat(parameters('factoryName'), '/PL_Copy_Customer')]`` -> ``PL_Copy_Customer``
    """
    if not isinstance(raw, str):
        return str(raw)
    text = raw.strip()
    if not text.startswith("["):
        return text.split("/")[-1].strip()

    literals = re.findall(r"'([^']*)'", text)
    # Drop ARM parameter/variable identifiers - only string literals contribute
    # to the object path. ``factoryName`` is the conventional one, but any
    # literal that is immediately preceded by ``parameters(`` is an identifier.
    identifiers = set(re.findall(r"(?:parameters|variables)\(\s*'([^']*)'\s*\)", text))
    parts = [lit for lit in literals if lit not in identifiers]
    joined = "".join(parts).strip("/")
    if not joined:
        return text
    return joined.split("/")[-1].strip()


def short_type(raw: Any) -> str:
    """``Microsoft.DataFactory/factories/pipelines`` -> ``pipelines``."""
    if not isinstance(raw, str):
        return ""
    return raw.rstrip("/").split("/")[-1]


def slugify(name: str) -> str:
    """Turn an ADF object name into a lowercase, AWS-friendly slug."""
    slug = re.sub(r"[^0-9a-zA-Z]+", "-", str(name)).strip("-").lower()
    slug = re.sub(r"-{2,}", "-", slug)
    return slug or "unnamed"


def _ref_name(node: Any) -> str | None:
    """Pull ``referenceName`` out of an ADF *Reference object."""
    if isinstance(node, dict):
        ref = node.get("referenceName")
        if isinstance(ref, str) and ref:
            return ref
    return None


# ---------------------------------------------------------------------------
# Redaction
# ---------------------------------------------------------------------------


def _looks_secret(key: str) -> bool:
    flat = re.sub(r"[^a-z]", "", str(key).lower())
    return any(hint in flat for hint in _SECRET_HINTS)


def _extract_conn_hints(value: str) -> dict[str, str]:
    """Pull non-sensitive server/database hints out of a connection string.

    The endpoint names are genuinely useful for generating a JDBC URL comment,
    while the credentials in the same string are not. Only literal values are
    kept - anything referencing an Azure Key Vault or ARM parameter is skipped.
    """
    hints: dict[str, str] = {}
    if not isinstance(value, str) or "@Microsoft.KeyVault" in value:
        return hints
    patterns = {
        "server": r"(?:data source|server|addr(?:ess)?)\s*=\s*([^;]+)",
        "database": r"(?:initial catalog|database)\s*=\s*([^;]+)",
        "account": r"AccountName\s*=\s*([^;]+)",
    }
    for label, pattern in patterns.items():
        match = re.search(pattern, value, re.IGNORECASE)
        if match:
            candidate = match.group(1).strip()
            if candidate and not candidate.startswith("@"):
                hints[label] = candidate
    return hints


def redact(node: Any) -> Any:
    """Deep-copy ``node`` with credential-bearing leaves replaced."""
    if isinstance(node, dict):
        out: dict[str, Any] = {}
        for key, value in node.items():
            if _looks_secret(key):
                if isinstance(value, str):
                    hints = _extract_conn_hints(value)
                    out[key] = _REDACTED
                    for hint_key, hint_value in hints.items():
                        out.setdefault(f"{hint_key}Hint", hint_value)
                else:
                    out[key] = _REDACTED
            else:
                out[key] = redact(value)
        return out
    if isinstance(node, list):
        return [redact(item) for item in node]
    return node


# ---------------------------------------------------------------------------
# Data model
# ---------------------------------------------------------------------------


@dataclass
class Pipeline:
    name: str
    slug: str
    properties: dict[str, Any]
    activities: list[dict[str, Any]] = field(default_factory=list)
    activity_types: list[str] = field(default_factory=list)
    dataset_refs: list[str] = field(default_factory=list)
    dataflow_refs: list[str] = field(default_factory=list)
    linked_service_refs: list[str] = field(default_factory=list)
    child_pipeline_refs: list[str] = field(default_factory=list)
    parameters: dict[str, Any] = field(default_factory=dict)
    variables: dict[str, Any] = field(default_factory=dict)
    folder: str = ""

    @property
    def control_flow_types(self) -> list[str]:
        return sorted({t for t in self.activity_types if t in CONTROL_FLOW_ACTIVITIES})

    @property
    def requires_orchestration(self) -> bool:
        return bool(self.control_flow_types)

    @property
    def job_kind(self) -> str:
        """Coarse routing hint: which flavour of Glue job this becomes."""
        if "ExecuteDataFlow" in self.activity_types or self.dataflow_refs:
            return "glue_pyspark"
        if any(t in DATA_ACTIVITIES for t in self.activity_types):
            return "glue_etl"
        return "orchestration_only"

    @property
    def bundle_dir(self) -> str:
        return f"aws-glue-{self.slug}-job"

    @property
    def glue_job_name(self) -> str:
        return f"adf-{self.slug}"


@dataclass
class Factory:
    factory_name: str = ""
    pipelines: dict[str, Pipeline] = field(default_factory=dict)
    datasets: dict[str, dict[str, Any]] = field(default_factory=dict)
    linked_services: dict[str, dict[str, Any]] = field(default_factory=dict)
    dataflows: dict[str, dict[str, Any]] = field(default_factory=dict)
    triggers: dict[str, dict[str, Any]] = field(default_factory=dict)
    integration_runtimes: dict[str, dict[str, Any]] = field(default_factory=dict)
    managed_vnets: dict[str, dict[str, Any]] = field(default_factory=dict)
    source_files: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)

    def counts(self) -> dict[str, int]:
        return {
            "pipelines": len(self.pipelines),
            "datasets": len(self.datasets),
            "linked_services": len(self.linked_services),
            "dataflows": len(self.dataflows),
            "triggers": len(self.triggers),
        }


# ---------------------------------------------------------------------------
# Activity walking
# ---------------------------------------------------------------------------


def _walk_activities(activities: Any, depth: int = 0, path: str = "") -> list[dict[str, Any]]:
    """Flatten ADF activities, descending into every container type.

    Each returned entry keeps ``_depth`` and ``_path`` so the generator knows
    whether the activity sat inside a loop or a conditional branch.
    """
    flat: list[dict[str, Any]] = []
    if not isinstance(activities, list):
        return flat

    for activity in activities:
        if not isinstance(activity, dict):
            continue
        name = str(activity.get("name", "unnamed"))
        here = f"{path}/{name}" if path else name
        entry = dict(activity)
        entry["_depth"] = depth
        entry["_path"] = here
        flat.append(entry)

        type_props = activity.get("typeProperties")
        if isinstance(type_props, dict):
            for key in _NESTED_KEYS:
                if key in type_props:
                    flat.extend(_walk_activities(type_props[key], depth + 1, here))
            # Switch activity: cases is a list of {value, activities}, then the
            # default branch last.
            cases = type_props.get("cases")
            if isinstance(cases, list):
                for case in cases:
                    if isinstance(case, dict):
                        label = str(case.get("value", "case"))
                        flat.extend(
                            _walk_activities(case.get("activities"), depth + 1, f"{here}[{label}]")
                        )
            if "defaultActivities" in type_props:
                flat.extend(
                    _walk_activities(type_props["defaultActivities"], depth + 1, f"{here}[default]")
                )
    return flat


def _collect_refs(activities: list[dict[str, Any]]) -> dict[str, list[str]]:
    """Gather dataset / dataflow / linked service / child pipeline references."""
    datasets: list[str] = []
    dataflows: list[str] = []
    linked: list[str] = []
    children: list[str] = []

    def visit(node: Any) -> None:
        if isinstance(node, dict):
            ref_type = node.get("type")
            ref_name = _ref_name(node)
            if ref_name:
                if ref_type == "DatasetReference":
                    datasets.append(ref_name)
                elif ref_type == "DataFlowReference":
                    dataflows.append(ref_name)
                elif ref_type == "LinkedServiceReference":
                    linked.append(ref_name)
                elif ref_type == "PipelineReference":
                    children.append(ref_name)
            for value in node.values():
                visit(value)
        elif isinstance(node, list):
            for item in node:
                visit(item)

    for activity in activities:
        visit(activity)

    dedupe = lambda seq: sorted(dict.fromkeys(seq))  # noqa: E731 - preserve order-free dedupe
    return {
        "datasets": dedupe(datasets),
        "dataflows": dedupe(dataflows),
        "linked_services": dedupe(linked),
        "children": dedupe(children),
    }


# ---------------------------------------------------------------------------
# Entry points
# ---------------------------------------------------------------------------


def load_templates(uploads: list[tuple[str, bytes]]) -> tuple[list[dict[str, Any]], list[str], list[str]]:
    """Turn uploaded ``.json`` / ``.zip`` bytes into ARM template dicts.

    Returns ``(templates, source_file_names, warnings)``.
    """
    templates: list[dict[str, Any]] = []
    names: list[str] = []
    warnings: list[str] = []

    def add_json(label: str, payload: bytes) -> None:
        try:
            parsed = json.loads(payload.decode("utf-8-sig"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            warnings.append(f"{label}: not valid JSON ({exc}).")
            return
        if not isinstance(parsed, dict):
            warnings.append(f"{label}: expected a JSON object at the top level.")
            return
        if "resources" not in parsed:
            # The parameters file that ships alongside the template has no
            # resources - skip it quietly rather than failing the upload.
            if "parameters" in parsed and "contentVersion" in parsed:
                warnings.append(f"{label}: looks like an ARM *parameters* file - skipped.")
            else:
                warnings.append(f"{label}: no 'resources' array found - skipped.")
            return
        templates.append(parsed)
        names.append(label)

    for filename, payload in uploads:
        lower = filename.lower()
        if lower.endswith(".zip"):
            try:
                with zipfile.ZipFile(io.BytesIO(payload)) as archive:
                    members = [m for m in archive.namelist() if m.lower().endswith(".json")]
                    if not members:
                        warnings.append(f"{filename}: zip contains no .json files.")
                    # Prefer the factory template; fall back to every json member.
                    preferred = [m for m in members if "armtemplateforfactory" in m.lower()]
                    for member in preferred or members:
                        add_json(f"{filename}:{member}", archive.read(member))
            except zipfile.BadZipFile:
                warnings.append(f"{filename}: not a readable zip archive.")
        elif lower.endswith(".json"):
            add_json(filename, payload)
        else:
            warnings.append(f"{filename}: unsupported extension (expected .json or .zip).")

    return templates, names, warnings


def parse_factory(templates: list[dict[str, Any]], source_files: list[str] | None = None) -> Factory:
    """Build a :class:`Factory` inventory from one or more ARM templates."""
    factory = Factory(source_files=list(source_files or []))

    buckets = {
        "pipelines": factory.pipelines,
        "datasets": factory.datasets,
        "linkedServices": factory.linked_services,
        "dataflows": factory.dataflows,
        "triggers": factory.triggers,
        "integrationRuntimes": factory.integration_runtimes,
        "managedVirtualNetworks": factory.managed_vnets,
    }

    for template in templates:
        params = template.get("parameters")
        if isinstance(params, dict) and not factory.factory_name:
            factory_param = params.get("factoryName")
            if isinstance(factory_param, dict):
                default = factory_param.get("defaultValue")
                if isinstance(default, str):
                    factory.factory_name = default

        resources = template.get("resources")
        if not isinstance(resources, list):
            continue

        for resource in resources:
            if not isinstance(resource, dict):
                continue
            kind = short_type(resource.get("type"))
            name = arm_name(resource.get("name"))
            props = resource.get("properties")
            props = props if isinstance(props, dict) else {}

            if kind == "pipelines":
                activities = _walk_activities(props.get("activities"))
                refs = _collect_refs(activities)
                folder = props.get("folder")
                factory.pipelines[name] = Pipeline(
                    name=name,
                    slug=slugify(name),
                    properties=props,
                    activities=activities,
                    activity_types=sorted({str(a.get("type", "Unknown")) for a in activities}),
                    dataset_refs=refs["datasets"],
                    dataflow_refs=refs["dataflows"],
                    linked_service_refs=refs["linked_services"],
                    child_pipeline_refs=refs["children"],
                    parameters=props.get("parameters") if isinstance(props.get("parameters"), dict) else {},
                    variables=props.get("variables") if isinstance(props.get("variables"), dict) else {},
                    folder=str(folder.get("name", "")) if isinstance(folder, dict) else "",
                )
            elif kind in buckets:
                buckets[kind][name] = props
            elif kind == "factories":
                if not factory.factory_name:
                    factory.factory_name = name
            elif kind:
                factory.warnings.append(f"Unhandled resource type '{kind}' (object '{name}') - ignored.")

    if not factory.pipelines:
        factory.warnings.append(
            "No pipeline resources found. Confirm you uploaded ARMTemplateForFactory.json "
            "(the factory template), not the ARM *parameters* file."
        )
    return factory


# ---------------------------------------------------------------------------
# Per-pipeline LLM context
# ---------------------------------------------------------------------------


def _dataset_summary(name: str, props: dict[str, Any], factory: Factory) -> dict[str, Any]:
    """Compact, redacted description of one dataset."""
    type_props = props.get("typeProperties")
    type_props = type_props if isinstance(type_props, dict) else {}
    location = type_props.get("location")
    location = location if isinstance(location, dict) else {}
    linked = _ref_name(props.get("linkedServiceName"))
    linked_type = ""
    if linked and linked in factory.linked_services:
        linked_type = str(factory.linked_services[linked].get("type", ""))

    summary: dict[str, Any] = {
        "name": name,
        "adf_type": props.get("type"),
        "linked_service": linked,
        "linked_service_type": linked_type,
    }
    for key in ("fileName", "folderPath", "fileSystem", "container", "url"):
        if location.get(key) is not None:
            summary[key] = location[key]
    for key in ("tableName", "table", "schema"):
        if type_props.get(key) is not None:
            summary[key] = type_props[key]
    for key in ("columnDelimiter", "rowDelimiter", "firstRowAsHeader", "quoteChar", "escapeChar", "compressionCodec"):
        if type_props.get(key) is not None:
            summary[key] = type_props[key]
    if props.get("parameters"):
        summary["dataset_parameters"] = list(props["parameters"].keys()) if isinstance(props["parameters"], dict) else props["parameters"]
    if isinstance(props.get("schema"), list):
        summary["column_count"] = len(props["schema"])
        summary["columns"] = [
            {"name": c.get("name"), "type": c.get("type")}
            for c in props["schema"][:40]
            if isinstance(c, dict)
        ]
    return redact(summary)


def _linked_service_summary(name: str, props: dict[str, Any]) -> dict[str, Any]:
    return redact(
        {
            "name": name,
            "adf_type": props.get("type"),
            "typeProperties": props.get("typeProperties"),
        }
    )


def _activity_slice(activity: dict[str, Any]) -> dict[str, Any]:
    """Keep the parts of an activity that matter for code generation."""
    keep = {
        "name": activity.get("name"),
        "type": activity.get("type"),
        "_path": activity.get("_path"),
        "_depth": activity.get("_depth"),
    }
    for key in ("inputs", "outputs", "dependsOn", "policy"):
        if activity.get(key):
            keep[key] = activity[key]
    type_props = activity.get("typeProperties")
    if isinstance(type_props, dict):
        # Strip the nested activity containers - they are already flattened into
        # sibling entries, and inlining them would blow up the prompt.
        trimmed = {k: v for k, v in type_props.items() if k not in _ALL_NESTED_KEYS}
        if trimmed:
            keep["typeProperties"] = trimmed
    return redact(keep)


def _effective_linked_services(pipeline: Pipeline, factory: Factory) -> list[str]:
    """Linked services the pipeline touches, directly or through its datasets.

    ``_collect_refs`` only walks activities, but in practice almost every
    connection is reached indirectly: activity -> dataset -> linked service. Both
    paths must be unioned or the model never sees the source endpoints.
    """
    names = list(pipeline.linked_service_refs)
    for dataset_name in pipeline.dataset_refs:
        props = factory.datasets.get(dataset_name)
        if isinstance(props, dict):
            ref = _ref_name(props.get("linkedServiceName"))
            if ref:
                names.append(ref)
    for flow_name in pipeline.dataflow_refs:
        props = factory.dataflows.get(flow_name)
        if not isinstance(props, dict):
            continue
        type_props = props.get("typeProperties")
        if not isinstance(type_props, dict):
            continue
        for group in ("sources", "sinks"):
            for entry in type_props.get(group) or []:
                if not isinstance(entry, dict):
                    continue
                ref = _ref_name(entry.get("linkedService"))
                if ref:
                    names.append(ref)
                dataset_ref = _ref_name(entry.get("dataset"))
                dataset_props = factory.datasets.get(dataset_ref or "")
                if isinstance(dataset_props, dict):
                    nested = _ref_name(dataset_props.get("linkedServiceName"))
                    if nested:
                        names.append(nested)
    return sorted(dict.fromkeys(names))


def build_pipeline_context(pipeline: Pipeline, factory: Factory, max_activities: int = 40) -> dict[str, Any]:
    """Assemble the redacted, size-bounded context passed to the LLM."""
    activities = pipeline.activities[:max_activities]
    truncated = len(pipeline.activities) - len(activities)
    linked_names = _effective_linked_services(pipeline, factory)

    context: dict[str, Any] = {
        "pipeline_name": pipeline.name,
        "adf_folder": pipeline.folder,
        "suggested_glue_job_name": pipeline.glue_job_name,
        "job_kind_hint": pipeline.job_kind,
        "requires_orchestration": pipeline.requires_orchestration,
        "control_flow_activities": pipeline.control_flow_types,
        "pipeline_parameters": pipeline.parameters,
        "pipeline_variables": pipeline.variables,
        "activities": [_activity_slice(a) for a in activities],
        "datasets": [
            _dataset_summary(name, factory.datasets[name], factory)
            for name in pipeline.dataset_refs
            if name in factory.datasets
        ],
        "linked_services": [
            _linked_service_summary(name, factory.linked_services[name])
            for name in linked_names
            if name in factory.linked_services
        ],
        "child_pipelines": pipeline.child_pipeline_refs,
    }

    if truncated > 0:
        context["_note"] = f"{truncated} further activities omitted for prompt size."

    if pipeline.dataflow_refs:
        flows = []
        for name in pipeline.dataflow_refs:
            props = factory.dataflows.get(name)
            if not isinstance(props, dict):
                continue
            type_props = props.get("typeProperties")
            type_props = type_props if isinstance(type_props, dict) else {}
            script = type_props.get("script") or type_props.get("scriptLines")
            if isinstance(script, list):
                script = "\n".join(str(line) for line in script)
            flows.append(
                redact(
                    {
                        "name": name,
                        "sources": type_props.get("sources"),
                        "sinks": type_props.get("sinks"),
                        "transformations": type_props.get("transformations"),
                        "script": (str(script)[:6000] if script else None),
                    }
                )
            )
        context["dataflows"] = flows

    # Missing references are a common cause of a bad conversion - surface them
    # so the model is told explicitly rather than inventing details.
    missing = [n for n in pipeline.dataset_refs if n not in factory.datasets]
    if missing:
        context["unresolved_dataset_references"] = missing

    return context


def data_file_hints(pipeline: Pipeline, factory: Factory) -> list[str]:
    """File names referenced by a pipeline's datasets, for data/ auto-matching."""
    hints: list[str] = []
    for name in pipeline.dataset_refs:
        props = factory.datasets.get(name)
        if not isinstance(props, dict):
            continue
        type_props = props.get("typeProperties")
        location = type_props.get("location") if isinstance(type_props, dict) else None
        if isinstance(location, dict):
            file_name = location.get("fileName")
            if isinstance(file_name, str) and file_name and "@" not in file_name:
                hints.append(file_name)
        # A SQL table name is also a useful hint: saleslt.Product -> product.csv
        if isinstance(type_props, dict):
            table = type_props.get("tableName") or type_props.get("table")
            if isinstance(table, str) and table:
                hints.append(table.split(".")[-1])
    return sorted(dict.fromkeys(h for h in hints if h))
