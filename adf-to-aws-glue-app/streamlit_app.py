# ADF_to_AWS_Glue_App: upload an Azure Data Factory ARM template, convert it to AWS Glue deployment bundles with Cortex LLMs, and download the result.
# Co-authored with CoCo
"""ADF_to_AWS_Glue_App - Streamlit entry point.

Workflow:

1. **Upload**  - drop the ARM template exported from Azure Data Factory
   (``ARMTemplateForFactory.json`` or the whole export zip).
2. **Select**  - review the parsed inventory and choose which pipelines to convert.
3. **Run engine** - the agentic converter plans, generates, validates and repairs
   each Glue job using a Snowflake Cortex model.
4. **Download** - grab the deployment bundles as a single zip.
"""

from __future__ import annotations

import io
import json
import os
import zipfile

import pandas as pd
import streamlit as st

import adf_parser as parser
import bundle_builder as builder
import llm_convert as engine
import stage_export

st.set_page_config(page_title="ADF to AWS Glue", page_icon=":material/swap_horiz:", layout="wide")

STEP_LABELS = [
    "1. Upload ARM template",
    "2. Select pipelines",
    "3. Run engine",
    "4. Download bundles",
]


# ---------------------------------------------------------------------------
# Session state
# ---------------------------------------------------------------------------

_DEFAULTS = {
    "factory": None,
    "load_warnings": [],
    "results": None,
    "zip_bytes": None,
    "bundles": {},
    "run_model": "",
    "data_files": {},
    "data_map": {},
    "options": None,
    "probe": None,
    "selected_names": [],
    "stage_fqn": "",
    "stage_url": "",
    "stage_target": "",
}

for key, value in _DEFAULTS.items():
    if key not in st.session_state:
        st.session_state[key] = value


@st.cache_resource
def get_session():
    """Snowpark session for Cortex calls."""
    return st.connection("snowflake", ttl=os.getenv("SNOWFLAKE_CONNECTION_TTL")).session()


@st.cache_data(ttl="30m", show_spinner=False)
def cached_probe(candidates: tuple[str, ...]) -> dict[str, dict]:
    """Probe Cortex model availability once per session (30 minute TTL)."""
    return engine.probe_models(get_session(), list(candidates))


def reset_run() -> None:
    """Discard conversion output, keeping the parsed factory and uploads."""
    st.session_state.results = None
    st.session_state.zip_bytes = None
    st.session_state.bundles = {}
    # The staged archive belongs to the discarded run, so drop its link too.
    st.session_state.stage_url = ""
    st.session_state.stage_target = ""


def reset_all() -> None:
    for key, value in _DEFAULTS.items():
        st.session_state[key] = value.copy() if isinstance(value, (dict, list)) else value
    cached_probe.clear()


# ---------------------------------------------------------------------------
# Header
# ---------------------------------------------------------------------------

st.title(":material/swap_horiz: ADF to AWS Glue")
st.caption(
    "Convert Azure Data Factory ARM templates into AWS Glue deployment bundles - "
    "PySpark scripts, CloudFormation stacks and IAM policies - using Snowflake Cortex."
)

# ---------------------------------------------------------------------------
# Sidebar: model + deployment settings
# ---------------------------------------------------------------------------

with st.sidebar:
    st.header(":material/settings: Engine")

    if st.button("Detect available models", use_container_width=True):
        with st.spinner("Probing Cortex models..."):
            st.session_state.probe = cached_probe(tuple(engine.CANDIDATE_MODELS))

    probe = st.session_state.probe
    if probe:
        available = [m for m, info in probe.items() if info["available"]]
        blocked = [m for m, info in probe.items() if not info["available"]]
        if not available:
            st.error("No Cortex models responded. Check Cortex entitlement for this account.")
            available = [engine.DEFAULT_MODEL]
        else:
            st.success(f"{len(available)} of {len(probe)} models available.")
        if blocked:
            with st.expander(f"{len(blocked)} unavailable"):
                for name in blocked:
                    st.caption(f"`{name}` - {probe[name]['detail']}")
        model_options = available
    else:
        st.info("Using the known-good model list. Click **Detect available models** to verify.")
        model_options = engine.CANDIDATE_MODELS[:4]

    default_index = model_options.index(engine.DEFAULT_MODEL) if engine.DEFAULT_MODEL in model_options else 0
    model = st.selectbox("Conversion model", model_options, index=default_index)

    concurrency = st.slider(
        "Parallel conversions", 1, 8, 4,
        help="How many pipelines to convert at once. Higher is faster but uses more Cortex capacity.",
    )
    max_repair_rounds = st.slider(
        "Self-repair rounds", 0, 3, 2,
        help="How many times the engine may feed validation errors back to the model.",
    )

    st.divider()
    st.header(":material/cloud: AWS deployment")
    project_name = st.text_input("Project name", value="adf-glue-migration")
    bucket_name = st.text_input(
        "S3 bucket name", value="my-adf-glue-migration-bucket",
        help="Globally unique bucket the core stack will create.",
    )
    aws_region = st.text_input("AWS region", value="us-east-1")
    secret_prefix = st.text_input("Secrets Manager prefix", value="glue/adf/")
    core_stack_name = st.text_input("Core stack name", value=f"{project_name}-core")

    st.divider()
    st.button("Reset everything", on_click=reset_all, use_container_width=True)

options = builder.BundleOptions(
    project_name=project_name.strip() or "adf-glue-migration",
    core_stack_name=core_stack_name.strip() or "adf-glue-migration-core",
    bucket_name=bucket_name.strip() or "REPLACE-WITH-YOUR-BUCKET",
    aws_region=aws_region.strip() or "us-east-1",
    secret_prefix=secret_prefix.strip() or "glue/adf/",
)
st.session_state.options = options

tab_upload, tab_select, tab_run, tab_download = st.tabs(STEP_LABELS)


# ---------------------------------------------------------------------------
# Step 1: upload and parse
# ---------------------------------------------------------------------------

with tab_upload:
    st.subheader("Upload the ARM template exported from Azure Data Factory")
    st.markdown(
        "In the Azure portal open your Data Factory, choose **Manage > ARM template > "
        "Export ARM template**, then upload the downloaded zip (or just "
        "`ARMTemplateForFactory.json`) here. You can upload several factories at once."
    )

    uploads = st.file_uploader(
        "ARM template files",
        type=["json", "zip"],
        accept_multiple_files=True,
        help="Accepts the export zip or the ARMTemplateForFactory.json inside it.",
    )

    left, right = st.columns([1, 2])
    with left:
        parse_clicked = st.button(
            ":material/play_arrow: Parse templates",
            type="primary",
            disabled=not uploads,
            use_container_width=True,
        )

    if parse_clicked and uploads:
        payloads = [(f.name, f.getvalue()) for f in uploads]
        with st.spinner("Parsing ARM templates..."):
            templates, names, warnings = parser.load_templates(payloads)
            if not templates:
                st.session_state.factory = None
                st.session_state.load_warnings = warnings
            else:
                st.session_state.factory = parser.parse_factory(templates, names)
                st.session_state.load_warnings = warnings
                reset_run()

    for warning in st.session_state.load_warnings:
        st.warning(warning)

    factory = st.session_state.factory
    if factory is None:
        if st.session_state.load_warnings:
            st.error("Nothing usable was parsed. Check the warnings above.")
        else:
            st.info("Upload at least one ARM template, then click **Parse templates**.")
    else:
        counts = factory.counts()
        st.success(f"Parsed factory **{factory.factory_name or '(unnamed)'}**.")
        cols = st.columns(5)
        for col, (label, value) in zip(cols, counts.items()):
            col.metric(label.replace("_", " ").title(), value)

        for warning in factory.warnings[:10]:
            st.caption(f":material/info: {warning}")

        inventory = pd.DataFrame(
            [
                {
                    "ADF pipeline": p.name,
                    "Folder": p.folder,
                    "Activities": len(p.activities),
                    "Activity types": ", ".join(p.activity_types),
                    "Maps to": p.job_kind,
                    "Needs orchestrator": p.requires_orchestration,
                    "Datasets": len(p.dataset_refs),
                    "Bundle": p.bundle_dir,
                }
                for p in factory.pipelines.values()
            ]
        )
        st.dataframe(inventory, use_container_width=True, hide_index=True)

        with st.expander("Datasets, linked services and triggers"):
            detail_a, detail_b = st.columns(2)
            with detail_a:
                st.caption("Datasets")
                st.json(
                    {name: props.get("type") for name, props in factory.datasets.items()},
                    expanded=False,
                )
                st.caption("Triggers")
                st.json(
                    {name: props.get("type") for name, props in factory.triggers.items()},
                    expanded=False,
                )
            with detail_b:
                st.caption("Linked services (credentials redacted)")
                st.json(
                    {name: props.get("type") for name, props in factory.linked_services.items()},
                    expanded=False,
                )
                st.caption("Data flows")
                st.json(list(factory.dataflows), expanded=False)


# ---------------------------------------------------------------------------
# Step 2: select pipelines and attach data files
# ---------------------------------------------------------------------------

with tab_select:
    factory = st.session_state.factory
    if factory is None:
        st.info("Parse an ARM template first.")
    else:
        st.subheader("Choose the pipelines to convert")

        pipelines = list(factory.pipelines.values())
        kinds = sorted({p.job_kind for p in pipelines})
        chosen_kinds = st.multiselect("Filter by target job type", kinds, default=kinds)
        hide_orchestration_only = st.checkbox(
            "Hide pipelines with no data movement of their own", value=False
        )

        candidates = [
            p
            for p in pipelines
            if p.job_kind in chosen_kinds
            and not (hide_orchestration_only and p.job_kind == "orchestration_only")
        ]

        select_all = st.checkbox("Select all filtered pipelines", value=True)
        default_selection = [p.name for p in candidates] if select_all else []
        selected_names = st.multiselect(
            "Pipelines",
            [p.name for p in candidates],
            default=default_selection,
        )
        selected = [p for p in candidates if p.name in selected_names]
        # Tabs render in source order within one script run, so a plain
        # assignment here is visible to the "Run engine" tab below.
        st.session_state.selected_names = [p.name for p in selected]

        if selected:
            st.caption(
                f"{len(selected)} pipeline(s) selected. "
                f"Each conversion makes 2-{2 + max_repair_rounds} Cortex calls."
            )
        else:
            st.warning("Select at least one pipeline.")

        st.divider()
        st.subheader("Attach data files (optional)")
        st.markdown(
            "Upload sample or seed data files (for example `product.csv`) and they will be "
            "placed in each bundle's `data/` folder. Files are matched to pipelines by name "
            "automatically; adjust the mapping below if needed."
        )

        data_uploads = st.file_uploader(
            "Data files",
            accept_multiple_files=True,
            key="data_uploader",
            help="Any file type. Large files increase the size of the downloaded zip.",
        )
        if data_uploads:
            st.session_state.data_files = {f.name: f.getvalue() for f in data_uploads}

        data_files = st.session_state.data_files
        if data_files and selected:
            hints = {p.name: parser.data_file_hints(p, factory) for p in selected}

            def auto_match(file_name: str) -> list[str]:
                """Pipelines whose ADF datasets reference this file name."""
                stem = file_name.rsplit(".", 1)[0].lower()
                matched = []
                for name, hint_list in hints.items():
                    lowered = [h.lower() for h in hint_list]
                    if file_name.lower() in lowered or any(
                        stem == h.rsplit(".", 1)[0] for h in lowered
                    ):
                        matched.append(name)
                return matched

            pipeline_names = [p.name for p in selected]
            assignments: dict[str, dict[str, bytes]] = {}
            unmatched: list[str] = []

            for file_name, payload in data_files.items():
                default = auto_match(file_name)
                targets = st.multiselect(
                    f"`{file_name}` ({len(payload) / 1024:.1f} KB) - attach to",
                    pipeline_names,
                    default=default,
                    key=f"datamap_{file_name}",
                    help="Pre-selected from matching ADF dataset file names.",
                )
                if not targets:
                    unmatched.append(file_name)
                for pipeline_name in targets:
                    pipeline = factory.pipelines.get(pipeline_name)
                    if pipeline is not None:
                        assignments.setdefault(pipeline.slug, {})[file_name] = payload

            st.session_state.data_map = assignments

            if unmatched:
                st.caption(
                    ":material/info: Not attached to any bundle: "
                    + ", ".join(f"`{n}`" for n in unmatched)
                )
        else:
            st.session_state.data_map = {}
            st.caption(
                "No data files uploaded. Each bundle will contain `data/.gitkeep` with upload "
                "instructions instead."
            )


# ---------------------------------------------------------------------------
# Step 3: run the engine
# ---------------------------------------------------------------------------

with tab_run:
    factory = st.session_state.factory
    if factory is None:
        st.info("Parse an ARM template first.")
    else:
        st.subheader("Run the conversion engine")
        st.markdown(
            f"""
The engine runs four stages per pipeline using **`{model}`**:

1. **Plan** - read the redacted ADF activity graph and produce a structured migration plan.
2. **Generate** - write the Glue PySpark script from that plan.
3. **Validate** - parse the result with `ast.parse` and check the Glue boilerplate.
4. **Repair** - feed any validation error back to the model, up to **{max_repair_rounds}** time(s).

CloudFormation and IAM documents are rendered deterministically from the plan, so a stack
template can never contain an invented resource type.
"""
        )

        selection = [
            factory.pipelines[name]
            for name in st.session_state.selected_names
            if name in factory.pipelines
        ]

        if selection:
            st.caption(
                f"Ready to convert **{len(selection)}** pipeline(s). "
                "Adjust the selection on the **Select pipelines** tab."
            )
        else:
            st.warning(
                "No pipelines selected. Choose them on the **Select pipelines** tab first."
            )

        run_clicked = st.button(
            ":material/rocket_launch: Run engine",
            type="primary",
            use_container_width=True,
            disabled=not selection,
        )

        if run_clicked and selection:
            jobs = [(p, parser.build_pipeline_context(p, factory)) for p in selection]
            progress = st.progress(0.0, text="Starting conversion...")
            log = st.container(height=260)
            icons = {"ok": ":material/check_circle:", "warning": ":material/warning:", "failed": ":material/error:"}

            def on_done(result, index, total):
                progress.progress(
                    index / total,
                    text=f"Converted {index} of {total} pipelines...",
                )
                detail = ""
                if result.errors:
                    detail = f" - {result.errors[0]}"
                elif result.warnings:
                    detail = f" - {result.warnings[0]}"
                repaired = f" (repaired x{result.repair_rounds})" if result.repair_rounds else ""
                log.write(
                    f"{icons.get(result.status, '')} `{result.pipeline_name}` -> "
                    f"`{result.bundle_dir}`{repaired}{detail}"
                )

            try:
                results = engine.convert_many(
                    get_session(),
                    model,
                    jobs,
                    max_repair_rounds=max_repair_rounds,
                    concurrency=concurrency,
                    on_done=on_done,
                )
            except Exception as exc:  # noqa: BLE001 - show the user what broke
                progress.empty()
                st.error(f"The engine could not run: {exc}")
                results = None

            if results:
                progress.progress(1.0, text="Conversion complete.")
                st.session_state.results = results
                st.session_state.run_model = model

                with st.spinner("Assembling deployment bundles..."):
                    hints = {p.slug: parser.data_file_hints(p, factory) for p in selection}
                    payload, bundles = builder.build_zip(
                        results,
                        factory,
                        options,
                        model,
                        data_assignments=st.session_state.data_map,
                        data_hints=hints,
                    )
                st.session_state.zip_bytes = payload
                st.session_state.bundles = bundles
                st.success("Done. Open the **Download bundles** tab.")

        results = st.session_state.results
        if results:
            st.divider()
            counts = {
                "Clean": sum(1 for r in results if r.status == "ok"),
                "Warnings": sum(1 for r in results if r.status == "warning"),
                "Failed": sum(1 for r in results if r.status == "failed"),
                "Needs orchestrator": sum(
                    1 for r in results if (r.plan or {}).get("requires_orchestration")
                ),
            }
            metric_cols = st.columns(len(counts))
            for col, (label, value) in zip(metric_cols, counts.items()):
                col.metric(label, value)

            st.dataframe(
                pd.DataFrame(
                    [
                        {
                            "ADF pipeline": r.pipeline_name,
                            "Status": r.status,
                            "Glue job": (r.plan or {}).get("glue_job_name", r.glue_job_name),
                            "Job type": (r.plan or {}).get("job_type", ""),
                            "Workers": f"{(r.plan or {}).get('worker_config', {}).get('worker_type', '-')}"
                            f" x{(r.plan or {}).get('worker_config', {}).get('number_of_workers', '-')}",
                            "Parameters": len((r.plan or {}).get("job_parameters", [])),
                            "Repairs": r.repair_rounds,
                            "Seconds": round(r.elapsed_seconds, 1),
                            "Issues": "; ".join(r.errors + r.warnings)[:160],
                        }
                        for r in results
                    ]
                ),
                use_container_width=True,
                hide_index=True,
            )

            failed = [r for r in results if r.status == "failed"]
            if failed:
                st.warning(
                    f"{len(failed)} conversion(s) failed validation. Their drafts ship in "
                    "`_review/` rather than as deployable bundles. Try a stronger model or "
                    "more repair rounds."
                )


# ---------------------------------------------------------------------------
# Step 4: preview and download
# ---------------------------------------------------------------------------

with tab_download:
    payload = st.session_state.zip_bytes
    results = st.session_state.results

    if not payload or not results:
        st.info("Run the engine first.")
    else:
        st.subheader("Download the deployment bundles")

        failed_count = sum(1 for r in results if r.status == "failed")
        if failed_count == len(results):
            st.error(
                f"All {failed_count} pipeline(s) failed validation. The bundles still "
                "contain the draft scripts and CloudFormation templates so you can fix "
                "them by hand, but they may have syntax errors. Check the **Run engine** "
                "tab results table for details, or look in `_review/` inside the zip."
            )
        elif failed_count > 0:
            st.warning(
                f"{failed_count} of {len(results)} pipeline(s) failed validation. "
                "Their bundles are included but marked as needing review."
            )

        with zipfile.ZipFile(io.BytesIO(payload)) as archive:
            entries = archive.namelist()

        zip_name = stage_export.safe_file_name(
            f"{options.project_name}-glue-bundles.zip", "glue-bundles.zip"
        )

        head, meta = st.columns([2, 1])
        with head:
            # Kept deliberately plain: no icon in the label, no container width,
            # explicit key. Browsers occasionally refuse the in-iframe blob
            # download; if this button does nothing, use the stage option below.
            st.download_button(
                label="Download deployment bundles (.zip)",
                data=payload,
                file_name=zip_name,
                mime="application/zip",
                type="primary",
                key="download_zip",
            )
        with meta:
            st.metric("Files in archive", len(entries))
            st.caption(f"{len(payload) / 1024:.0f} KB")

        st.divider()
        st.subheader("Button did nothing? Download via a Snowflake stage")
        st.markdown(
            "Streamlit streams the button download from inside the app's iframe, which "
            "some browsers and CSP configurations block silently. This route writes the "
            "archive to an internal stage and gives you a link that downloads straight "
            "from Snowflake instead - it also avoids the frontend message-size limit on "
            "large factory exports."
        )

        if not st.session_state.stage_fqn:
            try:
                st.session_state.stage_fqn = stage_export.suggest_stage_fqn(get_session())
            except Exception:  # noqa: BLE001 - suggestion only
                st.session_state.stage_fqn = ""

        stage_fqn = st.text_input(
            "Internal stage (DATABASE.SCHEMA.STAGE_NAME)",
            value=st.session_state.stage_fqn,
            key="stage_fqn_input",
            help="Created automatically if it does not exist. Needs CREATE SCHEMA / "
            "CREATE STAGE on the target database.",
            placeholder="MY_DB.MY_SCHEMA.ADF_GLUE_BUNDLES",
        )

        if st.button("Upload to stage and create download link", key="stage_upload"):
            if not stage_fqn.strip():
                st.warning(
                    "Enter a stage location. The app's session has no current database, "
                    "so it cannot be guessed."
                )
            else:
                try:
                    with st.spinner("Uploading archive to the stage..."):
                        url = stage_export.upload_and_link(
                            get_session(), stage_fqn, zip_name, payload
                        )
                    st.session_state.stage_fqn = stage_fqn.strip()
                    st.session_state.stage_url = url
                    st.session_state.stage_target = stage_export.stage_path(stage_fqn, zip_name)
                except stage_export.StageError as exc:
                    st.session_state.stage_url = ""
                    st.error(str(exc))

        if st.session_state.stage_url:
            st.success(f"Uploaded to `{st.session_state.stage_target}`")
            st.link_button(
                "Download from Snowflake",
                st.session_state.stage_url,
                type="primary",
            )
            st.caption(
                "The link is scoped to your user and role and expires. Re-upload to get "
                "a fresh one."
            )
            # If the iframe also blocks opening a new tab, the raw URL still works
            # when pasted into the address bar.
            with st.expander("Link not opening? Copy the URL"):
                st.code(st.session_state.stage_url, language="text")
            st.markdown("Or pull it from the stage with SnowSQL / the Snowflake CLI:")
            st.code(
                f"snow stage copy {st.session_state.stage_target} ./\n"
                f"# or in a worksheet:  GET {st.session_state.stage_target} file:///tmp/;",
                language="bash",
            )

        st.code(
            f"""{builder.ROOT_DIR}/
├── README.md                      deploy order + inventory
├── conversion_report.json
├── _shared/                       deploy FIRST: S3 bucket + Glue IAM role
│   ├── cloudformation/00-core-bucket-and-role.yaml
│   └── iam/glue_trust_policy.json, glue_service_role_permissions.json
└── aws-glue-<pipeline>-job/       one per converted pipeline
    ├── scripts/df_<pipeline>.py
    ├── data/
    ├── iam/<pipeline>-least-privilege-policy.json
    ├── cloudformation/<pipeline>-glue-job.yaml
    └── README.md                  steps 1-5 for this job""",
            language="text",
        )

        st.divider()
        st.subheader("Preview a bundle")

        bundles = st.session_state.bundles
        if not bundles:
            st.info("No deployable bundles were produced.")
        else:
            slugs = {b.directory: slug for slug, b in bundles.items()}
            chosen_dir = st.selectbox("Bundle", sorted(slugs))
            bundle = bundles[slugs[chosen_dir]]

            file_names = sorted(bundle.files) + sorted(bundle.binary_files)
            chosen_file = st.selectbox("File", file_names)

            if chosen_file in bundle.files:
                content = bundle.files[chosen_file]
                language = (
                    "python"
                    if chosen_file.endswith(".py")
                    else "yaml"
                    if chosen_file.endswith((".yaml", ".yml"))
                    else "json"
                    if chosen_file.endswith(".json")
                    else "markdown"
                )
                if language == "markdown":
                    with st.expander("Rendered", expanded=True):
                        st.markdown(content)
                st.code(content, language=language, line_numbers=language == "python")
                st.download_button(
                    label=f"Download {chosen_file.split('/')[-1]}",
                    data=content,
                    file_name=chosen_file.split("/")[-1],
                    mime="text/plain",
                    key="download_single_text",
                )
            else:
                payload_bytes = bundle.binary_files[chosen_file]
                st.caption(f"Binary or data file, {len(payload_bytes) / 1024:.1f} KB")
                st.download_button(
                    label=f"Download {chosen_file.split('/')[-1]}",
                    data=payload_bytes,
                    file_name=chosen_file.split("/")[-1],
                    key="download_single_binary",
                )

        st.divider()
        with st.expander("Conversion report (JSON)"):
            st.json(
                builder.conversion_report(
                    results, st.session_state.factory, options, st.session_state.run_model
                ),
                expanded=False,
            )

        st.button("Discard this run", on_click=reset_run)
