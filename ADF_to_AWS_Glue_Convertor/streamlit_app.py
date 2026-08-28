# ADF to AWS Glue Convertor - Streamlit application
# Co-authored with CoCo
import os
import io
import json
import zipfile
import streamlit as st
from converter import parse_arm_template, convert_arm_template
from bundle_generator import create_deployment_bundle


st.set_page_config(
    page_title="ADF to AWS Glue Convertor",
    page_icon="🔄",
    layout="wide",
)

conn = st.connection("snowflake", ttl=os.getenv("SNOWFLAKE_CONNECTION_TTL"))

st.title("ADF to AWS Glue Convertor")
st.markdown("Convert Azure Data Factory ARM template exports (ZIP) into AWS Glue deployment bundles.")
st.divider()

# Sidebar configuration
with st.sidebar:
    st.header("Configuration")
    bucket_name = st.text_input(
        "S3 Bucket Name",
        value="your-glue-bucket",
        help="Target S3 bucket for scripts and data",
    )
    job_name_override = st.text_input(
        "Job Name Override (optional)",
        value="",
        help="Leave blank to auto-derive from pipeline name",
    )
    st.divider()
    st.markdown("**Expected ADF ZIP structure:**")
    st.code(
        """arm_template.zip
├── ARMTemplateForFactory.json
├── ARMTemplateParametersForFactory.json
├── linkedTemplates/
│   ├── ArmTemplate_0.json
│   ├── ArmTemplate_1.json
│   └── ...
└── factory/
    └── ...""",
        language="text",
    )
    st.divider()
    st.markdown("**Output Bundle Structure:**")
    st.code(
        """aws-glue-<job>/
├── scripts/
│   └── <pipeline>.py
├── data/
│   └── <data_files>
├── iam/
│   ├── glue_trust_policy.json
│   └── glue_permissions_policy.json
├── cloudformation/
│   └── <job>-glue-job.yaml
└── README.md""",
        language="text",
    )


def extract_arm_from_zip(zip_bytes: bytes) -> list[dict]:
    """Extract all JSON templates from an ADF ARM template ZIP export.

    Returns list of dicts: {filename, content_str}
    """
    templates = []
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        for entry in zf.namelist():
            # Skip directories and non-JSON files
            if entry.endswith("/") or not entry.lower().endswith(".json"):
                continue
            # Skip parameters file - not needed for conversion
            basename = entry.split("/")[-1]
            if "parameters" in basename.lower():
                continue
            try:
                content = zf.read(entry).decode("utf-8")
                json.loads(content)  # validate it's valid JSON
                templates.append({"filename": entry, "content": content})
            except (json.JSONDecodeError, UnicodeDecodeError):
                continue
    return templates


# File upload section
col1, col2 = st.columns([2, 1])

with col1:
    st.subheader("1. Upload ADF ARM Template ZIP")
    uploaded_zip = st.file_uploader(
        "Upload the ADF ARM template ZIP export from Azure Portal",
        type=["zip"],
        accept_multiple_files=False,
        help="In ADF Studio: Manage → ARM template → Export ARM template",
    )

with col2:
    st.subheader("2. Data Files (optional)")
    data_files = st.file_uploader(
        "Upload data files to include in bundle (e.g. product.csv)",
        type=["csv", "json", "parquet", "txt", "tsv"],
        accept_multiple_files=True,
        key="data_uploader",
    )

if uploaded_zip:
    st.divider()
    st.subheader("Extracted ARM Templates")

    zip_bytes = uploaded_zip.getvalue()
    templates = extract_arm_from_zip(zip_bytes)

    if not templates:
        st.error("No valid JSON templates found in the ZIP file.")
    else:
        st.success(f"Found **{len(templates)}** JSON template(s) in `{uploaded_zip.name}`")

        # Show ZIP contents overview
        with st.expander("📁 ZIP Contents", expanded=True):
            with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
                for entry in zf.namelist():
                    if entry.endswith("/"):
                        st.text(f"📂 {entry}")
                    else:
                        info = zf.getinfo(entry)
                        st.text(f"   📄 {entry} ({info.file_size / 1024:.1f} KB)")

        # Parse and show summary per template
        total_pipelines = 0
        total_datasets = 0
        total_linked_services = 0

        for tpl in templates:
            try:
                parsed = parse_arm_template(tpl["content"])
                p_count = len(parsed["pipelines"])
                if p_count == 0 and "activities" in parsed["raw"].get("properties", {}):
                    p_count = 1
                total_pipelines += p_count
                total_datasets += len(parsed["datasets"])
                total_linked_services += len(parsed["linked_services"])
            except Exception:
                pass

        m1, m2, m3, m4 = st.columns(4)
        m1.metric("Template Files", len(templates))
        m2.metric("Pipelines", total_pipelines)
        m3.metric("Datasets", total_datasets)
        m4.metric("Linked Services", total_linked_services)

        # Optionally inspect individual templates
        with st.expander("Inspect individual templates"):
            for tpl in templates:
                st.markdown(f"**`{tpl['filename']}`**")
                if st.checkbox(f"Show JSON", key=f"raw_{tpl['filename']}"):
                    st.json(json.loads(tpl["content"]))

        # Conversion section
        st.divider()
        st.subheader("3. Convert to AWS Glue")

        run_col1, run_col2 = st.columns([1, 3])
        with run_col1:
            run_engine = st.button(
                "🚀 Run Conversion Engine",
                type="primary",
                use_container_width=True,
            )

        if run_engine:
            all_scripts = []
            all_data = []
            errors = []

            with st.spinner("Converting ADF templates to AWS Glue..."):
                for tpl in templates:
                    try:
                        results = convert_arm_template(tpl["content"])
                        all_scripts.extend(results)
                    except Exception as e:
                        errors.append(f"{tpl['filename']}: {e}")

                if data_files:
                    for df in data_files:
                        all_data.append({
                            "name": df.name,
                            "content": df.getvalue(),
                        })

            if errors:
                for err in errors:
                    st.warning(err)

            if all_scripts:
                st.session_state["converted_scripts"] = all_scripts
                st.session_state["data_files"] = all_data
                st.success(
                    f"Converted {len(all_scripts)} pipeline(s) to AWS Glue scripts."
                )
            elif not errors:
                st.warning("No convertible pipelines found in the templates.")

        # Display results and download
        if "converted_scripts" in st.session_state and st.session_state["converted_scripts"]:
            scripts = st.session_state["converted_scripts"]
            data = st.session_state.get("data_files", [])

            st.divider()
            st.subheader("4. Conversion Results")

            tabs = st.tabs([s["name"] for s in scripts])
            for i, tab in enumerate(tabs):
                with tab:
                    st.code(scripts[i]["script"], language="python")

            # Download section
            st.divider()
            st.subheader("5. Download Deployment Bundle")

            final_job_name = job_name_override.strip() if job_name_override.strip() else scripts[0]["name"]

            st.info(
                f"**Bundle:** `aws-glue-{final_job_name}/` | "
                f"**Scripts:** {len(scripts)} | "
                f"**Data files:** {len(data)} | "
                f"**S3 Bucket:** `{bucket_name}`"
            )

            bundle_bytes = create_deployment_bundle(
                job_name=final_job_name,
                scripts=scripts,
                bucket_name=bucket_name,
                data_files=data if data else None,
            )

            dl_col1, dl_col2 = st.columns(2)
            with dl_col1:
                st.download_button(
                    label="📦 Download Full Deployment Bundle (.zip)",
                    data=bundle_bytes,
                    file_name=f"aws-glue-{final_job_name}.zip",
                    mime="application/zip",
                    type="primary",
                    use_container_width=True,
                )

            with dl_col2:
                for s in scripts:
                    st.download_button(
                        label=f"📄 {s['name']}.py",
                        data=s["script"],
                        file_name=f"{s['name']}.py",
                        mime="text/x-python",
                        key=f"dl_{s['name']}",
                    )

            # Show bundle contents preview
            with st.expander("Preview bundle contents"):
                zf = zipfile.ZipFile(io.BytesIO(bundle_bytes))
                for name in zf.namelist():
                    st.text(name)

else:
    st.info(
        "Upload your ADF ARM template ZIP file to get started. "
        "Export it from ADF Studio: **Manage → ARM template → Export ARM template**."
    )
