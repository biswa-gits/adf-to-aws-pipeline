# Uploads generated bundle archives to a Snowflake internal stage and returns a scoped download URL, as a fallback when in-browser downloads are blocked.
# Co-authored with CoCo
"""Stage-backed export.

``st.download_button`` streams bytes to the browser from inside the Streamlit
iframe. When that is blocked by the browser or by Snowsight's Content Security
Policy, clicking the button silently does nothing.

This module provides a path that does not depend on the iframe at all: write the
archive to a Snowflake internal stage, then hand back a scoped file URL that the
browser downloads directly from Snowflake. It also sidesteps the message-size
limit that applies to data pushed through the Streamlit frontend, which matters
for a large factory export.
"""

from __future__ import annotations

import io
import re
from typing import Any

#: A single SQL identifier part. Deliberately strict: no quotes, whitespace,
#: semicolons or dots can survive this, so validated parts are safe to inline
#: into the few statements below that cannot accept a bind parameter for an
#: object name.
_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*$")

#: Stage-relative file names are restricted to the same conservative set.
_FILENAME = re.compile(r"^[A-Za-z0-9._-]+$")

DEFAULT_STAGE_NAME = "ADF_GLUE_BUNDLES"


class StageError(RuntimeError):
    """Raised for invalid stage locations or failed stage operations."""


def parse_stage_fqn(text: str) -> tuple[str, str, str]:
    """Validate ``DB.SCHEMA.STAGE`` and return its three parts, uppercased.

    Raises :class:`StageError` with a message suitable for display if the value
    is not three simple, unquoted identifiers.
    """
    raw = (text or "").strip().strip(";").lstrip("@")
    parts = [p.strip() for p in raw.split(".") if p.strip()]
    if len(parts) != 3:
        raise StageError(
            "Enter the stage as DATABASE.SCHEMA.STAGE_NAME (three parts, no quotes)."
        )
    for part in parts:
        if not _IDENT.match(part):
            raise StageError(
                f"'{part}' is not a valid identifier. Use letters, digits and "
                "underscores only, starting with a letter or underscore."
            )
    return parts[0].upper(), parts[1].upper(), parts[2].upper()


def safe_file_name(name: str, fallback: str = "bundles.zip") -> str:
    """Reduce a proposed file name to characters that are safe on a stage."""
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "-", (name or "").strip())
    # Collapse dot runs so no ".." path-traversal token survives, then trim
    # leading/trailing separators.
    cleaned = re.sub(r"\.{2,}", ".", cleaned).strip("-.")
    return cleaned if cleaned and _FILENAME.match(cleaned) else fallback


def current_context(session: Any) -> tuple[str, str]:
    """Return ``(database, schema)`` for the session, or empty strings."""
    try:
        row = session.sql(
            "SELECT CURRENT_DATABASE(), CURRENT_SCHEMA()"
        ).collect()
    except Exception:  # noqa: BLE001 - context is a nicety, never fatal
        return "", ""
    if not row:
        return "", ""
    database, schema = row[0][0], row[0][1]
    return (database or ""), (schema or "")


def suggest_stage_fqn(session: Any) -> str:
    """Best-effort default stage location based on the app's session context."""
    database, schema = current_context(session)
    if database and schema:
        return f"{database}.{schema}.{DEFAULT_STAGE_NAME}"
    if database:
        return f"{database}.PUBLIC.{DEFAULT_STAGE_NAME}"
    return ""


def ensure_stage(session: Any, fqn: str) -> tuple[str, str, str]:
    """Create the schema and internal stage if they do not already exist."""
    database, schema, stage = parse_stage_fqn(fqn)
    # Parts are validated against _IDENT above, so inlining them here cannot
    # introduce SQL injection - no quote, dot, space or semicolon can pass.
    try:
        session.sql(f"CREATE SCHEMA IF NOT EXISTS {database}.{schema}").collect()
        session.sql(
            f"CREATE STAGE IF NOT EXISTS {database}.{schema}.{stage} "
            "DIRECTORY = (ENABLE = TRUE) "
            "ENCRYPTION = (TYPE = 'SNOWFLAKE_SSE')"
        ).collect()
    except Exception as exc:  # noqa: BLE001
        raise StageError(
            f"Could not create stage {database}.{schema}.{stage}: {exc}"
        ) from exc
    return database, schema, stage


def upload_and_link(session: Any, fqn: str, file_name: str, payload: bytes) -> str:
    """Upload ``payload`` to the stage and return a scoped download URL.

    The archive is already compressed, so ``auto_compress`` is disabled - leaving
    it on would append ``.gz`` and produce a file the browser cannot open as a
    zip.
    """
    database, schema, stage = ensure_stage(session, fqn)
    name = safe_file_name(file_name)
    target = f"@{database}.{schema}.{stage}"

    try:
        session.file.put_stream(
            io.BytesIO(payload),
            f"{target}/{name}",
            auto_compress=False,
            overwrite=True,
        )
    except Exception as exc:  # noqa: BLE001
        raise StageError(f"Upload to {target}/{name} failed: {exc}") from exc

    try:
        rows = session.sql(
            f"SELECT BUILD_SCOPED_FILE_URL({target}, ?) AS URL", params=[name]
        ).collect()
    except Exception as exc:  # noqa: BLE001
        raise StageError(f"Could not build a download URL for {name}: {exc}") from exc

    if not rows or not rows[0][0]:
        raise StageError(
            f"{name} was uploaded to {target} but no download URL was returned."
        )
    return str(rows[0][0])


def stage_path(fqn: str, file_name: str) -> str:
    """Human-readable stage path, for the GET command shown to the user."""
    try:
        database, schema, stage = parse_stage_fqn(fqn)
    except StageError:
        return ""
    return f"@{database}.{schema}.{stage}/{safe_file_name(file_name)}"
