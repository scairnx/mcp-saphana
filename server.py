#!/usr/bin/env python3
"""
MCP Server for SAP HANA.

Provides tools to query, explore, and extract large volumes of data from SAP HANA
using the native hdbcli driver. Supports both small queries and chunked bulk exports.
"""

import json
import os
import sys
from contextlib import asynccontextmanager
from enum import Enum
from typing import Any, Dict, List, Optional

from dotenv import load_dotenv
from hdbcli import dbapi
from mcp.server.fastmcp import FastMCP, Context
from pydantic import BaseModel, ConfigDict, Field, field_validator

load_dotenv()

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

HANA_HOST = os.environ.get("HANA_HOST", "")
HANA_PORT = int(os.environ.get("HANA_PORT", "39015"))
HANA_USER = os.environ.get("HANA_USER", "")
HANA_PASSWORD = os.environ.get("HANA_PASSWORD", "")
HANA_DATABASE = os.environ.get("HANA_DATABASE", "")  # Required for HANA Cloud / multi-tenant
HANA_ENCRYPT = os.environ.get("HANA_ENCRYPT", "false").lower() == "true"
HANA_SSL_VALIDATE = os.environ.get("HANA_SSL_VALIDATE_CERTIFICATE", "true").lower() == "true"

DEFAULT_QUERY_LIMIT = 100
MAX_QUERY_LIMIT = 10_000
DEFAULT_CHUNK_SIZE = 1_000
MAX_CHUNK_SIZE = 50_000


# ---------------------------------------------------------------------------
# Enums
# ---------------------------------------------------------------------------

class ResponseFormat(str, Enum):
    """Output format for tool responses."""
    MARKDOWN = "markdown"
    JSON = "json"


# ---------------------------------------------------------------------------
# Lifespan — persistent HANA connection
# ---------------------------------------------------------------------------

@asynccontextmanager
async def app_lifespan():
    """Open one HANA connection for the server's lifetime."""
    if not HANA_HOST or not HANA_USER or not HANA_PASSWORD:
        print(
            "ERROR: HANA_HOST, HANA_USER, and HANA_PASSWORD must be set.",
            file=sys.stderr,
        )
        raise RuntimeError("Missing required SAP HANA connection environment variables.")

    connect_kwargs: Dict[str, Any] = {
        "address": HANA_HOST,
        "port": HANA_PORT,
        "user": HANA_USER,
        "password": HANA_PASSWORD,
        "encrypt": HANA_ENCRYPT,
        "sslValidateCertificate": HANA_SSL_VALIDATE,
        "reconnect": True,
    }
    if HANA_DATABASE:
        connect_kwargs["databaseName"] = HANA_DATABASE

    conn = dbapi.connect(**connect_kwargs)
    print(f"Connected to SAP HANA at {HANA_HOST}:{HANA_PORT}", file=sys.stderr)

    try:
        yield {"conn": conn}
    finally:
        conn.close()
        print("SAP HANA connection closed.", file=sys.stderr)


mcp = FastMCP("saphana_mcp", lifespan=app_lifespan)


# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------

def _get_conn(ctx: Context) -> dbapi.Connection:
    return ctx.request_context.lifespan_state["conn"]


def _cursor_to_rows(cursor: dbapi.Cursor) -> List[Dict[str, Any]]:
    """Convert cursor results to a list of dicts."""
    if cursor.description is None:
        return []
    cols = [d[0] for d in cursor.description]
    return [dict(zip(cols, row)) for row in cursor.fetchall()]


def _rows_to_markdown_table(rows: List[Dict[str, Any]]) -> str:
    if not rows:
        return "_No rows returned._"
    cols = list(rows[0].keys())
    header = "| " + " | ".join(cols) + " |"
    sep = "| " + " | ".join(["---"] * len(cols)) + " |"
    body = "\n".join(
        "| " + " | ".join(str(r.get(c, "")) for c in cols) + " |"
        for r in rows
    )
    return "\n".join([header, sep, body])


def _handle_hana_error(e: Exception) -> str:
    """Return a clear, actionable error string."""
    msg = str(e)
    if "authentication" in msg.lower() or "invalid username or password" in msg.lower():
        return "Error: Authentication failed. Check HANA_USER and HANA_PASSWORD."
    if "connection" in msg.lower() or "timeout" in msg.lower():
        return f"Error: Cannot connect to SAP HANA at {HANA_HOST}:{HANA_PORT}. Check network and HANA_HOST/HANA_PORT."
    if "insufficient privilege" in msg.lower() or "not authorized" in msg.lower():
        return f"Error: Permission denied — {msg}. Grant the required privilege to {HANA_USER}."
    if "does not exist" in msg.lower() or "invalid table name" in msg.lower():
        return f"Error: Object not found — {msg}. Use saphana_list_tables to verify names."
    return f"Error: {msg}"


def _safe_json(rows: List[Dict[str, Any]]) -> str:
    """Serialize rows, converting non-JSON-serializable types to strings."""
    def default(o: Any) -> str:
        return str(o)
    return json.dumps(rows, indent=2, default=default)


# ---------------------------------------------------------------------------
# Pydantic input models
# ---------------------------------------------------------------------------

class ExecuteQueryInput(BaseModel):
    """Input for executing a read-only SQL query."""
    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")

    sql: str = Field(
        ...,
        description="SQL SELECT statement to execute (e.g., 'SELECT * FROM MY_SCHEMA.MY_TABLE LIMIT 10')",
        min_length=6,
        max_length=32_000,
    )
    limit: Optional[int] = Field(
        default=DEFAULT_QUERY_LIMIT,
        description=f"Maximum rows to return (1-{MAX_QUERY_LIMIT}). Default {DEFAULT_QUERY_LIMIT}.",
        ge=1,
        le=MAX_QUERY_LIMIT,
    )
    response_format: ResponseFormat = Field(
        default=ResponseFormat.MARKDOWN,
        description="Output format: 'markdown' for human-readable, 'json' for machine-readable",
    )

    @field_validator("sql")
    @classmethod
    def no_dml(cls, v: str) -> str:
        first = v.strip().split()[0].upper()
        if first in {"INSERT", "UPDATE", "DELETE", "DROP", "TRUNCATE", "ALTER", "CREATE"}:
            raise ValueError(
                f"Only SELECT statements are allowed. Got: {first}. "
                "Use saphana_execute_dml for write operations."
            )
        return v


class ListSchemasInput(BaseModel):
    """Input for listing schemas."""
    model_config = ConfigDict(extra="forbid")

    response_format: ResponseFormat = Field(default=ResponseFormat.MARKDOWN)


class ListTablesInput(BaseModel):
    """Input for listing tables/views in a schema."""
    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")

    schema_name: str = Field(
        ...,
        description="Schema name to list tables from (e.g., 'MY_SCHEMA', 'SYS')",
        min_length=1,
        max_length=256,
    )
    object_type: Optional[str] = Field(
        default=None,
        description="Filter by object type: 'TABLE', 'VIEW', or None for both",
    )
    search: Optional[str] = Field(
        default=None,
        description="Optional partial name filter (case-insensitive)",
        max_length=200,
    )
    limit: Optional[int] = Field(default=50, ge=1, le=500)
    response_format: ResponseFormat = Field(default=ResponseFormat.MARKDOWN)


class DescribeTableInput(BaseModel):
    """Input for describing a table's columns."""
    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")

    schema_name: str = Field(..., description="Schema name", min_length=1, max_length=256)
    table_name: str = Field(..., description="Table or view name", min_length=1, max_length=256)
    response_format: ResponseFormat = Field(default=ResponseFormat.MARKDOWN)


class TableSampleInput(BaseModel):
    """Input for sampling rows from a table."""
    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")

    schema_name: str = Field(..., description="Schema name", min_length=1, max_length=256)
    table_name: str = Field(..., description="Table name", min_length=1, max_length=256)
    sample_size: Optional[int] = Field(
        default=10,
        description="Number of rows to sample (1-500)",
        ge=1,
        le=500,
    )
    response_format: ResponseFormat = Field(default=ResponseFormat.MARKDOWN)


class TableStatsInput(BaseModel):
    """Input for getting table statistics."""
    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")

    schema_name: str = Field(..., description="Schema name", min_length=1, max_length=256)
    table_name: str = Field(..., description="Table name", min_length=1, max_length=256)


class ChunkedExportInput(BaseModel):
    """Input for exporting large query results in chunks."""
    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")

    sql: str = Field(
        ...,
        description="SQL SELECT statement for bulk export (no LIMIT needed — handled automatically)",
        min_length=6,
        max_length=32_000,
    )
    chunk_size: Optional[int] = Field(
        default=DEFAULT_CHUNK_SIZE,
        description=f"Rows per chunk (1-{MAX_CHUNK_SIZE}). Default {DEFAULT_CHUNK_SIZE}.",
        ge=1,
        le=MAX_CHUNK_SIZE,
    )
    chunk_index: Optional[int] = Field(
        default=0,
        description="Zero-based chunk index to retrieve (use has_more to paginate)",
        ge=0,
    )

    @field_validator("sql")
    @classmethod
    def must_be_select(cls, v: str) -> str:
        first = v.strip().split()[0].upper()
        if first != "SELECT":
            raise ValueError("Only SELECT statements are supported for chunked export.")
        return v


class SearchTablesInput(BaseModel):
    """Input for searching tables across all schemas."""
    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")

    search: str = Field(
        ...,
        description="Partial table name to search for (case-insensitive)",
        min_length=1,
        max_length=200,
    )
    schema_filter: Optional[str] = Field(
        default=None,
        description="Limit search to a specific schema (optional)",
        max_length=256,
    )
    limit: Optional[int] = Field(default=50, ge=1, le=200)
    response_format: ResponseFormat = Field(default=ResponseFormat.MARKDOWN)


class ColumnStatsInput(BaseModel):
    """Input for column-level statistics."""
    model_config = ConfigDict(str_strip_whitespace=True, extra="forbid")

    schema_name: str = Field(..., description="Schema name", min_length=1, max_length=256)
    table_name: str = Field(..., description="Table name", min_length=1, max_length=256)
    column_name: str = Field(..., description="Column name to profile", min_length=1, max_length=256)


# ---------------------------------------------------------------------------
# Tools
# ---------------------------------------------------------------------------

@mcp.tool(
    name="saphana_execute_query",
    annotations={
        "title": "Execute SAP HANA SQL Query",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": True,
    },
)
async def saphana_execute_query(params: ExecuteQueryInput, ctx: Context) -> str:
    """Execute a read-only SQL SELECT query against SAP HANA.

    Runs any SELECT statement and returns results up to the specified limit.
    For large result sets (>10,000 rows), use saphana_chunked_export instead.

    Args:
        params (ExecuteQueryInput):
            - sql (str): SQL SELECT statement
            - limit (int): Max rows to return (default 100, max 10000)
            - response_format (str): 'markdown' or 'json'

    Returns:
        str: Query results as a markdown table or JSON array.

    Examples:
        - "SELECT TOP 20 * FROM MY_SCHEMA.SALES WHERE YEAR = 2024"
        - "SELECT COUNT(*) AS CNT FROM MY_SCHEMA.ORDERS"
    """
    try:
        conn = _get_conn(ctx)
        cursor = conn.cursor()

        # Wrap in a subquery with LIMIT to safely cap rows without mutating the
        # original SQL (avoids fragile TOP injection that breaks on subqueries).
        sql = params.sql.strip()
        upper = sql.upper()
        if "TOP " not in upper and "LIMIT " not in upper and "FETCH " not in upper:
            sql = f"SELECT * FROM ({sql}) AS __q__ LIMIT {params.limit}"

        cursor.execute(sql)
        rows = _cursor_to_rows(cursor)
        cursor.close()

        if not rows:
            return "Query returned no rows."

        if params.response_format == ResponseFormat.JSON:
            return _safe_json(rows)

        header = f"## Query Results ({len(rows)} rows)\n\n"
        return header + _rows_to_markdown_table(rows)

    except Exception as e:
        return _handle_hana_error(e)


@mcp.tool(
    name="saphana_list_schemas",
    annotations={
        "title": "List SAP HANA Schemas",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": True,
    },
)
async def saphana_list_schemas(params: ListSchemasInput, ctx: Context) -> str:
    """List all accessible schemas in SAP HANA.

    Returns schemas the current user has at least one privilege on.
    System schemas (SYS, _SYS_*) are included.

    Args:
        params (ListSchemasInput):
            - response_format (str): 'markdown' or 'json'

    Returns:
        str: List of schema names with owner and creation date.
    """
    try:
        conn = _get_conn(ctx)
        cursor = conn.cursor()
        cursor.execute(
            """
            SELECT SCHEMA_NAME, SCHEMA_OWNER, CREATE_TIME
            FROM SYS.SCHEMAS
            ORDER BY SCHEMA_NAME
            """
        )
        rows = _cursor_to_rows(cursor)
        cursor.close()

        if not rows:
            return "No schemas found."

        if params.response_format == ResponseFormat.JSON:
            return _safe_json(rows)

        lines = [f"## SAP HANA Schemas ({len(rows)} total)\n"]
        for r in rows:
            lines.append(
                f"- **{r['SCHEMA_NAME']}** "
                f"(owner: {r.get('SCHEMA_OWNER', 'N/A')}, "
                f"created: {r.get('CREATE_TIME', 'N/A')})"
            )
        return "\n".join(lines)

    except Exception as e:
        return _handle_hana_error(e)


@mcp.tool(
    name="saphana_list_tables",
    annotations={
        "title": "List Tables in SAP HANA Schema",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": True,
    },
)
async def saphana_list_tables(params: ListTablesInput, ctx: Context) -> str:
    """List tables and/or views in a specific SAP HANA schema.

    Args:
        params (ListTablesInput):
            - schema_name (str): Schema to inspect
            - object_type (str, optional): 'TABLE', 'VIEW', or None for both
            - search (str, optional): Partial name filter
            - limit (int): Max objects to return (default 50)
            - response_format (str): 'markdown' or 'json'

    Returns:
        str: Table/view names with type and row count.
    """
    try:
        conn = _get_conn(ctx)
        cursor = conn.cursor()

        # SYS.TABLES is accessible to all users; SYS.M_TABLES requires MONITORING
        # privilege. We try the richer join first and fall back gracefully.
        conditions_t = ["t.SCHEMA_NAME = ?"]
        bind: List[Any] = [params.schema_name.upper()]

        if params.object_type:
            conditions_t.append("t.TABLE_TYPE = ?")
            bind.append(params.object_type.upper())

        if params.search:
            conditions_t.append("UPPER(t.TABLE_NAME) LIKE ?")
            bind.append(f"%{params.search.upper()}%")

        where_t = " AND ".join(conditions_t)

        try:
            cursor.execute(
                f"""
                SELECT TOP {params.limit}
                    t.TABLE_NAME,
                    t.TABLE_TYPE,
                    m.RECORD_COUNT,
                    m.TABLE_SIZE
                FROM SYS.TABLES t
                LEFT JOIN SYS.M_TABLES m
                    ON t.SCHEMA_NAME = m.SCHEMA_NAME AND t.TABLE_NAME = m.TABLE_NAME
                WHERE {where_t}
                ORDER BY t.TABLE_NAME
                """,
                bind,
            )
        except Exception:
            # Fall back to SYS.TABLES only (no size/count) if M_TABLES is not accessible
            cursor.execute(
                f"""
                SELECT TOP {params.limit}
                    TABLE_NAME,
                    TABLE_TYPE,
                    NULL AS RECORD_COUNT,
                    NULL AS TABLE_SIZE
                FROM SYS.TABLES
                WHERE {where_t.replace('t.', '')}
                ORDER BY TABLE_NAME
                """,
                bind,
            )

        rows = _cursor_to_rows(cursor)
        cursor.close()

        if not rows:
            return f"No tables found in schema '{params.schema_name}'."

        if params.response_format == ResponseFormat.JSON:
            return _safe_json(rows)

        lines = [f"## Tables in {params.schema_name} ({len(rows)} shown)\n"]
        for r in rows:
            count = r.get("RECORD_COUNT")
            size = r.get("TABLE_SIZE")
            count_str = f"{count:,} rows" if count is not None else "row count N/A"
            size_str = f", {size / 1_048_576:.1f} MB" if size is not None else ""
            lines.append(
                f"- **{r['TABLE_NAME']}** ({r.get('TABLE_TYPE', '?')}) "
                f"— {count_str}{size_str}"
            )
        return "\n".join(lines)

    except Exception as e:
        return _handle_hana_error(e)


@mcp.tool(
    name="saphana_describe_table",
    annotations={
        "title": "Describe SAP HANA Table Schema",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": True,
    },
)
async def saphana_describe_table(params: DescribeTableInput, ctx: Context) -> str:
    """Describe the column structure of a SAP HANA table or view.

    Returns column names, data types, nullability, and default values.

    Args:
        params (DescribeTableInput):
            - schema_name (str): Schema name
            - table_name (str): Table or view name
            - response_format (str): 'markdown' or 'json'

    Returns:
        str: Column definitions as a markdown table or JSON array.
    """
    try:
        conn = _get_conn(ctx)
        cursor = conn.cursor()
        cursor.execute(
            """
            SELECT
                COLUMN_NAME,
                DATA_TYPE_NAME,
                LENGTH,
                SCALE,
                IS_NULLABLE,
                DEFAULT_VALUE,
                COMMENTS
            FROM SYS.TABLE_COLUMNS
            WHERE SCHEMA_NAME = ? AND TABLE_NAME = ?
            ORDER BY POSITION
            """,
            [params.schema_name.upper(), params.table_name.upper()],
        )
        rows = _cursor_to_rows(cursor)
        cursor.close()

        if not rows:
            return (
                f"No columns found for {params.schema_name}.{params.table_name}. "
                "Check the schema/table name with saphana_list_tables."
            )

        if params.response_format == ResponseFormat.JSON:
            return _safe_json(rows)

        lines = [
            f"## {params.schema_name}.{params.table_name} — {len(rows)} columns\n",
            "| Column | Type | Length | Nullable | Default | Notes |",
            "|--------|------|--------|----------|---------|-------|",
        ]
        for r in rows:
            dtype = r["DATA_TYPE_NAME"]
            if r.get("LENGTH"):
                dtype += f"({r['LENGTH']}"
                if r.get("SCALE"):
                    dtype += f",{r['SCALE']}"
                dtype += ")"
            lines.append(
                f"| {r['COLUMN_NAME']} | {dtype} | {r.get('LENGTH', '')} "
                f"| {r.get('IS_NULLABLE', '')} | {r.get('DEFAULT_VALUE', '')} "
                f"| {r.get('COMMENTS', '')} |"
            )
        return "\n".join(lines)

    except Exception as e:
        return _handle_hana_error(e)


@mcp.tool(
    name="saphana_get_table_sample",
    annotations={
        "title": "Sample Rows from SAP HANA Table",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": True,
    },
)
async def saphana_get_table_sample(params: TableSampleInput, ctx: Context) -> str:
    """Fetch a sample of rows from a SAP HANA table.

    Useful for data profiling and understanding table contents before
    running complex queries.

    Args:
        params (TableSampleInput):
            - schema_name (str): Schema name
            - table_name (str): Table name
            - sample_size (int): Rows to return (default 10, max 500)
            - response_format (str): 'markdown' or 'json'

    Returns:
        str: Sample rows as a markdown table or JSON array.
    """
    try:
        conn = _get_conn(ctx)
        cursor = conn.cursor()
        # Quoted identifiers protect against schema/table names with special chars
        cursor.execute(
            f'SELECT TOP {params.sample_size} * FROM "{params.schema_name.upper()}"."{params.table_name.upper()}"'
        )
        rows = _cursor_to_rows(cursor)
        cursor.close()

        if not rows:
            return f"Table {params.schema_name}.{params.table_name} is empty."

        if params.response_format == ResponseFormat.JSON:
            return _safe_json(rows)

        header = f"## Sample: {params.schema_name}.{params.table_name} ({len(rows)} rows)\n\n"
        return header + _rows_to_markdown_table(rows)

    except Exception as e:
        return _handle_hana_error(e)


@mcp.tool(
    name="saphana_get_table_stats",
    annotations={
        "title": "SAP HANA Table Statistics",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": True,
    },
)
async def saphana_get_table_stats(params: TableStatsInput, ctx: Context) -> str:
    """Get row count, disk size, and memory footprint for a SAP HANA table.

    Reads from SYS.M_TABLES (monitoring view) — returns live statistics.

    Args:
        params (TableStatsInput):
            - schema_name (str): Schema name
            - table_name (str): Table name

    Returns:
        str: Table statistics including record count, table size, and memory size.
    """
    try:
        conn = _get_conn(ctx)
        cursor = conn.cursor()
        schema = params.schema_name.upper()
        table = params.table_name.upper()

        # Try SYS.M_TABLES (requires MONITORING privilege) for full stats
        m_rows: List[Dict[str, Any]] = []
        try:
            cursor.execute(
                """
                SELECT
                    RECORD_COUNT,
                    TABLE_SIZE,
                    MEMORY_SIZE_IN_TOTAL,
                    IS_COLUMN_TABLE,
                    PARTITION_COUNT
                FROM SYS.M_TABLES
                WHERE SCHEMA_NAME = ? AND TABLE_NAME = ?
                """,
                [schema, table],
            )
            m_rows = _cursor_to_rows(cursor)
        except Exception:
            pass  # MONITORING privilege not available; fall back below

        if m_rows:
            r = m_rows[0]
            size_mb = (r.get("TABLE_SIZE") or 0) / 1_048_576
            mem_mb = (r.get("MEMORY_SIZE_IN_TOTAL") or 0) / 1_048_576
            table_type = "Column Store" if r.get("IS_COLUMN_TABLE") == "TRUE" else "Row Store"
            return (
                f"## {schema}.{table}\n\n"
                f"- **Row count**: {r.get('RECORD_COUNT', 0):,}\n"
                f"- **Disk size**: {size_mb:.2f} MB\n"
                f"- **Memory footprint**: {mem_mb:.2f} MB\n"
                f"- **Store type**: {table_type}\n"
                f"- **Partitions**: {r.get('PARTITION_COUNT', 1)}\n"
            )

        # Fallback: live COUNT(*) — always works if SELECT privilege is granted
        cursor.execute(
            f'SELECT COUNT(*) AS RECORD_COUNT FROM "{schema}"."{table}"'
        )
        count_rows = _cursor_to_rows(cursor)
        cursor.close()

        if not count_rows:
            return (
                f"No stats found for {schema}.{table}. "
                "The table may not exist or you may lack SELECT privilege."
            )

        count = count_rows[0].get("RECORD_COUNT", 0)
        return (
            f"## {schema}.{table}\n\n"
            f"- **Row count**: {count:,}\n"
            f"- **Disk size**: N/A (requires MONITORING privilege)\n"
            f"- **Memory footprint**: N/A (requires MONITORING privilege)\n"
        )

    except Exception as e:
        return _handle_hana_error(e)


@mcp.tool(
    name="saphana_chunked_export",
    annotations={
        "title": "Chunked Export of Large SAP HANA Query",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": True,
    },
)
async def saphana_chunked_export(params: ChunkedExportInput, ctx: Context) -> str:
    """Export large SAP HANA query results in manageable chunks.

    Designed for large data volumes. Uses server-side cursor pagination via
    LIMIT/OFFSET to avoid loading all rows into memory at once.

    Call repeatedly, incrementing chunk_index, until has_more is false.

    Args:
        params (ChunkedExportInput):
            - sql (str): SELECT statement (no LIMIT needed)
            - chunk_size (int): Rows per chunk (default 1000, max 50000)
            - chunk_index (int): Zero-based page index (default 0)

    Returns:
        str: JSON with keys:
            - chunk_index (int): Current chunk index
            - chunk_size (int): Requested chunk size
            - row_count (int): Actual rows in this chunk
            - has_more (bool): True if more chunks exist
            - columns (list[str]): Column names
            - rows (list[dict]): Row data

    Examples:
        - Export all of MY_SCHEMA.SALES: sql="SELECT * FROM MY_SCHEMA.SALES", chunk_index=0
        - Next page: same sql, chunk_index=1
    """
    try:
        conn = _get_conn(ctx)
        cursor = conn.cursor()

        offset = params.chunk_index * params.chunk_size
        # HANA supports LIMIT/OFFSET
        paginated_sql = (
            f"SELECT * FROM ({params.sql}) AS __export_subquery__ "
            f"LIMIT {params.chunk_size + 1} OFFSET {offset}"
        )

        cursor.execute(paginated_sql)
        # Fetch one extra row to detect has_more
        raw_rows = cursor.fetchmany(params.chunk_size + 1)
        cols = [d[0] for d in cursor.description] if cursor.description else []
        cursor.close()

        has_more = len(raw_rows) > params.chunk_size
        rows_to_return = raw_rows[:params.chunk_size]

        dicts = [dict(zip(cols, row)) for row in rows_to_return]

        result = {
            "chunk_index": params.chunk_index,
            "chunk_size": params.chunk_size,
            "row_count": len(dicts),
            "has_more": has_more,
            "next_chunk_index": params.chunk_index + 1 if has_more else None,
            "columns": cols,
            "rows": dicts,
        }

        await ctx.report_progress(
            1.0 if not has_more else 0.5,
            f"Chunk {params.chunk_index}: {len(dicts)} rows fetched.",
        )

        return _safe_json(result)

    except Exception as e:
        return _handle_hana_error(e)


@mcp.tool(
    name="saphana_search_tables",
    annotations={
        "title": "Search SAP HANA Tables by Name",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": True,
    },
)
async def saphana_search_tables(params: SearchTablesInput, ctx: Context) -> str:
    """Search for tables or views matching a name pattern across all schemas.

    Args:
        params (SearchTablesInput):
            - search (str): Partial table name (case-insensitive)
            - schema_filter (str, optional): Restrict to a specific schema
            - limit (int): Max results (default 50)
            - response_format (str): 'markdown' or 'json'

    Returns:
        str: Matching table/view names with schema and row count.
    """
    try:
        conn = _get_conn(ctx)
        cursor = conn.cursor()

        conditions = ["UPPER(t.TABLE_NAME) LIKE ?"]
        bind: List[Any] = [f"%{params.search.upper()}%"]

        if params.schema_filter:
            conditions.append("t.SCHEMA_NAME = ?")
            bind.append(params.schema_filter.upper())

        where = " AND ".join(conditions)

        try:
            cursor.execute(
                f"""
                SELECT TOP {params.limit}
                    t.SCHEMA_NAME, t.TABLE_NAME, t.TABLE_TYPE, m.RECORD_COUNT
                FROM SYS.TABLES t
                LEFT JOIN SYS.M_TABLES m
                    ON t.SCHEMA_NAME = m.SCHEMA_NAME AND t.TABLE_NAME = m.TABLE_NAME
                WHERE {where}
                ORDER BY t.SCHEMA_NAME, t.TABLE_NAME
                """,
                bind,
            )
        except Exception:
            # Fallback without M_TABLES join
            plain_where = where.replace("t.", "")
            cursor.execute(
                f"""
                SELECT TOP {params.limit}
                    SCHEMA_NAME, TABLE_NAME, TABLE_TYPE, NULL AS RECORD_COUNT
                FROM SYS.TABLES
                WHERE {plain_where}
                ORDER BY SCHEMA_NAME, TABLE_NAME
                """,
                bind,
            )

        rows = _cursor_to_rows(cursor)
        cursor.close()

        if not rows:
            return f"No tables found matching '{params.search}'."

        if params.response_format == ResponseFormat.JSON:
            return _safe_json(rows)

        lines = [f"## Tables matching '{params.search}' ({len(rows)} results)\n"]
        for r in rows:
            count = r.get("RECORD_COUNT")
            count_str = f"{count:,} rows" if count is not None else "row count N/A"
            lines.append(
                f"- **{r['SCHEMA_NAME']}.{r['TABLE_NAME']}** "
                f"({r.get('TABLE_TYPE', '?')}) — {count_str}"
            )
        return "\n".join(lines)

    except Exception as e:
        return _handle_hana_error(e)


@mcp.tool(
    name="saphana_get_column_stats",
    annotations={
        "title": "SAP HANA Column Statistics",
        "readOnlyHint": True,
        "destructiveHint": False,
        "idempotentHint": True,
        "openWorldHint": True,
    },
)
async def saphana_get_column_stats(params: ColumnStatsInput, ctx: Context) -> str:
    """Profile a single column: min, max, count, null count, distinct count.

    Runs live aggregation queries against the table. May be slow on
    very large tables — use saphana_get_table_stats first to check size.

    Args:
        params (ColumnStatsInput):
            - schema_name (str): Schema name
            - table_name (str): Table name
            - column_name (str): Column to profile

    Returns:
        str: Column statistics including min, max, count, nulls, distinct values.
    """
    try:
        conn = _get_conn(ctx)
        cursor = conn.cursor()

        col = f'"{params.column_name.upper()}"'
        tbl = f'"{params.schema_name.upper()}"."{params.table_name.upper()}"'

        cursor.execute(
            f"""
            SELECT
                COUNT(*) AS TOTAL_ROWS,
                COUNT({col}) AS NON_NULL_COUNT,
                COUNT(*) - COUNT({col}) AS NULL_COUNT,
                COUNT(DISTINCT {col}) AS DISTINCT_COUNT,
                MIN({col}) AS MIN_VALUE,
                MAX({col}) AS MAX_VALUE
            FROM {tbl}
            """
        )
        rows = _cursor_to_rows(cursor)
        cursor.close()

        if not rows:
            return "Could not compute statistics."

        r = rows[0]
        total = r.get("TOTAL_ROWS", 0) or 0
        non_null = r.get("NON_NULL_COUNT", 0) or 0
        null_pct = (r.get("NULL_COUNT", 0) / total * 100) if total else 0

        return (
            f"## Column Stats: {params.schema_name}.{params.table_name}.{params.column_name}\n\n"
            f"- **Total rows**: {total:,}\n"
            f"- **Non-null**: {non_null:,}\n"
            f"- **Null count**: {r.get('NULL_COUNT', 0):,} ({null_pct:.1f}%)\n"
            f"- **Distinct values**: {r.get('DISTINCT_COUNT', 0):,}\n"
            f"- **Min**: {r.get('MIN_VALUE', 'N/A')}\n"
            f"- **Max**: {r.get('MAX_VALUE', 'N/A')}\n"
        )

    except Exception as e:
        return _handle_hana_error(e)


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main() -> None:
    """CLI entrypoint (used by pyproject.toml scripts)."""
    mcp.run()


if __name__ == "__main__":
    main()
