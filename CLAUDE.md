# CLAUDE.md — Session Context for mcp-saphana

This file gives a Claude Code session full context to continue work on this project.

---

## What This Project Is

A Python FastMCP server that connects SAP HANA to MCP clients (Claude, TextQL, etc.).
Primary use case: TextQL querying large SAP HANA data volumes via MCP, with a direct
chunked-export path for bypassing MCP overhead on large datasets.

---

## Current State (as of 2026-02-20)

### Completed
- `server.py` — single-file FastMCP server with 9 read-only tools
- `pyproject.toml` — dependencies and CLI entrypoint (`mcp-saphana`)
- `.env.example` — connection config template
- `.gitignore` — protects `.env` from accidental commit
- `evaluation.xml` — 10-question eval targeting HANA system catalog (Q8 needs real instance answer)
- `README.md` — full documentation

### Not Yet Implemented
- **Write tools** — `saphana_execute_dml` for INSERT/UPDATE/DELETE (add with `destructiveHint: true`)
- **Connection pooling** — needed for high-concurrency / streamable HTTP transport
- **Streaming HTTP transport** — currently stdio only; change `mcp.run(transport="streamable_http")` for remote deployment
- **Tests** — no pytest suite yet

---

## Key Design Decisions

| Decision | Rationale |
|----------|-----------|
| `hdbcli` (not JDBC/ODBC) | SAP's native Python driver; best performance, no Java runtime |
| Single persistent connection via lifespan | Avoids per-request connection overhead |
| `SYS.TABLES` as primary for list/search | Accessible to all users; `SYS.M_TABLES` (size/count) requires MONITORING privilege |
| `M_TABLES` fallback to `COUNT(*)` | Gracefully handles non-admin users |
| Subquery wrap for LIMIT in `execute_query` | `SELECT * FROM (user_sql) AS __q__ LIMIT N` — safe for queries with subqueries |
| `OFFSET`-based chunking in `chunked_export` | Simple, works universally; note: slow at very high offsets |
| stdio transport | Local/simple deployment; switch to streamable_http for multi-client |

---

## File Map

```
server.py           Main server — all tools, models, lifespan, helpers
pyproject.toml      Dependencies: mcp, hdbcli, pydantic, python-dotenv
.env.example        Template for HANA_HOST, HANA_PORT, HANA_USER, HANA_PASSWORD
.gitignore          Excludes .env, __pycache__, .venv
README.md           User-facing documentation
evaluation.xml      10 eval Q&A pairs (Q8 answer = FILL_IN_FROM_YOUR_INSTANCE)
CLAUDE.md           This file — session handoff context
```

---

## Environment Variables

| Variable | Required | Default | Notes |
|----------|----------|---------|-------|
| `HANA_HOST` | Yes | — | HANA server hostname or IP |
| `HANA_PORT` | No | `39015` | 39015 (single), 30013 (multi-tenant system), 443 (Cloud) |
| `HANA_USER` | Yes | — | DB username |
| `HANA_PASSWORD` | Yes | — | DB password |
| `HANA_DATABASE` | No | `""` | Tenant DB name (HANA Cloud / multi-tenant only) |
| `HANA_ENCRYPT` | No | `false` | Set `true` for HANA Cloud or TLS-enabled instances |
| `HANA_SSL_VALIDATE_CERTIFICATE` | No | `true` | Set `false` only for self-signed certs in dev |

---

## How to Run

```bash
pip install -e .
cp .env.example .env  # fill in credentials
python server.py      # starts stdio MCP server
```

---

## How to Add a Write Tool

1. Add a Pydantic input model
2. Define the tool with `destructiveHint: True`, `readOnlyHint: False`
3. Use parameterized queries (`cursor.execute(sql, [params])`) — never f-strings for user data
4. Example stub:
```python
@mcp.tool(name="saphana_execute_dml", annotations={"destructiveHint": True, "readOnlyHint": False})
async def saphana_execute_dml(params: ExecuteDmlInput, ctx: Context) -> str:
    conn = _get_conn(ctx)
    cursor = conn.cursor()
    cursor.execute(params.sql, params.bind_values or [])
    conn.commit()
    return f"Rows affected: {cursor.rowcount}"
```

---

## Conversation History Summary

1. User asked about connecting TextQL to SAP HANA directly (outside MCP) for large data volumes
2. We surveyed all 3rd-party HANA connection methods
3. User chose: build **both** an MCP server + direct fallback path for large volumes
4. Used `/document-skills:mcp-builder` skill to scaffold the project
5. Built `server.py` with FastMCP + hdbcli, 9 tools, lifespan connection, chunked export
6. Identified and fixed 6 gaps: missing `main()`, `M_TABLES` privilege issue, no dotenv, fragile TOP injection, missing `.gitignore`, missing evaluations
7. All fixes applied and verified; pushed to GitHub as `scairnx/mcp-saphana`
