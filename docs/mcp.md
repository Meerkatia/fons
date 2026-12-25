# fons mcp: read-only data access for AI agents

`fons mcp` serves the sources in `sources.yaml` to an AI agent over the
[Model Context Protocol](https://modelcontextprotocol.io) on stdio. It is the same binary;
there is nothing else to install.

To reach it from other machines, with sign-in and per-person sources, see
[remote-mcp.md](remote-mcp.md) (`fons mcp --http`).

## Tools

| Tool | Arguments | Returns |
|---|---|---|
| `list_sources` | none | name, kind and `remote` flag of every source (never the URL or secrets) |
| `list_tables` | `source`, `schema` (optional, remote sources) | tables with row estimates, or a file source's columns |
| `describe` | `table` (`shop.public.orders`, `hive.default.events`, or `sales` for files) | columns, types, nullability |
| `peek` | `table`, `rows` (default 5, at most 50) | sample rows |
| `query` | `sql`, `source` (for redshift/trino/presto), `max_rows` (default 200) | `{columns, rows, row_count, truncated, masked_columns, as_of}`; `as_of` names the snapshot of each Iceberg table read |
| `definitions` | `search` (words from the question) or `names` (table names, comma-separated) | the repository's definitions of the matching tables; listed only with a `--context` from arche 1.8+ |

All are marked read-only (`readOnlyHint`). `definitions` reads no source: it searches the
definitions loaded at startup.

## What the agent cannot do

Each call opens a fresh in-process DuckDB, attaches only the sources it names (read-only),
and then locks it:

- **One SELECT only.** Anything else (`CREATE`, `COPY`, `ATTACH`, `INSTALL`, `SET`,
  `PRAGMA ... =`, several statements) is refused before it runs.
- **No files or network beyond the sources.** External access is turned off and the
  configuration is locked, so `read_csv('/etc/passwd')` or a new `ATTACH` fails. File sources
  still work because their folders are the only ones allowed.
- **Masked columns.** Columns that look personal or secret (email, phone, password, token,
  address, ...) come back as `•••`. Only the person starting the server can turn this off,
  with `fons mcp --no-mask`.
- **Capped results.** At most `--max-rows` rows per call (default 1,000), a memory limit per
  call (`--memory`, default 1 GB; `--threads`, default all cores) and a time limit (`--timeout`, default 60 s).
- **Compact replies.** Results come back as tab-separated text with one header line, which
  costs fewer tokens than JSON; `peek` cuts cells longer than 80 characters. A client that
  parses replies can ask for JSON with `fons mcp --format json` (or `FONS_MCP_FORMAT=json`).
- **Schema at startup.** When the server starts a session it lists the tables and columns of
  local sources (not Redshift, Trino, Presto, Snowflake or Spark) in its instructions to the
  client, so the agent can write its first query without a listing call. It goes through the
  same policy and audit record as `list_tables`, is left out past 6,000 characters or 5
  seconds, and `--schema-hint=false` (or `FONS_MCP_SCHEMA_HINT=0`) turns it off.
- **The repository's definitions.** `fons mcp --context fons-context.json` (or
  `FONS_MCP_CONTEXT`) adds what a repository's SQL says about the data, as found by
  [arche](https://github.com/Meerkatia/arche) (`arche.py REPO --fons` writes the file): which
  tables the code reads, how it joins them, which rows it keeps and how it computes columns.
  The schema at startup then lists the columns of those tables and only the names of the rest.
  A repository whose definitions do not all fit (arche's text stays under about 4,000
  characters) gets only the table names in the instructions; the agent calls `definitions`
  with words from the question (`repeat buyers`) and gets the few that match: their rows kept
  (`WHERE`, `HAVING`), joins, column expressions and the SQL's comments. Matching weighs words in
  the table name, then in its comments, then in its SQL, rare words more than common ones.
- **No secrets in replies.** Values of the `${VAR}` references in `sources.yaml` are removed
  from every error message.
- **The source's policy.** A `policy` in `sources.yaml` limits which tables may be read, masks
  more columns (even with `--no-mask`), lowers the row cap, and for Redshift, Trino and Presto
  refuses a query whose plan estimates too many rows read. See
  [sources-yaml.md#policy](sources-yaml.md#policy).
- **Data with its time.** An answer from an Iceberg source ends with the snapshot it was read
  from and its age (`lake.bike.status as of 2026-12-25T14:33:26Z, 4m ago, snapshot 3128…`), so
  the agent can say how fresh the number is. The same snapshot goes into the audit record.
- **A record of every call.** Each tool call is appended to `~/.local/state/fons/audit.jsonl`
  with the client's name, the SQL, rows, time and outcome; `fons log --surface mcp` shows it.

**Redshift, Trino, Presto, Snowflake and Spark** sources are not attached to DuckDB: `query` with
`source=<name>` sends the SQL to that engine. The same rules hold: one read-only statement
(writing keywords anywhere, `EXPLAIN ANALYZE`, `SELECT ... INTO` are refused before sending),
a `READ ONLY` transaction so the server refuses writes as well (Snowflake and Spark have none: use a read-only role or token), masking, the row cap and the
timeout, which cancels the remote query.

Calls run one at a time, so memory stays bounded: the server idles at about 30 MB and a
small query peaks around 75 MB (Linux amd64).

## Connect it

**Claude Code**

```bash
claude mcp add fons -- /absolute/path/to/fons mcp
```

**Claude Desktop** (`claude_desktop_config.json`), Cursor and other clients that start a
stdio server:

```json
{
  "mcpServers": {
    "fons": {
      "command": "/absolute/path/to/fons",
      "args": ["mcp"],
      "env": { "SHOP_PG_PASSWORD": "..." }
    }
  }
}
```

Desktop apps do not inherit your shell's environment, so a `${VAR}` that a source needs
must be set in `env` there (which stores it in that file), or the source fails with
"environment variable ... is not set". File sources need nothing.

Then ask the agent, for example: "Which plan has the most orders this month? Use fons."
