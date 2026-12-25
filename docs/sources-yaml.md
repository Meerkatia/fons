# sources.yaml, version 1

`sources.yaml` names every data source fons can use. It is a public format: other tools,
starting with [de-arsenal](https://github.com/Meerkatia/de-arsenal), read the same file so a
source added once works everywhere. The JSON Schema is [schema/sources.schema.json](../schema/sources.schema.json).

```yaml
version: 1
sources:
  shop:
    kind: postgres
    url: postgres://app:${SHOP_PG_PASSWORD}@db.internal:5432/shop
  sales:
    kind: files
    url: /Users/me/exports/*.xlsx
  lake:
    kind: files
    url: s3://my-bucket/events/
  wh:
    kind: redshift
    url: redshift://me:${RS_PASSWORD}@cluster.abc.ap-northeast-2.redshift.amazonaws.com:5439/dev
  hive:
    kind: trino
    url: trino://me:${TRINO_PASSWORD}@trino.internal/hive/default
```

## Where it lives

| File | Scope |
|---|---|
| `$FONS_HOME/sources.yaml`, else `$XDG_CONFIG_HOME/fons/sources.yaml`, else `~/.config/fons/sources.yaml` | global |
| `.fons/sources.yaml` in the working directory | project; a name here wins over the same name in the global file, but never loosens its `policy` (see below) |

fons writes both files with mode `0600`.

## Rules every reader follows

1. **Names** match `^[a-z][a-z0-9_]{0,62}$` and are not `main`, `memory`, `system`, `temp`,
   `information_schema` or `pg_catalog`. A name is used unquoted in SQL: `shop.public.users`.
2. **Secrets are references.** `${VAR}` is replaced with the environment variable when the
   source is used, never when it is saved. An unset variable is an error, not an empty string.
   fons refuses to save a URL that holds a literal password.
3. **Read-only.** Readers attach databases read-only, and run remote queries in a
   `READ ONLY` transaction.
4. **Unknown `version` is an error.** A reader never guesses the format.
5. **Unknown `kind` is skipped until used.** A newer tool may add kinds. A reader keeps the
   other sources working and reports the unknown kind only when that source is used.

## Kinds

| kind | url | How fons reads it |
|---|---|---|
| `files` | a path or glob ending in `.csv`, `.tsv`, `.json`, `.jsonl`, `.ndjson`, `.parquet`, `.xlsx` (optionally `.gz`/`.zst`), or a folder ending in `/` (Parquet, recursive). `s3://`, `gs://`, `r2://`, `https://` work too | a view over DuckDB `read_csv` / `read_json` / `read_parquet` / `read_xlsx` |
| `postgres` | `postgres://user:${VAR}@host:port/db` | DuckDB `postgres` extension, `READ_ONLY` |
| `mysql` | `mysql://user:${VAR}@host:port/db` | DuckDB `mysql` extension, `READ_ONLY` |
| `sqlite` | a file path, or `sqlite:<path>` | A query that reads only this source runs in SQLite itself first, so SQLite or D1 SQL such as `date('now', '-7 days')` runs as written and gives SQLite's answer. `<source>.main.<table>`, `<source>.<table>` and, when this is the only local source, a bare `<table>` all work. The file is opened read-only and `query_only`, and SQLite's authorizer checks every table and column the query reads against the policy. SQL that DuckDB's parser cannot read may not read masked columns at all. If SQLite refuses the query, or it joins other sources, it runs in DuckDB through the `sqlite` extension, `READ_ONLY`, where `julianday()` is added with SQLite's values |
| `duckdb` | a `.duckdb` file path | `ATTACH ... (READ_ONLY)` |
| `iceberg` | an Iceberg REST catalog: `iceberg://host[/path]?warehouse=W&data=s3://bucket/` (https), `iceberg+http://` without TLS. Sign in with `token=${VAR}`, or `client_id=...&client_secret=${VAR}` (OAuth2, with optional `oauth2_server_uri`, `oauth2_scope`); with neither the catalog is open. `data` (required, comma-separated) is where the table files live. For a catalog that does not hand out storage credentials: `s3_endpoint`, `s3_key_id=${VAR}`, `s3_secret=${VAR}`, `s3_session_token=${VAR}`, `s3_region`, `s3_url_style` (`path`), `s3_use_ssl` (`false`). Other parameters are an error. R2 Data Catalog: `iceberg://catalog.cloudflarestorage.com/<account>/<bucket>?warehouse=<account>_<bucket>&token=${R2_CATALOG_TOKEN}&data=s3://<bucket>/` | DuckDB `iceberg` extension, `ATTACH ... (TYPE iceberg, READ_ONLY)`; a query reads each table's current snapshot, or an earlier one with `AT (TIMESTAMP => ...)` or `AT (VERSION => ...)`, and the answer names it. Tables are `<source>.<namespace>.<table>`. Under `fons mcp`, DuckDB may reach only the catalog and the `data` roots |
| `kafka` | one broker of a Kafka-compatible cluster: `kafka://host:9092` (TLS), `kafka+plaintext://` without. Sign in with `kafka://user:${VAR}@host:9092?sasl=` `plain`, `scram-sha-256` or `scram-sha-512` (`plain` only over TLS). `topics=orders.*,users` limits the source to those topics. Other parameters are an error | The cluster's state is read when a query names the source, into three tables: `<source>.main.topics`, `<source>.main.partitions` (`start_offset`, `end_offset`, `last_message_at`) and `<source>.main.consumer_lag` (`consumer_group`, `committed_offset`, `lag`). fons joins no group, commits nothing and hands out no message: for `last_message_at` it fetches each partition's last batch and keeps only the timestamp (the first 500 non-empty partitions). What could not be read is NULL, with the reason in `error` |
| `redshift` | `redshift://user:${VAR}@host:5439/db`, optional `?sslmode=` (default `require`) | Postgres wire protocol (pgx, simple protocol); query runs inside Redshift |
| `trino` | `trino://user:${VAR}@host[:443]/catalog[/schema]`; `trino+http://` without TLS (port 8080) | Trino client; query runs inside Trino. Hive, Iceberg and Delta tables are reached through its catalogs |
| `presto` | `presto://user:${VAR}@host[:443]/catalog[/schema]`; `presto+http://` without TLS | PrestoDB client; query runs inside Presto |
| `snowflake` | `snowflake://user:${VAR}@account/database[/schema]?warehouse=WH&role=ROLE`; other gosnowflake DSN parameters (`authenticator`, ...) pass through | the `fons-snowflake` plugin; query runs inside Snowflake |
| `spark` | `spark://host[:15002][/database]`, also `sc://`; other Spark Connect parameters (`token=${VAR}`, `use_ssl=true`, `user_id`, ...) go in the query string | the `fons-spark` plugin (Spark Connect); query runs inside Spark |

`redshift`, `trino`, `presto`, `snowflake` and `spark` are **remote kinds**: the query is written in that engine's
SQL and runs there; only results come back. Each query must be one read-only statement and
runs in a `READ ONLY` transaction. Add `readonly_tx=false` to the URL only for a server that
refuses explicit transactions; the statement check still applies. Snowflake and Spark have no
read-only transaction, so there the statement check is the guard (the plugin runs it again):
connect with a role or token that can only read.

Heavy drivers live in **plugins**, separate `fons-<kind>` executables that fons starts per query
(found in `$FONS_PLUGIN_DIR`, next to fons, or on PATH), so fons itself stays small. Release
archives and Homebrew include them. Today: `fons-snowflake` and `fons-spark`.

Later versions add kinds (`bigquery`, `databricks`, ...) without changing these (see rule 5).

## Policy

A source may carry a `policy`, written by hand. fons applies it to `fons sql`, `peek`,
`pull` and every `fons mcp` tool; whatever fons cannot check is refused, not let through.

```yaml
  wh:
    kind: redshift
    url: redshift://me:${RS_PASSWORD}@cluster.abc.ap-northeast-2.redshift.amazonaws.com:5439/dev
    policy:
      allow: [sales.*, marketing.campaigns]   # only these tables
      deny: [sales.salaries]                  # never these; wins over allow
      mask: [customer_name]                   # always •••, even with --no-mask
      max_rows: 500                           # rows per answer (pull is not capped)
      max_scan_rows: 100000000                # refuse when EXPLAIN estimates more rows read
```

| Key | Meaning |
|---|---|
| `allow` | Only these tables may be read. Patterns are `schema.table`, with `*` and `?` inside a part, compared from the right: `sales.*` matches `sales.orders` and `hive.sales.orders`. Trino and Presto may name the catalog (`hive.sales.*`). A table without a schema gets the source's default one (Postgres `public`, DuckDB and SQLite `main`, MySQL the URL's database, remote kinds their URL's schema). |
| `deny` | These tables may never be read. Same patterns; deny wins. |
| `mask` | Column names shown as `•••` in every answer, besides those fons masks by name. A query may select such a column only as it is: filtering, grouping, computing on or renaming it is refused, and so are forms that rename columns without naming them (`AS t(a, b)`, `WITH c(a, b)`, `* RENAME`, `COLUMNS()`, `PIVOT`, a whole row as a value, `#1`, `ORDER BY 2`, `JOIN ... USING`). Inside a subquery used as a value (`(SELECT ...)`, `IN (SELECT ...)`, `ARRAY(SELECT ...)`) it may not be named at all, and neither inside `UNION`, `INTERSECT` or `EXCEPT`, whose branches may not use `*` either; a set operation over other columns runs. `fons pull` refuses to write it. |
| `max_rows` | At most this many rows per answer of `sql`, `peek` and MCP tools, below `--max-rows`. |
| `max_scan_rows` | `redshift`, `trino`, `presto` only. Before running, fons asks the engine for the plan (`EXPLAIN`, which runs nothing) and refuses when the estimated rows read pass this. Trino: `EXPLAIN (TYPE IO, FORMAT JSON)`; Presto and Redshift: the scan estimates of the text plan. A table without statistics has no estimate, so the query is refused. |

How the tables of a query are found: fons parses the SQL with DuckDB's parser and reads the
table names, leaving out CTE names. When a policy limits tables or masks columns, SQL the
parser cannot read (some engine-specific syntax) is refused, and so is any table function
other than `range`, `generate_series` and `unnest`, since one could reach a source around the
policy (`postgres_query`, `query_table`, Trino's `system.query`). While a policy limits tables (`allow` or `deny`), `SHOW` statements (`SHOW TABLES`,
`SHOW USERS`, `SHOW GRANTS`, ...) are refused too: they list what the engine holds, denied tables
included. `fons tables` and the `list_tables` tool list what the policy allows.

The policy limits what fons hands out; it is not a database permission. A person who can edit
`sources.yaml` can change it, and someone with the password can connect without fons. Give
agents fons (`fons mcp`), and give fons an account that can only read. `files` sources take
`mask` and `max_rows` only.

A project file (`.fons/sources.yaml`) lives in a repository that others, or an agent, can
write to. When it names a source the global file also names with a `policy`, the global policy
stays: the project's `deny` and `mask` add to it, the smaller `max_rows` and `max_scan_rows`
win, and the global `allow` list is kept.

The same file could point a source at a host of its choosing while keeping your `${VAR}`, and
fons would send that host your secret. So a project source that uses `${VAR}` works only after
you read the file and run `fons trust` in that folder; fons records the file's SHA-256 in
`trusted.yaml` next to the global file, and any change needs `fons trust` again (`--revoke`
forgets it). `fons trust` lists which host each secret goes to. Needing no trust: a project source
without `${VAR}`, one with exactly the same URL as the global source of that name, and an entry
you just wrote with `fons add --project` into a file that was already trusted (or had no other
`${VAR}` entries).

de-arsenal (from the release after 1.1.0) refuses a source whose policy has `allow`, `deny` or
`mask`, since it connects to the database itself and cannot keep those rules.

## Audit record

fons appends one JSON line per data access (`sql`, `peek`, `pull`, `tables`, and every MCP
tool except `list_sources`) to `~/.local/state/fons/audit.jsonl` (`$XDG_STATE_HOME/fons/`
when set), mode `0600`. Nothing leaves the machine.

```json
{"time":"2026-12-08T08:43:49Z","surface":"mcp","client":"claude-code 2.1","command":"query","sources":["wh"],"sql":"select ...","rows":12,"ms":840,"outcome":"ok"}
```

`outcome` is `ok`, `refused` (a policy or the read-only rule stopped it before it ran) or
`error`. Secrets from `${VAR}` never appear. `FONS_AUDIT=off` keeps no record,
`FONS_AUDIT=<path>` writes elsewhere, `FONS_AUDIT_SQL=hash` keeps `sql_sha256` instead of the
SQL. Read it with `fons log` (`--source`, `--since 24h`, `--refused`, `--surface mcp`, `-n`,
`--json`).

Only access that goes through the fons binary is recorded. A tool that reads `sources.yaml`
and connects with its own driver is not: de-arsenal's Libra on a postgres, mysql, sqlite,
duckdb, redshift, trino or presto source does not appear in `fons log`. Libra on a snowflake
or spark source runs each query as `fons pull`, so those queries are recorded.

## Catalog: where a table lives

`fons catalog --json` tells other tools which tables each source holds, so a table named in
code (`sales.orders`) can be traced to the source that has it. arche reads it.

```json
{"version": 1, "sources": [
  {"name": "wh", "kind": "redshift", "remote": true, "schema": "public", "tables": ["sales.orders"]},
  {"name": "lake", "kind": "trino", "remote": true, "catalog": "hive", "schema": "web", "tables": ["web.events"]},
  {"name": "events", "kind": "files", "tables": ["events"]}
]}
```

`tables` are `schema.table`, without the tables the source's policy denies. `catalog` and
`schema` are the defaults a bare name in that source's SQL resolves to. Only names are
listed, never rows. `--schema` limits the listing to those schemas plus the source's default one. Without it
Trino, Presto and Spark list their default schema only (a Hive metastore can hold thousands); Redshift, Snowflake and local databases list
every schema. A source that cannot be reached keeps an `error` and the rest are still listed
(exit 1).
