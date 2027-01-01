<a href="https://meerkatia.github.io/"><img src="docs/assets/meerkatia.svg" width="168" alt="Meerkatia"></a>

[Install](https://meerkatia.github.io/#install) · [Demo](https://meerkatia.github.io/#demo) · [Guide](https://meerkatia.github.io/projects/fons/)

<img src="docs/assets/meerkatia.webp" width="160" height="160" alt="Meerkatia · Aqueduct · Water engineer">

# fons

### Query anything. One binary.

<img src="docs/assets/terminal/fons.gif" width="760" alt="Real Bash session with fons 0.8.0: users.csv and shop.sqlite are registered, one query joins them into orders and revenue per plan, and a second query prints the email column as three dots">

<sub>A real run of fons 0.8.0: register a CSV file and a SQLite database, join them in one query. Emails stay masked. [How it was recorded](https://github.com/Meerkatia/meerkatia.github.io/tree/main/_demo/terminal)</sub>

fons registers a data source once and lets you query it, and join it with any other source,
in one line of SQL. It is a single Go binary with DuckDB inside. There is no server and no
daemon: each command starts, answers and exits.

[Install](#install) · [Claude Code](#claude-code-plugin-two-lines) · [Codex](#codex) · [한국어](README.ko.md)

## Install

Install a prebuilt binary from the releases (Linux and macOS, amd64 and arm64):

```bash
curl -fsSL https://raw.githubusercontent.com/Meerkatia/fons/main/install.sh | sh   # checks SHA-256
# or Homebrew (this repository is the tap)
brew tap Meerkatia/fons https://github.com/Meerkatia/fons
brew install Meerkatia/fons/fons
```

Run `fons version`. If the installer printed a PATH reminder, run
`export PATH="$HOME/.local/bin:$PATH"` and restart your agent with that PATH.

<details>
<summary>Build from a source checkout</summary>

Requires Go 1.27+, or any recent Go that downloads it automatically, and a C compiler, since DuckDB is linked in:

```bash
go build -trimpath -ldflags "-s -w" -o fons ./cmd/fons
```

</details>

### Codex

Install the fons binary first. Run these commands in a terminal and start a new Codex session:

```sh
codex plugin marketplace add Meerkatia/skills
codex plugin add fons@meerkatia
```

Check `fons ls` in the project directory. If empty, try the [first query](#first-query).

### Claude Code plugin: two lines

With fons installed, add it to Claude Code:

```text
/plugin marketplace add Meerkatia/skills
/plugin install fons@meerkatia
```

Claude then runs the fons commands in the shell, read-only. `fons-mcp@fons` installs the MCP
server instead. Details are under [For AI agents](#for-ai-agents-fons-mcp).

Maintainers: pushing a tag `vX.Y.Z` builds every platform and publishes the release
([.github/workflows/release.yml](.github/workflows/release.yml)).

## First query

Try this in a Linux or macOS terminal without a database account.

```bash
demo_dir=$(mktemp -d) && cd "$demo_dir" || exit 1
printf 'id,plan\n1,free\n2,paid\n3,free\n' > plans.csv
fons add demo_plans ./plans.csv --project
fons sql "select plan, count(*) as users from demo_plans group by plan order by plan" --format csv
```

Expect `free,2` and `paid,1`. The source is scoped to this temporary directory.
Open your agent here and ask “How many users are on each plan in demo_plans?”

### Connect your own data

```bash
fons add users ./exports/users.csv
fons add shop  'postgres://app:${SHOP_PG_PASSWORD}@db.internal/shop'
fons sql "select u.plan, count(*) from shop.public.orders o join users u on u.id = o.user_id group by 1"
```

> Status: early (0.x). CI runs file and local queries, and Postgres (also standing in for Redshift), Trino,
> Presto, Spark, an Iceberg REST catalog and Redpanda in containers. A real Redshift cluster, a Hive
> catalog and Kafka with TLS and SASL together have not been tested.

## Why

- **Small.** `fons ls` peaks at 30 MB of memory and `fons sql "select 42"` at 64 MB. The
  release binary is 93 MB (Linux amd64, stripped). CI fails if any of these passes its budget
  (40 MB, 120 MB, 120 MB).
- **Bounded.** Every query runs under a DuckDB memory limit, 1 GB by default (`--memory`);
  past it DuckDB spills to disk instead of taking the machine. A `count(distinct)` over
  30 million rows peaked at 311 MB with `--memory 256MB` and 573 MB with `--memory 4GB`.
- **Safe to hand to an agent.** Databases are attached read-only. Columns that look personal
  or secret (email, phone, password, token, address, ...) print as `•••` unless you pass
  `--no-mask`. Output stops at 1,000 rows unless you ask for more. Passwords never go in the
  config file: write `${VAR}` and fons reads the environment when the source is used.
- **Only what you name.** A query opens connections only to the sources it mentions.

## Commands

| Command | What it does |
|---|---|
| `fons add <name> <location> [--kind K] [--project]` | Register a source. The kind is detected from the location |
| `fons ls [--json]` | List sources, their kind, scope and location |
| `fons rm <name> [--project]` | Remove a source |
| `fons test <name>` | Connect and read a little. Exit 0 ok, 1 problem, 2 could not run |
| `fons tables <name>[.<schema>]` | Tables with row estimates, or a file's columns and types |
| `fons peek <name>[.<schema>.<table>] [-n 5]` | A few rows, sensitive columns masked |
| `fons sql "<query>" [--format table\|csv\|json] [--max-rows N] [--no-mask]` | Run SQL. `-` reads the query from stdin |
| `fons sql --on <name> "<query>"` | Run inside a remote source (Redshift, Trino, Presto, Snowflake, Spark), in its own SQL |
| `fons pull "<query or source.table>" -o out.parquet [--on <name>]` | Save a whole result to `.parquet`, `.csv` or `.json` |
| `fons mcp [--max-rows N] [--timeout 60s] [--no-mask]` | Serve read-only tools to an AI agent over MCP (stdio) |
| `fons mcp --http 127.0.0.1:8765` | The same tools over HTTP, with sign-in and per-person sources ([guide](docs/remote-mcp.md)) |
| `fons trust [--revoke]` | Let this project's `.fons/sources.yaml` use `${VAR}` secrets, as it is now |
| `fons catalog [<name>...] [--schema S] [--json]` | Which tables each source holds (names only, a policy's denied tables left out), for arche and other tools |
| `fons log [--source S] [--since 24h] [--refused] [--json]` | What was read, by whom (CLI or which MCP client), and what was refused |

Every command that queries, `fons mcp` included, takes `--memory` (default `1GB`, or `$FONS_MEMORY`)
and `--threads` (default all cores, or `$FONS_THREADS`). Queries sent with `--on` run on that
engine and use almost nothing locally.

## Sources

`fons add` works the kind out from the location. It also takes what you would copy from
DBeaver or DataGrip: a JDBC URL (`jdbc:redshift://...`, `jdbc:trino://host:8080/hive?user=me`,
`jdbc:snowflake://acct.snowflakecomputing.com/?db=...`), a `postgres://` URL that points at
Redshift (saved as `redshift://`), or a folder (`./data` becomes `./data/*.csv`). It says what
it changed. HiveServer2, ClickHouse, BigQuery, SQL Server and Oracle get a clear "not yet" with
what to use instead; `--kind` overrides the guess.

| Location | Kind |
|---|---|
| `./data/*.csv`, `.tsv`, `.json`, `.jsonl`, `.parquet`, `.xlsx`, also `s3://`, `gs://`, `https://` | `files` |
| a folder ending in `/` | `files`, Parquet read recursively |
| `postgres://user:${VAR}@host/db` | `postgres` |
| `mysql://user:${VAR}@host/db` | `mysql` |
| `./app.sqlite`, `./app.db` | `sqlite` |
| `./local.duckdb` | `duckdb` |
| `iceberg://catalog-host/path?warehouse=W&token=${VAR}&data=s3://bucket/` (`iceberg+http://` without TLS) | `iceberg` (an Iceberg REST catalog such as R2 Data Catalog; each table's current snapshot or an earlier one, read in fons) |
| `kafka://user:${VAR}@host:9092?sasl=scram-sha-256` (`kafka+plaintext://` without TLS) | `kafka` (Kafka or Redpanda: topics, offsets and consumer lag, never messages) |
| `redshift://user:${VAR}@host:5439/db` | `redshift` (runs remotely) |
| `trino://user:${VAR}@host/hive/default` (`trino+http://` without TLS) | `trino` (runs remotely; Hive, Iceberg, Delta via catalogs) |
| `presto://user:${VAR}@host/hive/default` (`presto+http://` without TLS) | `presto` (runs remotely) |
| `snowflake://user:${VAR}@account/db/schema?warehouse=WH&role=ROLE` | `snowflake` (runs remotely, through the `fons-snowflake` plugin) |
| `spark://host:15002/db?token=${VAR}` (or `sc://`) | `spark` (runs remotely over Spark Connect, through the `fons-spark` plugin) |

### Iceberg tables

An `iceberg` source is an Iceberg REST catalog: Cloudflare R2 Data Catalog, Apache Polaris,
Lakekeeper and others. fons attaches it read-only and reads each table's current snapshot, so
files that compaction replaced and rows a delete removed are not counted again, as they would be
by a `files` source over the table's folder. Tables are named `<source>.<namespace>.<table>`.

```sh
export R2_CATALOG_TOKEN=...   # an R2 API token with Admin Read only (catalog read + storage read)
fons add lake 'iceberg://catalog.cloudflarestorage.com/<account>/<bucket>?warehouse=<account>_<bucket>&token=${R2_CATALOG_TOKEN}&data=s3://<bucket>/'
fons sql "select count(*) from lake.default.events"
```

`data` names where the table files live; `fons mcp` lets DuckDB read files there and nowhere
else. A catalog that does not hand out storage credentials (a self-hosted one over MinIO) takes
`s3_endpoint`, `s3_key_id`, `s3_secret`, `s3_region`, `s3_url_style` and `s3_use_ssl`; see
[sources.yaml](docs/sources-yaml.md#kinds).

**When is this data from?** Every answer names the snapshot it was read from, on stderr, in the
`fons mcp` reply and in the audit record:

```text
$ fons sql "select count(*) as n from lake.seoul.bike_status_raw"
n
────
3900
lake.seoul.bike_status_raw as of 2026-12-25T14:33:26Z, 4m ago, snapshot 3128834636792566109
```

The time is when the snapshot was committed, not when the events in it happened. To run
the same query on the same data later, name the snapshot; to see the table as it was, name a
time. Both work until the catalog expires the snapshot.

```sql
select count(*) from lake.seoul.bike_status_raw AT (VERSION => 3128834636792566109)
select count(*) from lake.seoul.bike_status_raw AT (TIMESTAMP => TIMESTAMPTZ '2026-12-25 09:00:00+09')
```

A time without a zone is read as UTC. `fons log --json` shows the snapshots of past answers.

### Kafka and Redpanda

A `kafka` source answers how far a stream has come, not what is in it. Each query reads the
cluster's state into three tables:

| Table | Holds |
|---|---|
| `<source>.main.topics` | partitions, replicas, messages kept, time of the last message |
| `<source>.main.partitions` | start and end offset, leader, time of the last message |
| `<source>.main.consumer_lag` | per consumer group: committed offset, end offset, lag |

```sh
fons add bus 'kafka://me:${KAFKA_PASSWORD}@broker.example.com:9092?sasl=scram-sha-256'
fons sql "select topic, last_message_at from bus.main.topics order by 2"
fons sql "select consumer_group, sum(lag) from bus.main.consumer_lag group by 1"
```

fons joins no consumer group, commits no offset and shows no message. `messages` is the span
of offsets, so a compacted or transactional topic holds fewer.

Jobs that keep their offsets outside Kafka (Spark checkpoints, Flink, DE Arsenal's Hasta) are not
in `consumer_lag`. If the job writes the offset into its table, as Hasta does, one query over
both sources gives the lag:

```sql
with loaded as (
  select _kafka_partition as part, max(_kafka_offset) + 1 as next_offset
  from lake.seoul.bike_status_raw group by 1
)
select p."partition", p.end_offset - coalesce(l.next_offset, p.start_offset) as behind
from bus.main.partitions p left join loaded l on l.part = p."partition"
where p.topic = 'seoul.bike_status'
```

### Redshift, Trino, Presto, Hive, Snowflake and Spark

These engines run the query themselves; fons sends it and streams the result back, so a
billion-row table never comes to your laptop. Write the engine's own SQL and name tables
without the source prefix:

```bash
fons add wh   'redshift://me:${RS_PASSWORD}@cluster.abc.ap-northeast-2.redshift.amazonaws.com:5439/dev'
fons add hive 'trino://me:${TRINO_PASSWORD}@trino.internal/hive/default'
fons test hive
fons tables hive                 # tables in hive.default
fons peek wh.sales.orders
fons sql  --on hive "select dt, count(*) from events where dt >= '2026-12-01' group by 1"
fons pull --on wh "select * from sales.orders where placed >= current_date - 7" -o orders.parquet
```

Each query must be one read-only statement (`SELECT`, `WITH`, `SHOW`, `DESCRIBE`, `EXPLAIN`;
any `INSERT`, `INTO`, `CREATE`, `UNLOAD`, `EXPLAIN ANALYZE` ... is refused before it is sent),
and it runs inside a `READ ONLY` transaction so the server refuses writes too. Use an account
that is read-only on the server as well. Hive tables are reached through a Trino or Presto
catalog; fons does not talk to HiveServer2 directly. Snowflake and Spark have no read-only
transaction, so there the statement check (run again inside the plugin) is the guard: use a
read-only role or token. Spark is reached over Spark Connect (Spark 3.4+, port 15002);
`fons tables spark.<database>` lists a database's tables. `pull` writes Parquet with real types
(integers, doubles, exact decimals, dates, timestamps).

Databricks is Spark Connect on port 443 with a personal access token. A classic cluster takes
its id; serverless compute (the only kind on Free Edition) takes any UUID as a session id
(`uuidgen`). Unity Catalog names are `catalog.schema.table`: `fons tables dbx.samples.tpch`,
`fons peek dbx.samples.tpch.orders`, and `allow: [samples.tpch.*]` in a policy.

```bash
fons add dbx 'spark://${DATABRICKS_HOST}:443/default?use_ssl=true&token=${DATABRICKS_TOKEN}&x-databricks-cluster-id=${DATABRICKS_CLUSTER_ID}'
fons add dbx 'spark://${DATABRICKS_HOST}:443/default?use_ssl=true&token=${DATABRICKS_TOKEN}&x-databricks-session-id=<uuid>'   # serverless
```

Sources are saved in `~/.config/fons/sources.yaml`; `.fons/sources.yaml` in a project wins over
it. The format is public, so other tools can read the same sources:
[docs/sources-yaml.md](docs/sources-yaml.md).

## For AI agents: `fons mcp`

`fons mcp` gives an agent five read-only tools (`list_sources`, `list_tables`, `describe`,
`peek`, `query`). Only a single SELECT runs, the database is locked against file and network
access beyond your sources, sensitive columns are masked and results are capped.

```bash
claude mcp add fons -- /absolute/path/to/fons mcp
```

Or install a Claude Code plugin. `fons-mcp` adds this server and a short skill on how to use
its tools. `fons` is a skill only: Claude runs the fons commands (`fons tables`, `fons sql`)
in the shell, with the same masking, policy and audit record.
Neither includes the fons binary, so install fons first and check that `fons version` runs:

```
/plugin marketplace add Meerkatia/skills
/plugin install fons@meerkatia
# or /plugin marketplace add Meerkatia/fons
# /plugin install fons-mcp@fons
```

Where data goes with the plugin: [plugins/fons](plugins/fons/README.md#where-data-goes).

Each release also ships `fons_<version>_<os>_<arch>.mcpb` bundles and a `server.json` for the
[MCP Registry](https://registry.modelcontextprotocol.io) (`io.github.Meerkatia/fons`; releases up to
0.6.0 are listed as `io.github.KooEric/fons`).

Setup for Claude Desktop, Cursor and others, and the full list of limits: [docs/mcp.md](docs/mcp.md).

**Remote, with sign-in.** `fons mcp --http 127.0.0.1:8765` serves the same tools over MCP's
Streamable HTTP transport. Put Cloudflare Tunnel and Access in front (or any OAuth provider),
and `server.yaml` gives each signed-in person only the sources they may use; every call is
recorded with their name. Guide: [docs/remote-mcp.md](docs/remote-mcp.md).

### Token use

An agent answers data questions with fewer tokens and fewer turns through fons than by
reading the database itself. We gave Claude Code (Sonnet) 10 analytics questions, 3 runs
each, with either only a shell or only fons ([bench/tokens](bench/tokens)):

| | correct | median input tokens | median turns | cost of 30 runs |
|---|---|---|---|---|
| Redshift (Postgres stand-in), `psql` | 29/30 | 14,954 | 5 | $0.338 |
| Redshift (Postgres stand-in), fons | 30/30 | 11,798 | 4 | $0.337 |
| local SQLite file, `sqlite3` | 30/30 | 8,950 | 3 | $0.255 |
| local SQLite file, fons | 30/30 | 6,396 | 2 | $0.278 |

For a local source, fons puts the tables and columns into its instructions when the session
starts, so the agent usually answers with one query: 29% fewer input tokens than with
`sqlite3`. On the warehouse, `psql` first looked for the tables in the wrong schema, while
fons's `list_tables columns=true` shows every table and its columns in one call: 21% fewer
input tokens. Cost per question is the same on the warehouse and about 9% higher on the
local file, because the schema in fons's instructions is written to the prompt cache at the
start of each session (a cache write costs more than the cache reads it saves in a
two-turn session). The agent also gets fons's read-only lock, masking, source policy and
audit record.

**With arche, on questions that need the company's definitions** ("net revenue", "active
customers", "revenue" meaning delivered orders only), fons alone is not enough: nothing tells
the agent the definitions, so it guesses. [arche](https://github.com/Meerkatia/arche) reads
them from the SQL code (`arche run REPO --fons` writes `fons-context.json`) and
`fons mcp --context` hands them to the agent. The shell agent got the code to read instead.
Six questions, 3 runs each, re-measured 2026-12-16 with Claude Code 2.1.348, Sonnet 5.5,
arche 1.10.1 ([bench/tokens](bench/tokens)):

| | made-up shop, 4 SQL models | TPC-H SF 0.1, 200 SQL models |
|---|---|---|
| Bash + `sqlite3` + the code | 18/18, 12,543 input, 4 turns, $0.238 | 18/18, 22,328 input, 5 turns, $0.305 |
| fons without context | 0/18, 8,868 input, 4 turns, $0.274 | 3/18, 5,056 input, 2 turns, $0.139 |
| fons + arche context | 18/18, 6,366 input, 2 turns, $0.174 | 18/18, 8,510 input, 3 turns, $0.152 |

Input tokens are the median per question; cost is for the 18 runs. Asked "How many active
customers do we have?", fons alone answered 581, 2,592 and 4,260; with arche's context it
answered 1,834 each time, the number the code's `active_customers` model returns. With the
context the agent needed about half the input tokens of the shell agent on the small
repository and 62% fewer with 200 models, where it also cost half as much. In a repository
that large the context names the tables only, and the agent fetches the definitions it needs
with the `definitions` tool. Both repositories are small and clean and every definition is in
SQL; a definition kept only in a dashboard tool is not found. Demo and recording:
[arche docs/examples/with-fons](https://github.com/Meerkatia/arche/tree/main/docs/examples/with-fons).
(First measured on the shop 2026-12-09, Claude Code 2.1.340: 0/18, 18/18 at 6,822 input, 18/18 at 14,704.)

**With Libra, checking a change before it is merged.** [Libra](https://github.com/Meerkatia/de-arsenal/tree/main/packages/libra)
(de-arsenal) runs the old and new version of a SQL model inside a fons source and returns
only counts and totals; with arche runs of both commits it names the line that likely
caused each difference, such as a filter whose condition changed. Each run got a repository
whose last commit changes one model and was asked what the change does to the result
(5 changes, one a refactor that changes nothing, 3 runs each):

| | correct | median input tokens | median turns | cost of 15 runs |
|---|---|---|---|---|
| Bash + `sqlite3` + `git` | 15/15 | 12,714 | 4 | $0.179 |
| `libra diff` on a fons source + arche | 15/15 | 9,006 | 3 | $0.122 |

Both got every answer right. The shell agent read the diff and wrote its own before and
after queries; the Libra agent made one `libra diff` call, using 29% fewer input tokens and
costing 32% less, and its shell could run only `libra`, `git` and `cat`, so it never touched
the database directly. The changes were small and the data local; larger models and remote
warehouses were not measured.

### Policy and audit record

Give a source a `policy` in `sources.yaml` and fons enforces it for the CLI and for agents:

```yaml
  wh:
    kind: redshift
    url: redshift://me:${RS_PASSWORD}@cluster.abc.ap-northeast-2.redshift.amazonaws.com:5439/dev
    policy:
      allow: [sales.*]
      deny: [sales.salaries]
      mask: [customer_name]
      max_rows: 500
      max_scan_rows: 100000000   # Redshift, Trino, Presto: refuse when EXPLAIN estimates more
```

What fons cannot check is refused. Every access is appended to
`~/.local/state/fons/audit.jsonl` on your machine; `fons log` reads it. Tools that only read
`sources.yaml` and connect themselves, such as Libra on a Postgres or Redshift source, are not
in that record. Details:
[docs/sources-yaml.md#policy](docs/sources-yaml.md#policy).

Planned next: Flight SQL (ADBC Go drivers), BigQuery and Google Sheets.

## Part of a family

fons is the "connect" step of a small family built around one idea: check what AI changed
in your code and data before you trust it.

| Tool | Job |
|---|---|
| **fons** | Reach any source and look at it, read-only |
| [de-arsenal](https://github.com/Meerkatia/de-arsenal) | Collect, transform and publish on a schedule; resume without duplicates; `libra` diffs what a SQL change does to the data |
| [arche](https://github.com/Meerkatia/arche) | Map where a code change reaches, down to columns. [Try it in the browser](https://meerkatia.github.io/arche/web/) |
| [guardmeerkat](https://github.com/Meerkatia/guardmeerkat) | Check an AI-built app, and the skills you give your agent, before launch |

## License

Apache-2.0
