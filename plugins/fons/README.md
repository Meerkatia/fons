# fons plugin for Claude Code

**Query anything. One binary.**

This plugin lets Claude look at and query the data sources you registered with fons:
CSV and Parquet files, Postgres, MySQL, SQLite, DuckDB, Redshift, Trino (and Hive through
it), Presto, Snowflake, Spark, Iceberg catalogs, and the state of Kafka or Redpanda topics.
Claude can read and cannot change anything.

The plugin is one skill. It tells Claude which fons commands to use to list sources, list
tables, look at a few rows and run a query, how to keep the number of commands low, and how
to follow your source policies. Claude runs them in the shell, so the plugin needs Claude
Code with shell access.

## Before you use it

fons is a separate program and this plugin does not include it. It must already be on your
computer, with at least one source registered. The fons project's own documentation
explains how to get fons and how to register a source.

Then ask in your own words:

> sales 파일에서 지난달 지역별 매출 합계 보여 줘.
> How many orders in shop were refunded this week, by payment method?
> shop의 customers 테이블에 어떤 컬럼이 있어?
> Is the orders stream falling behind, and when did its last message arrive?

## Where data goes

fons runs on your machine and connects only to the sources you registered, and only to the
ones a query names. Rows travel from your source to fons, and from fons into the
conversation with Claude, where your Claude account's data settings apply.

- Columns whose names look personal or secret (email, phone, password, address, and
  similar) come back masked. A policy you write for a source can mask more columns, allow
  only some tables and cap rows or scanned rows.
- Results stop at 1,000 rows per query by default.
- fons never sends passwords or connection strings to Claude. A source refers to an
  environment variable for its password, and fons reads it itself.
- fons records each query (the SQL, row count, time and outcome) in a file on your machine,
  and its log command shows that record. Nothing leaves your machine from it.
- From a Kafka or Redpanda source fons reads topic names, offsets and consumer lag. It never
  reads out a message.
- The first Postgres, MySQL, SQLite or Iceberg query fetches a DuckDB extension from DuckDB's
  extension server. After that, fons makes no network calls of its own.

The plugin itself is a manifest and one Markdown skill. It stores nothing and runs nothing
on its own.
