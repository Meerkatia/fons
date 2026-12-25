// Command fons adds data sources once and queries them with SQL, from one binary.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/Meerkatia/fons/internal/audit"
	"github.com/Meerkatia/fons/internal/auth"
	"github.com/Meerkatia/fons/internal/config"
	"github.com/Meerkatia/fons/internal/engine"
	"github.com/Meerkatia/fons/internal/guard"
	"github.com/Meerkatia/fons/internal/mcp"
	"github.com/Meerkatia/fons/internal/output"
)

// Exit codes match de-arsenal: 0 ok, 1 a check found a problem, 2 could not run.
const (
	exitOK      = 0
	exitProblem = 1
	exitError   = 2
)

var version = "dev"

const usage = `fons — query anything, from one binary

Usage:
  fons add <name> <location> [--kind K] [--project]   register a source
  fons ls [--json]                                    list sources
  fons rm <name> [--project]                          remove a source
  fons test <name>                                    connect and check it answers
  fons tables <name>[.<schema>]                       list its tables (or a file source's columns)
  fons peek <name>[.<schema>.<table>] [-n 5]          show a few rows, sensitive columns masked
  fons sql "<query>" [--format table|csv|json] [--max-rows 1000] [--no-mask]
  fons sql --on <name> "<query>"                      run inside a remote source (Redshift, Trino, ...)
  fons pull "<query>" -o <file.parquet|.csv|.json> [--on <name>]
                                                      save a full result to a file
  fons mcp [--memory 1GB] [--threads N] [--timeout 60s] [--max-rows 1000] [--no-mask]
                                                      serve read-only tools to an AI agent (MCP, stdio)
  fons mcp --http 127.0.0.1:8765 [--config server.yaml]
                                                      serve them remotely (MCP Streamable HTTP, sign-in per server.yaml)
  fons trust [--revoke]                               allow this project's .fons/sources.yaml to use ${VAR} secrets
  fons catalog [<name>...] [--schema S] [--json]       which tables each source holds (for arche and other tools)
  fons log [--source S] [--user U] [--since 24h] [-n 20] [--refused] [--surface mcp] [--json]
                                                      what was read, by whom, and what was refused
  fons version

Locations:
  ./data/*.csv  ./events/*.parquet  ./book.xlsx  s3://bucket/events/
  postgres://app:${PG_PASSWORD}@host:5432/shop
  mysql://app:${MYSQL_PASSWORD}@host:3306/shop
  ./app.sqlite  ./local.duckdb
  iceberg://catalog.cloudflarestorage.com/<account>/<bucket>?warehouse=<account>_<bucket>&token=${R2_CATALOG_TOKEN}&data=s3://<bucket>/
                                                      (Iceberg REST catalog; answers name the snapshot they read)
  kafka://me:${KAFKA_PASSWORD}@broker.example.com:9092?sasl=scram-sha-256
                                                      (Kafka or Redpanda: topics, offsets and consumer lag, never messages;
                                                      kafka+plaintext:// without TLS)
  redshift://me:${RS_PASSWORD}@cluster.xxxx.region.redshift.amazonaws.com:5439/dev
  trino://me:${TRINO_PASSWORD}@trino.example.com/hive/default    (Hive, Iceberg and more via catalogs)
  presto://me:${PRESTO_PASSWORD}@presto.example.com/hive/default (trino+http:// or presto+http:// without TLS)
  snowflake://me:${SNOWFLAKE_PASSWORD}@xy12345.ap-northeast-2/analytics/public?warehouse=WH&role=READER
  spark://spark-connect.example.com:15002/sales?token=${SPARK_TOKEN}  (Spark Connect)

Secrets are never stored: write them as ${VAR} and they are read from the environment.
Databases are attached read-only. Every query runs with a memory limit (--memory, default 1GB; FONS_MEMORY) and
--threads N (default all cores; FONS_THREADS). Past the limit DuckDB spills to disk.
Redshift, Trino, Presto, Snowflake and Spark run the query themselves, in their own SQL: one read-only
statement, inside a READ ONLY transaction where the engine has one. Results stream back and stop at --max-rows.
Sources live in ~/.config/fons/sources.yaml, and .fons/sources.yaml in a project wins over it. A project
file may use ${VAR} only after you read it and run fons trust (again after any change), so a repository
cannot send your secrets to a host of its choosing. sql and pull run a single SELECT only.

A source may carry a policy (sources.yaml, by hand): allow / deny tables, mask columns, max_rows, and
max_scan_rows (Redshift, Trino, Presto: refuse when EXPLAIN estimates more rows read). It applies to sql,
peek, pull and every MCP tool; what fons cannot check is refused.
Every sql, peek, pull, tables and MCP call is recorded in ~/.local/state/fons/audit.jsonl (FONS_AUDIT=off
or a path; FONS_AUDIT_SQL=hash keeps a hash instead of the SQL). Nothing leaves the machine.
`

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

type cliError struct {
	code int
	err  error
}

func (e cliError) Error() string { return e.err.Error() }

func fail(code int, format string, a ...any) error {
	return cliError{code: code, err: fmt.Errorf(format, a...)}
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		fmt.Fprint(stdout, usage)
		return exitOK
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	cmd, rest := args[0], args[1:]
	trail = audit.Entry{Surface: "cli"}
	start := time.Now()
	var err error
	switch cmd {
	case "add":
		err = cmdAdd(rest, stdout)
	case "ls", "list":
		err = cmdLs(rest, stdout)
	case "rm", "remove":
		err = cmdRm(rest, stdout)
	case "test":
		err = cmdTest(ctx, rest, stdout)
	case "tables":
		err = cmdTables(ctx, rest, stdout)
	case "peek":
		err = cmdPeek(ctx, rest, stdout, stderr)
	case "sql", "query":
		err = cmdSQL(ctx, rest, stdout, stderr)
	case "pull":
		err = cmdPull(ctx, rest, stdout)
	case "mcp":
		err = cmdMCP(ctx, rest, os.Stdin, stdout, stderr)
	case "log":
		err = cmdLog(rest, stdout)
	case "catalog":
		err = cmdCatalog(ctx, rest, stdout)
	case "trust":
		err = cmdTrust(rest, stdout)
	case "version", "--version":
		fmt.Fprintln(stdout, "fons", version)
	default:
		err = fail(exitError, "unknown command %q (see `fons --help`)", cmd)
	}
	if trail.Command != "" {
		if aerr := audit.Finish(trail, start, err, allSecrets()); aerr != nil {
			fmt.Fprintln(stderr, "fons: warning:", aerr)
		}
	}
	if err == nil {
		return exitOK
	}
	fmt.Fprintln(stderr, "fons:", err)
	var ce cliError
	if errors.As(err, &ce) {
		return ce.code
	}
	return exitError
}

// parse lets flags come before or after positional arguments.
func parse(fs *flag.FlagSet, args []string) ([]string, error) {
	fs.SetOutput(io.Discard)
	var pos []string
	for {
		if err := fs.Parse(args); err != nil {
			return nil, fail(exitError, "%v", err)
		}
		args = fs.Args()
		if len(args) == 0 {
			return pos, nil
		}
		pos = append(pos, args[0])
		args = args[1:]
	}
}

func cmdAdd(args []string, w io.Writer) error {
	fs := flag.NewFlagSet("add", flag.ContinueOnError)
	kind := fs.String("kind", "", "source kind")
	project := fs.Bool("project", false, "save in .fons/sources.yaml")
	pos, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 2 {
		return fail(exitError, "usage: fons add <name> <location> [--kind K] [--project]")
	}
	name, loc := pos[0], pos[1]
	if err := config.ValidateName(name); err != nil {
		return fail(exitError, "%v", err)
	}
	if err := config.CheckNoInlineSecret(loc); err != nil {
		return fail(exitError, "%v", err)
	}
	k := *kind
	if k != "" && !config.KnownKind(k) {
		return fail(exitError, "unknown kind %q; use one of %s", k, strings.Join(config.Kinds, ", "))
	}
	if (k == "" || k == config.KindFiles) && !strings.HasSuffix(loc, "/") {
		if glob, ok := config.FolderGlob(loc); ok {
			fmt.Fprintf(w, "%s is a folder: reading %s\n", loc, glob)
			loc, k = glob, config.KindFiles
		}
	}
	if k == "" {
		r, err := config.Recognize(loc)
		if err != nil {
			return fail(exitError, "%v", err)
		}
		k, loc = r.Kind, r.URL
		if r.Note != "" {
			fmt.Fprintln(w, r.Note)
		}
		if err := config.CheckNoInlineSecret(loc); err != nil {
			return fail(exitError, "%v", err)
		}
	}
	if k == config.KindFiles {
		if _, err := config.FileReader(loc); err != nil {
			return fail(exitError, "%v", err)
		}
		loc = absLocal(loc)
	}
	if k == config.KindSQLite || k == config.KindDuckDB {
		loc = absLocal(loc)
	}
	path, err := targetPath(*project)
	if err != nil {
		return err
	}
	f, err := config.Read(path)
	if err != nil {
		return fail(exitError, "%v", err)
	}
	_, existed := f.Sources[name]
	// The project file may be trusted as a whole after this write only if nothing else in
	// it needed trust that it does not already have.
	othersOK := !*project || config.IsTrusted(path)
	if !othersOK {
		othersOK = true
		for n, src := range f.Sources {
			if n != name && config.UsesEnv(src.URL) {
				othersOK = false
			}
		}
	}
	f.Sources[name] = config.Source{Kind: k, URL: loc}
	if err := config.Write(path, f); err != nil {
		return fail(exitError, "%v", err)
	}
	if *project && config.UsesEnv(loc) {
		// You wrote this entry yourself, so the file as it is now is yours to trust; if it
		// held entries you have not checked, trust it by hand after reading it.
		if othersOK {
			if err := config.Trust(path); err != nil {
				return fail(exitError, "%v", err)
			}
		} else {
			fmt.Fprintf(w, "%s uses ${VAR}: read %s, then run `fons trust` so fons expands it there\n", name, path)
		}
	}
	verb := "added"
	if existed {
		verb = "updated"
	}
	fmt.Fprintf(w, "%s %s (%s) in %s\n", verb, name, k, path)
	fmt.Fprintf(w, "next: fons test %s\n", name)
	return nil
}

// absLocal makes a relative file path absolute, so the source works from any directory.
func absLocal(loc string) string {
	if strings.Contains(loc, "://") || filepath.IsAbs(loc) || strings.HasPrefix(loc, "${") {
		return loc
	}
	prefix := ""
	if strings.HasPrefix(loc, "sqlite:") {
		prefix, loc = "sqlite:", strings.TrimPrefix(loc, "sqlite:")
	}
	if a, err := filepath.Abs(loc); err == nil {
		if strings.HasSuffix(loc, "/") {
			a += "/"
		}
		return prefix + a
	}
	return prefix + loc
}

func targetPath(project bool) (string, error) {
	if project {
		return config.ProjectPath(), nil
	}
	p, err := config.GlobalPath()
	if err != nil {
		return "", fail(exitError, "%v", err)
	}
	return p, nil
}

func cmdLs(args []string, w io.Writer) error {
	fs := flag.NewFlagSet("ls", flag.ContinueOnError)
	asJSON := fs.Bool("json", false, "print JSON lines")
	if _, err := parse(fs, args); err != nil {
		return err
	}
	all, err := config.LoadAll()
	if err != nil {
		return fail(exitError, "%v", err)
	}
	if len(all) == 0 && !*asJSON {
		fmt.Fprintln(w, "no sources yet: fons add <name> <location>")
		return nil
	}
	if *asJSON {
		for _, e := range all {
			fmt.Fprintf(w, "{\"name\":%q,\"kind\":%q,\"scope\":%q,\"url\":%q}\n", e.Name, e.Kind, e.Scope, e.URL)
		}
		return nil
	}
	nw, kw := len("NAME"), len("KIND")
	for _, e := range all {
		nw = max(nw, len(e.Name))
		kw = max(kw, len(e.Kind))
	}
	fmt.Fprintf(w, "%-*s  %-*s  %-7s  %s\n", nw, "NAME", kw, "KIND", "SCOPE", "LOCATION")
	for _, e := range all {
		fmt.Fprintf(w, "%-*s  %-*s  %-7s  %s\n", nw, e.Name, kw, e.Kind, e.Scope, e.URL)
	}
	return nil
}

func cmdRm(args []string, w io.Writer) error {
	fs := flag.NewFlagSet("rm", flag.ContinueOnError)
	project := fs.Bool("project", false, "remove from .fons/sources.yaml")
	pos, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 {
		return fail(exitError, "usage: fons rm <name> [--project]")
	}
	path, err := targetPath(*project)
	if err != nil {
		return err
	}
	f, err := config.Read(path)
	if err != nil {
		return fail(exitError, "%v", err)
	}
	if _, ok := f.Sources[pos[0]]; !ok {
		return fail(exitError, "no source named %q in %s", pos[0], path)
	}
	delete(f.Sources, pos[0])
	if err := config.Write(path, f); err != nil {
		return fail(exitError, "%v", err)
	}
	fmt.Fprintf(w, "removed %s from %s\n", pos[0], path)
	return nil
}

type runFlags struct {
	memory  *string
	threads *int
}

func addRunFlags(fs *flag.FlagSet) runFlags {
	return runFlags{
		memory:  fs.String("memory", envOr("FONS_MEMORY", "1GB"), "DuckDB memory limit"),
		threads: fs.Int("threads", envInt("FONS_THREADS", 0), "DuckDB threads (0 = all cores)"),
	}
}

func envInt(k string, d int) int {
	if v, err := strconv.Atoi(os.Getenv(k)); err == nil && v >= 0 {
		return v
	}
	return d
}

func envOr(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func open(ctx context.Context, rf runFlags) (*engine.Engine, error) {
	e, err := engine.Open(ctx, engine.Options{MemoryLimit: *rf.memory, Threads: *rf.threads})
	if err != nil {
		return nil, fail(exitError, "%v", err)
	}
	return e, nil
}

// attachFor opens the engine and attaches only the sources the query names.
// It refuses a query the sources' policies do not allow, and returns the sources it attached.
func attachFor(ctx context.Context, rf runFlags, query string) (*engine.Engine, []config.Entry, error) {
	all, err := config.LoadAll()
	if err != nil {
		return nil, nil, fail(exitError, "%v", err)
	}
	e, err := open(ctx, rf)
	if err != nil {
		return nil, nil, err
	}
	srcs := engine.Referenced(query, all)
	for _, src := range srcs {
		if config.IsRemote(src.Kind) {
			e.Close()
			return nil, nil, fail(exitError, "%s is a %s source: queries run inside it, in its own SQL. Use --on %s and name its tables without the %s. prefix", src.Name, src.Kind, src.Name, src.Name)
		}
		if err := e.Attach(ctx, src); err != nil {
			e.Close()
			return nil, nil, fail(exitError, "%v", err)
		}
	}
	parse := e.TablesIn
	if len(srcs) == 1 && srcs[0].Kind == config.KindSQLite {
		parse = e.TablesInSQLite
	}
	if err := guard.Local(ctx, parse, query, srcs); err != nil {
		e.Close()
		return nil, nil, fail(exitError, "%v", err)
	}
	return e, srcs, nil
}

func cmdTest(ctx context.Context, args []string, w io.Writer) error {
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	rf := addRunFlags(fs)
	pos, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 {
		return fail(exitError, "usage: fons test <name>")
	}
	src, err := config.Find(pos[0])
	if err != nil {
		return fail(exitError, "%v", err)
	}
	if config.IsRemote(src.Kind) {
		return testRemote(ctx, src, w)
	}
	e, err := open(ctx, rf)
	if err != nil {
		return err
	}
	defer e.Close()
	start := time.Now()
	if err := e.Attach(ctx, src); err != nil {
		return fail(exitProblem, "%s: cannot connect: %v", src.Name, err)
	}
	probe := fmt.Sprintf("SELECT count(*) FROM duckdb_tables() WHERE database_name = %s", engine.Quote(src.Name))
	what := "tables"
	if src.Kind == config.KindFiles {
		probe = fmt.Sprintf("SELECT count(*) FROM (SELECT * FROM %s LIMIT 1000)", engine.Ident(src.Name))
		what = "rows read (first 1,000 at most)"
	}
	var n int64
	if err := e.DB().QueryRowContext(ctx, probe).Scan(&n); err != nil {
		return fail(exitProblem, "%s: connected but could not read: %v", src.Name, err)
	}
	fmt.Fprintf(w, "ok  %s (%s): %d %s, %d ms\n", src.Name, src.Kind, n, what, time.Since(start).Milliseconds())
	if src.Kind == config.KindPostgres && config.LooksLikeRedshift(src.URL) {
		fmt.Fprintf(w, "hint: this looks like Redshift. Saved as redshift, queries run inside Redshift in a READ ONLY transaction:\n  fons add %s '%s'\n", src.Name, config.AsRedshiftURL(src.URL))
	}
	return nil
}

func cmdTables(ctx context.Context, args []string, w io.Writer) error {
	fs := flag.NewFlagSet("tables", flag.ContinueOnError)
	rf := addRunFlags(fs)
	pos, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 {
		return fail(exitError, "usage: fons tables <name>[.<schema>]")
	}
	parts := strings.Split(pos[0], ".")
	src, err := config.Find(parts[0])
	if err != nil {
		return fail(exitError, "%v", err)
	}
	trail.Command, trail.Sources, trail.Target = "tables", []string{src.Name}, pos[0]
	if config.IsRemote(src.Kind) {
		return tablesRemote(ctx, src, parts[1:], w)
	}
	if len(parts) > 1 {
		return fail(exitError, "usage: fons tables %s (a schema can be named only for redshift, trino and presto)", src.Name)
	}
	e, err := open(ctx, rf)
	if err != nil {
		return err
	}
	defer e.Close()
	if err := e.Attach(ctx, src); err != nil {
		return fail(exitProblem, "%s: cannot connect: %v", src.Name, err)
	}
	var q string
	if src.Kind == config.KindFiles {
		q = fmt.Sprintf("SELECT column_name, column_type FROM (DESCRIBE %s)", engine.Ident(src.Name))
	} else {
		cols := "column_count"
		if src.Kind == config.KindIceberg {
			// An Iceberg catalog knows a table's columns only once the table is read, so
			// listing would say 1; fons peek on the table shows them.
			cols = "NULL::BIGINT"
		}
		q = fmt.Sprintf(`SELECT schema_name || '.' || table_name AS "table", estimated_size AS rows_estimate, %s AS columns
FROM duckdb_tables() WHERE database_name = %s ORDER BY 1`, cols, engine.Quote(src.Name))
	}
	rows, err := e.DB().QueryContext(ctx, q)
	if err != nil {
		return fail(exitProblem, "%v", err)
	}
	defer rows.Close()
	listed, err := hideDeniedRows(rows, src, "", "")
	if err != nil {
		return fail(exitProblem, "%v", err)
	}
	_, err = output.Print(w, listed, output.Options{Format: "table", NoMask: true})
	return err
}

func cmdPeek(ctx context.Context, args []string, w, stderr io.Writer) error {
	fs := flag.NewFlagSet("peek", flag.ContinueOnError)
	rf := addRunFlags(fs)
	n := fs.Int("n", 5, "rows")
	noMask := fs.Bool("no-mask", false, "show sensitive columns")
	pos, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 {
		return fail(exitError, "usage: fons peek <name>[.<schema>.<table>]")
	}
	target := pos[0]
	name := strings.SplitN(target, ".", 2)[0]
	src, err := config.Find(name)
	if err != nil {
		return fail(exitError, "%v", err)
	}
	trail.Command, trail.Sources, trail.Target = "peek", []string{src.Name}, target
	if src.Kind != config.KindFiles && !strings.Contains(target, ".") {
		return fail(exitError, "%s is a database: name a table, for example fons peek %s.public.users (see fons tables %s)", name, name, name)
	}
	if config.IsRemote(src.Kind) {
		return peekRemote(ctx, src, strings.Split(target, ".")[1:], *n, *noMask, w, stderr)
	}
	e, err := open(ctx, rf)
	if err != nil {
		return err
	}
	defer e.Close()
	if err := e.Attach(ctx, src); err != nil {
		return fail(exitProblem, "%s: cannot connect: %v", src.Name, err)
	}
	parts := strings.Split(target, ".")
	if len(parts) > 1 {
		if err := guard.Table(src, strings.Join(parts[1:], ".")); err != nil {
			return fail(exitError, "%v", err)
		}
	}
	for i := range parts {
		parts[i] = engine.Ident(parts[i])
	}
	query := fmt.Sprintf("SELECT * FROM %s LIMIT %d", strings.Join(parts, "."), *n)
	r, err := e.Reading(ctx, query, []config.Entry{src})
	if err != nil {
		return fail(exitError, "%v", err)
	}
	defer r.Close()
	rows, err := r.QueryContext(ctx, query)
	if err != nil {
		return fail(exitError, "%v", err)
	}
	defer rows.Close()
	res, err := output.Print(w, rows, policyOptions(output.Options{Format: "table", MaxRows: *n, NoMask: *noMask}, src))
	if err != nil {
		return fail(exitError, "%v", err)
	}
	trailRows(res.Rows)
	noteMasked(stderr, res)
	rows.Close()
	noteSnapshots(stderr, r.Snapshots(ctx))
	return nil
}

// noteSnapshots records which Iceberg snapshots an answer was read from, and says so.
func noteSnapshots(stderr io.Writer, snaps []engine.Snapshot) {
	trail.Snapshots = snaps
	for _, s := range snaps {
		fmt.Fprintln(stderr, s)
	}
}

// policyOptions lowers the row limit to the sources' max_rows and adds their masked columns.
func policyOptions(o output.Options, srcs ...config.Entry) output.Options {
	o.MaxRows = config.RowCap(o.MaxRows, srcs...)
	o.Mask = append(o.Mask, config.MaskColumns(srcs...)...)
	return o
}

func noteMasked(stderr io.Writer, res output.Result) {
	var byName []string
	for _, c := range res.Masked {
		if !slices.Contains(res.ByPolicy, c) {
			byName = append(byName, c)
		}
	}
	if len(byName) > 0 {
		fmt.Fprintf(stderr, "masked: %s (use --no-mask to show)\n", strings.Join(byName, ", "))
	}
	if len(res.ByPolicy) > 0 {
		fmt.Fprintf(stderr, "masked by the source's policy: %s\n", strings.Join(res.ByPolicy, ", "))
	}
}

func cmdSQL(ctx context.Context, args []string, w, stderr io.Writer) error {
	fs := flag.NewFlagSet("sql", flag.ContinueOnError)
	rf := addRunFlags(fs)
	format := fs.String("format", "table", "table, csv or json")
	maxRows := fs.Int("max-rows", 1000, "stop printing after this many rows (0 = no limit)")
	noMask := fs.Bool("no-mask", false, "show sensitive columns")
	on := fs.String("on", "", "run the query inside this Redshift, Trino or Presto source")
	pos, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 {
		return fail(exitError, "usage: fons sql [--on <source>] \"<query>\" (use - to read the query from stdin)")
	}
	query := pos[0]
	if query == "-" {
		b, err := io.ReadAll(os.Stdin)
		if err != nil {
			return fail(exitError, "%v", err)
		}
		query = string(b)
	}
	opts := output.Options{Format: *format, MaxRows: *maxRows, NoMask: *noMask}
	trail.Command, trail.SQL = "sql", query
	if *on != "" {
		src, err := remoteSource(*on)
		if err != nil {
			return err
		}
		if src.Kind != "" {
			trail.Sources = []string{src.Name}
			return sqlRemote(ctx, src, query, opts, w, stderr)
		}
	}
	trail.Sources = referencedNames(query)
	lite, done, ran, liteErr := sqliteFirst(ctx, rf, query)
	if !ran && liteErr != nil {
		return fail(exitError, "%v", liteErr)
	}
	var rows output.Rows
	var srcs []config.Entry
	snapshots := func() []engine.Snapshot { return nil }
	if ran && liteErr == nil {
		defer done()
		rows = lite
		all, _ := config.LoadAll()
		if srcs = engine.Referenced(query, all); len(srcs) == 0 {
			srcs = engine.SoleSQLite(all)
			trail.Sources = []string{srcs[0].Name}
		}
	} else {
		e, s, err := attachFor(ctx, rf, query)
		if err != nil {
			return err
		}
		defer e.Close()
		srcs = s
		also := ""
		if ran {
			also = fmt.Sprintf("as SQLite SQL: %v\nas DuckDB SQL: ", liteErr)
		}
		if err := e.CheckSelect(ctx, query); err != nil {
			return fail(exitError, "%s%v", also, err)
		}
		read, err := e.Reading(ctx, query, srcs)
		if err != nil {
			return fail(exitError, "%v", err)
		}
		defer read.Close()
		r, err := read.QueryContext(ctx, query)
		if err != nil {
			return fail(exitError, "%s%v", also, err)
		}
		defer r.Close()
		rows = r
		snapshots = func() []engine.Snapshot {
			r.Close()
			return read.Snapshots(ctx)
		}
	}
	opts = policyOptions(opts, srcs...)
	res, err := output.Print(w, rows, opts)
	if err != nil {
		return fail(exitError, "%v", err)
	}
	trailRows(res.Rows)
	noteMasked(stderr, res)
	if res.Truncated {
		fmt.Fprintf(stderr, "stopped at %d rows (--max-rows); use fons pull to save everything\n", res.Rows)
	}
	noteSnapshots(stderr, snapshots())
	return nil
}

// sqliteFirst runs a query that reads one SQLite source in SQLite itself (engine.SQLite).
// ran false with no error: the query does not qualify, use DuckDB.
func sqliteFirst(ctx context.Context, rf runFlags, query string) (*sql.Rows, func(), bool, error) {
	all, err := config.LoadAll()
	if err != nil {
		return nil, nil, false, err
	}
	srcs := engine.Referenced(query, all)
	if len(srcs) == 0 {
		srcs = engine.SoleSQLite(all) // SQL pasted from the app's code names its tables bare
	}
	if len(srcs) != 1 || srcs[0].Kind != config.KindSQLite {
		return nil, nil, false, nil
	}
	e, err := open(ctx, rf)
	if err != nil {
		return nil, nil, false, err
	}
	defer e.Close()
	parsed := true
	if err := guard.LocalMask(ctx, e.TablesInSQLite, query, srcs); err != nil {
		if !errors.Is(err, guard.ErrUnreadable) {
			return nil, nil, false, err
		}
		parsed = false
	}
	return e.SQLite(ctx, srcs, query, guard.SQLitePolicy(srcs[0], parsed))
}

func cmdPull(ctx context.Context, args []string, w io.Writer) error {
	fs := flag.NewFlagSet("pull", flag.ContinueOnError)
	rf := addRunFlags(fs)
	out := fs.String("o", "", "output file (.parquet, .csv or .json)")
	on := fs.String("on", "", "run the query inside this Redshift, Trino or Presto source")
	pos, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 || *out == "" {
		return fail(exitError, "usage: fons pull \"<query or source.table>\" -o out.parquet")
	}
	query := pos[0]
	if !strings.Contains(strings.ToLower(query), "select") && !strings.ContainsAny(query, " \n") {
		query = "SELECT * FROM " + query
	}
	format := ""
	switch strings.ToLower(filepath.Ext(*out)) {
	case ".parquet":
		format = "parquet"
	case ".csv":
		format = "csv"
	case ".json", ".jsonl", ".ndjson":
		format = "json"
	default:
		return fail(exitError, "output must end in .parquet, .csv or .json")
	}
	trail.Command, trail.SQL, trail.Target = "pull", query, *out
	if *on != "" {
		src, err := remoteSource(*on)
		if err != nil {
			return err
		}
		if src.Kind != "" {
			trail.Sources = []string{src.Name}
			return pullRemote(ctx, rf, src, query, *out, format, w)
		}
	}
	trail.Sources = referencedNames(query)
	e, srcs, err := attachFor(ctx, rf, query)
	if err != nil {
		return err
	}
	defer e.Close()
	// The query is wrapped in COPY (...) TO, so check it on its own first: anything but
	// one SELECT could close the parenthesis and write elsewhere.
	if err := e.CheckSelect(ctx, query); err != nil {
		return fail(exitError, "%v", err)
	}
	if len(config.MaskColumns(srcs...)) > 0 {
		cols, err := queryColumns(ctx, e, query)
		if err != nil {
			return fail(exitError, "%v", err)
		}
		if err := pullMasked(cols, srcs...); err != nil {
			return err
		}
	}
	tmp := *out + ".fons-tmp"
	start := time.Now()
	read, err := e.Reading(ctx, query, srcs)
	if err != nil {
		return fail(exitError, "%v", err)
	}
	defer read.Close()
	res, err := read.ExecContext(ctx, fmt.Sprintf("COPY (%s) TO %s (FORMAT %s)", query, engine.Quote(tmp), format))
	if err != nil {
		os.Remove(tmp)
		return fail(exitError, "%v", err)
	}
	if err := os.Rename(tmp, *out); err != nil {
		return fail(exitError, "%v", err)
	}
	n, _ := res.RowsAffected()
	trailRows(int(n))
	fmt.Fprintf(w, "wrote %d rows to %s in %.1fs\n", n, *out, time.Since(start).Seconds())
	noteSnapshots(w, read.Snapshots(ctx))
	return nil
}

func cmdMCP(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("mcp", flag.ContinueOnError)
	memory := fs.String("memory", envOr("FONS_MEMORY", "1GB"), "DuckDB memory limit per call")
	threads := fs.Int("threads", envInt("FONS_THREADS", 0), "DuckDB threads per call (0 = all cores)")
	timeout := fs.Duration("timeout", 60*time.Second, "longest a call may run")
	maxRows := fs.Int("max-rows", 1000, "most rows one call may return")
	noMask := fs.Bool("no-mask", false, "show sensitive columns to the agent")
	format := fs.String("format", envOr("FONS_MCP_FORMAT", "compact"), "how results reach the agent: compact (tab-separated, fewer tokens) or json")
	schemaHint := fs.Bool("schema-hint", envOr("FONS_MCP_SCHEMA_HINT", "1") != "0", "tell the agent local sources' tables and columns at startup (compact format)")
	contextPath := fs.String("context", os.Getenv("FONS_MCP_CONTEXT"), "arche's fons-context.json: the repository's definitions, given to the agent at startup")
	httpAddr := fs.String("http", "", "serve over HTTP at this address (host:port) instead of stdio")
	cfgPath := fs.String("config", "", "server.yaml for --http (default next to the global sources.yaml)")
	pos, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 0 {
		return fail(exitError, "usage: fons mcp [--http host:port [--config server.yaml]] [--memory 1GB] [--threads N] [--timeout 60s] [--max-rows 1000] [--no-mask] [--format compact|json]")
	}
	if *format != "compact" && *format != "json" {
		return fail(exitError, "--format is compact or json, not %q", *format)
	}
	var ctxDoc *mcp.Context
	if *contextPath != "" {
		if ctxDoc, err = mcp.ReadContext(*contextPath); err != nil {
			return fail(exitError, "--context: %v", err)
		}
	}
	opts := mcp.Options{Version: version, MemoryLimit: *memory, Threads: *threads, Timeout: *timeout, MaxRows: *maxRows, NoMask: *noMask, Format: *format, SchemaHint: *schemaHint, Context: ctxDoc}
	if *httpAddr == "" {
		if _, err := config.LoadAll(); err != nil { // refuse to start on a broken sources.yaml
			return fail(exitError, "%v", err)
		}
		fmt.Fprintln(stderr, "fons mcp: serving read-only tools on stdio")
		srv := mcp.New(opts)
		srv.Warn = stderr
		if err := srv.Serve(ctx, stdin, stdout); err != nil {
			return fail(exitError, "%v", err)
		}
		return nil
	}
	return serveHTTP(ctx, opts, *httpAddr, *cfgPath, stderr)
}

// serveHTTP runs the remote MCP server. It serves only the global sources.yaml, and
// refuses to listen beyond this machine without sign-in.
func serveHTTP(ctx context.Context, opts mcp.Options, addr, cfgPath string, stderr io.Writer) error {
	if cfgPath == "" {
		p, err := auth.Path()
		if err != nil {
			return fail(exitError, "%v", err)
		}
		cfgPath = p
	}
	cfg, err := auth.Load(cfgPath)
	if err != nil {
		return fail(exitError, "%v", err)
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fail(exitError, "--http %q: give host:port, such as 127.0.0.1:8765", addr)
	}
	loopback := host == "localhost"
	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
		loopback = true
	}
	if cfg.Auth.Mode == auth.ModeNone && !loopback {
		return fail(exitError, "--http %s would let anyone on the network read your sources: set auth in %s, or listen on 127.0.0.1", addr, cfgPath)
	}
	if _, err := config.LoadGlobal(); err != nil {
		return fail(exitError, "%v", err)
	}
	opts.GlobalOnly = true
	srv := mcp.New(opts)
	srv.Warn = stderr
	a := auth.New(cfg)
	h := mcp.NewHTTP(srv, a)
	h.Log = stderr
	switch cfg.Auth.Mode {
	case auth.ModeNone:
		fmt.Fprintf(stderr, "fons mcp: no sign-in (%s has no auth): only this machine can connect, and it sees every source\n", cfgPath)
	case auth.ModeCloudflareAccess:
		fmt.Fprintf(stderr, "fons mcp: trusting Cloudflare Access %s (aud %s)\n", cfg.Auth.TeamDomain, cfg.Auth.Audience)
	case auth.ModeOAuth:
		fmt.Fprintf(stderr, "fons mcp: accepting tokens from %s for %s\n", cfg.Auth.Issuer, cfg.Auth.Audience)
	}
	if cfg.Auth.Mode != auth.ModeNone && len(cfg.Users) == 0 {
		fmt.Fprintf(stderr, "fons mcp: warning: %s lists no users, so everyone who signs in is refused\n", cfgPath)
	}
	fmt.Fprintf(stderr, "fons mcp: serving read-only tools at http://%s/mcp (global sources only)\n", addr)
	if err := h.ListenAndServe(ctx, addr); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fail(exitError, "%v", err)
	}
	return nil
}

// queryColumns names a query's result columns without running it.
func queryColumns(ctx context.Context, e *engine.Engine, query string) ([]string, error) {
	rows, err := e.DB().QueryContext(ctx, "SELECT column_name FROM (DESCRIBE "+query+")")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var cols []string
	for rows.Next() {
		var c string
		if err := rows.Scan(&c); err != nil {
			return nil, err
		}
		cols = append(cols, c)
	}
	return cols, rows.Err()
}

// pullMasked refuses to write a column a policy masks: pull writes data as it is.
func pullMasked(cols []string, srcs ...config.Entry) error {
	for _, c := range cols {
		for _, s := range srcs {
			if s.Policy.MaskColumn(c) {
				return fail(exitError, "policy of source %s: column %s is masked, and fons pull writes data as it is; leave it out (SELECT * EXCLUDE (%s) ...)", s.Name, c, c)
			}
		}
	}
	return nil
}

// trail is what this run records in the audit log; a command that reads data fills it.
var trail audit.Entry

func trailRows(n int) {
	v := int64(n)
	trail.Rows = &v
}

// referencedNames are the local sources a query names, for the record.
func referencedNames(query string) []string {
	all, err := config.LoadAll()
	if err != nil {
		return nil
	}
	var out []string
	for _, e := range engine.Referenced(query, all) {
		out = append(out, e.Name)
	}
	return out
}

// allSecrets are the values of every environment variable the sources refer to.
func allSecrets() []string {
	all, err := config.LoadAll()
	if err != nil {
		return nil
	}
	var out []string
	for _, e := range all {
		out = append(out, config.SecretValues(e.URL)...)
	}
	return out
}

func cmdLog(args []string, w io.Writer) error {
	fs := flag.NewFlagSet("log", flag.ContinueOnError)
	source := fs.String("source", "", "only entries that read this source")
	since := fs.String("since", "", "only entries newer than this: a duration (24h, 7d) or a date (2026-12-01)")
	n := fs.Int("n", 20, "show the last n entries (0 = all)")
	asJSON := fs.Bool("json", false, "print the entries as JSON lines")
	refused := fs.Bool("refused", false, "only queries a policy or the read-only rule refused")
	surface := fs.String("surface", "", "only cli, mcp (stdio) or mcp-http")
	user := fs.String("user", "", "only calls by this signed-in person (remote server)")
	pos, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 0 {
		return fail(exitError, "usage: fons log [--source <name>] [--since 24h] [-n 20] [--refused] [--surface mcp] [--json]")
	}
	f := audit.Filter{Source: *source, Surface: *surface, User: *user}
	if *refused {
		f.Outcome = audit.Refused
	}
	if *since != "" {
		t, err := parseSince(*since, time.Now())
		if err != nil {
			return fail(exitError, "--since: %v", err)
		}
		f.Since = t
	}
	file, path, err := audit.Open()
	if errors.Is(err, audit.ErrNoRecord) {
		fmt.Fprintf(w, "nothing recorded yet (%s)\n", path)
		return nil
	}
	if err != nil {
		return fail(exitError, "%v", err)
	}
	defer file.Close()
	entries, err := audit.Read(file, f, *n)
	if err != nil {
		return fail(exitError, "%s: %v", path, err)
	}
	if *asJSON {
		enc := json.NewEncoder(w)
		for _, e := range entries {
			if err := enc.Encode(e); err != nil {
				return err
			}
		}
		return nil
	}
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "TIME\tBY\tCOMMAND\tSOURCES\tROWS\tMS\tOUTCOME\tWHAT")
	for _, e := range entries {
		by := e.Surface
		if e.User != "" {
			by += " " + e.User
		}
		if e.Client != "" {
			by += " (" + e.Client + ")"
		}
		rows := "-"
		if e.Rows != nil {
			rows = strconv.FormatInt(*e.Rows, 10)
		}
		what := e.SQL
		if what == "" && e.SQLHash != "" {
			what = "sha256:" + e.SQLHash[:12]
		}
		if what == "" {
			what = e.Target
		}
		if e.Reason != "" && e.Outcome != audit.OK {
			what += "  <- " + e.Reason
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%d\t%s\t%s\n", e.Time.Local().Format("2006-01-02 15:04:05"), by, e.Command,
			strings.Join(e.Sources, ","), rows, e.Ms, e.Outcome, oneLine(what, 100))
	}
	return tw.Flush()
}

// parseSince reads 90m, 24h, 7d or a date.
func parseSince(v string, now time.Time) (time.Time, error) {
	if strings.HasSuffix(v, "d") {
		if d, err := strconv.Atoi(strings.TrimSuffix(v, "d")); err == nil && d >= 0 {
			return now.AddDate(0, 0, -d), nil
		}
	}
	if d, err := time.ParseDuration(v); err == nil {
		return now.Add(-d), nil
	}
	for _, layout := range []string{"2006-01-02", time.RFC3339, "2006-01-02 15:04"} {
		if t, err := time.ParseInLocation(layout, v, time.Local); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("%q is not a duration (24h, 7d) or a date (2026-12-01)", v)
}

func oneLine(s string, n int) string {
	s = strings.Join(strings.Fields(s), " ")
	if r := []rune(s); len(r) > n {
		return string(r[:n-1]) + "…"
	}
	return s
}

// cmdTrust lets a project's .fons/sources.yaml use ${VAR} secrets, as it is now.
func cmdTrust(args []string, w io.Writer) error {
	fs := flag.NewFlagSet("trust", flag.ContinueOnError)
	revoke := fs.Bool("revoke", false, "stop trusting this project's file")
	pos, err := parse(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 0 {
		return fail(exitError, "usage: fons trust [--revoke]   (in the folder that holds .fons/sources.yaml)")
	}
	path := config.ProjectPath()
	if *revoke {
		if err := config.Untrust(path); err != nil {
			return fail(exitError, "%v", err)
		}
		fmt.Fprintf(w, "%s is no longer trusted: its ${VAR} references will not be expanded\n", path)
		return nil
	}
	f, err := config.Read(path)
	if err != nil {
		return fail(exitError, "%v", err)
	}
	if _, err := os.Stat(path); err != nil {
		return fail(exitError, "no %s here", path)
	}
	names := make([]string, 0, len(f.Sources))
	for n := range f.Sources {
		names = append(names, n)
	}
	slices.Sort(names)
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "SOURCE\tKIND\tSENDS ${VAR} TO")
	for _, n := range names {
		src := f.Sources[n]
		if !config.UsesEnv(src.URL) {
			continue
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\n", n, src.Kind, config.Host(src.URL))
	}
	tw.Flush()
	if err := config.Trust(path); err != nil {
		return fail(exitError, "%v", err)
	}
	fmt.Fprintf(w, "trusted %s as it is now; any change to it needs `fons trust` again\n", path)
	return nil
}
