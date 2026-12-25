// Package engine runs SQL in an in-process DuckDB with only the sources a query names attached.
package engine

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"

	duckdb "github.com/duckdb/duckdb-go/v2"

	"github.com/Meerkatia/fons/internal/config"
	"github.com/Meerkatia/fons/internal/sqltext"
)

// Options bound what one command may use.
type Options struct {
	MemoryLimit string // DuckDB memory_limit, for example "1GB"
	Threads     int    // 0 keeps DuckDB's default
}

// Engine is one DuckDB database living for one command.
type Engine struct {
	db       *sql.DB
	attached map[string]bool
}

// Open starts an in-memory DuckDB with the memory limit set before anything runs.
func Open(ctx context.Context, o Options) (*Engine, error) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		return nil, err
	}
	// One connection, so ATTACH and views made earlier are visible to the query.
	db.SetMaxOpenConns(1)
	stmts := []string{}
	if o.MemoryLimit != "" {
		stmts = append(stmts, fmt.Sprintf("SET memory_limit = %s", quote(o.MemoryLimit)))
	}
	if o.Threads > 0 {
		stmts = append(stmts, fmt.Sprintf("SET threads = %d", o.Threads))
	}
	for _, s := range stmts {
		if _, err := db.ExecContext(ctx, s); err != nil {
			db.Close()
			return nil, fmt.Errorf("%s: %w", s, err)
		}
	}
	return &Engine{db: db, attached: map[string]bool{}}, nil
}

// Close releases the database.
func (e *Engine) Close() error { return e.db.Close() }

// DB exposes the connection pool for callers that run their own statements.
func (e *Engine) DB() *sql.DB { return e.db }

// Attach makes a source reachable by its name: a read-only database catalog, or a view over files.
func (e *Engine) Attach(ctx context.Context, src config.Entry) error {
	if e.attached[src.Name] {
		return nil
	}
	if src.Kind == config.KindKafka {
		if err := e.attachKafka(ctx, src); err != nil {
			return redact(fmt.Errorf("source %s: %w", src.Name, err), src)
		}
		e.attached[src.Name] = true
		return nil
	}
	stmts, err := AttachStmts(src)
	if err != nil {
		return err
	}
	for _, stmt := range stmts {
		if _, err := e.db.ExecContext(ctx, stmt); err != nil {
			return redact(fmt.Errorf("source %s: %w", src.Name, err), src)
		}
	}
	if src.Kind == config.KindSQLite {
		if _, err := e.db.ExecContext(ctx, sqliteCompat); err != nil {
			return fmt.Errorf("source %s: %w", src.Name, err)
		}
	}
	e.attached[src.Name] = true
	return nil
}

// sqliteCompat lets SQL copied from a SQLite (or Cloudflare D1) code base run here as written
// where DuckDB lacks the function: julianday() gives SQLite's value, 'now' included. DuckDB's
// julian() counts from midnight, SQLite's Julian day from noon, hence the half day.
const sqliteCompat = `CREATE OR REPLACE TEMP MACRO julianday(x) AS
  CASE WHEN lower(CAST(x AS VARCHAR)) = 'now' THEN julian(CAST(now() AS TIMESTAMP))
       ELSE julian(CAST(CAST(x AS VARCHAR) AS TIMESTAMP)) END - 0.5`

// AttachSQL builds the statements that expose one source, joined into one script.
// Environment references are expanded here, at use time.
func AttachSQL(src config.Entry) (string, error) {
	stmts, err := AttachStmts(src)
	return strings.Join(stmts, ";\n"), err
}

// AttachStmts builds the statements that expose one source, run in order.
func AttachStmts(src config.Entry) ([]string, error) {
	loc, err := config.ExpandEntry(src)
	if err != nil {
		return nil, fmt.Errorf("source %s: %w", src.Name, err)
	}
	if src.Kind == config.KindIceberg {
		return icebergStmts(src, loc)
	}
	stmt, err := attachOne(src, loc)
	if err != nil {
		return nil, err
	}
	return []string{stmt}, nil
}

// redact hides the values of the ${VAR} a source refers to, should DuckDB repeat one in an error.
func redact(err error, src config.Entry) error {
	msg := err.Error()
	hidden := false
	for _, v := range config.SecretValues(src.URL) {
		if strings.Contains(msg, v) {
			msg, hidden = strings.ReplaceAll(msg, v, "***"), true
		}
	}
	if !hidden {
		return err
	}
	return errors.New(msg)
}

func attachOne(src config.Entry, loc string) (string, error) {
	name := ident(src.Name)
	switch src.Kind {
	case config.KindFiles:
		fn, err := config.FileReader(src.URL)
		if err != nil {
			return "", err
		}
		path := loc
		if strings.HasSuffix(path, "/") {
			path += "**/*.parquet"
		}
		return fmt.Sprintf("CREATE OR REPLACE TEMP VIEW %s AS SELECT * FROM %s(%s)", name, fn, quote(path)), nil
	case config.KindPostgres:
		return fmt.Sprintf("ATTACH %s AS %s (TYPE postgres, READ_ONLY)", quote(loc), name), nil
	case config.KindMySQL:
		dsn, err := mysqlDSN(loc)
		if err != nil {
			return "", fmt.Errorf("source %s: %w", src.Name, err)
		}
		return fmt.Sprintf("ATTACH %s AS %s (TYPE mysql, READ_ONLY)", quote(dsn), name), nil
	case config.KindSQLite:
		return fmt.Sprintf("ATTACH %s AS %s (TYPE sqlite, READ_ONLY)", quote(strings.TrimPrefix(loc, "sqlite:")), name), nil
	case config.KindDuckDB:
		return fmt.Sprintf("ATTACH %s AS %s (READ_ONLY)", quote(loc), name), nil
	}
	return "", fmt.Errorf("source %s: this fons does not know kind %q; upgrade fons", src.Name, src.Kind)
}

// mysqlDSN turns mysql://user:pass@host:port/db into the key=value form the DuckDB mysql extension reads.
func mysqlDSN(loc string) (string, error) {
	u, err := url.Parse(loc)
	if err != nil {
		return "", err
	}
	parts := []string{}
	add := func(k, v string) {
		if v != "" {
			parts = append(parts, k+"="+v)
		}
	}
	add("host", u.Hostname())
	add("port", u.Port())
	if u.User != nil {
		add("user", u.User.Username())
		if pw, ok := u.User.Password(); ok {
			add("passwd", pw)
		}
	}
	add("database", strings.TrimPrefix(u.Path, "/"))
	return strings.Join(parts, " "), nil
}

// Referenced returns the sources whose name appears in the query as an identifier,
// so a query that reads one database does not open connections to all of them.
func Referenced(query string, all []config.Entry) []config.Entry {
	scrubbed := stripLiterals(query)
	var out []config.Entry
	for _, e := range all {
		re := regexp.MustCompile(`(?i)(^|[^A-Za-z0-9_."])"?` + regexp.QuoteMeta(e.Name) + `"?($|[^A-Za-z0-9_])`)
		if re.MatchString(scrubbed) {
			out = append(out, e)
		}
	}
	return out
}

var literalRe = regexp.MustCompile(`'(?:[^']|'')*'|--[^\n]*`)

func stripLiterals(q string) string { return literalRe.ReplaceAllString(q, " ") }

func quote(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

func ident(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }

// Quote is exported for callers building SQL with literals.
func Quote(s string) string { return quote(s) }

// Ident is exported for callers building SQL with identifiers.
func Ident(s string) string { return ident(s) }

// Lockdown forbids, for the rest of this engine's life, any file or network access
// beyond the sources already attached: no new ATTACH, no INSTALL, no reading or writing
// other paths, and no changing these settings back. File sources keep working because
// their folders are allowed.
func (e *Engine) Lockdown(ctx context.Context, sources []config.Entry) error {
	var dirs []string
	for _, s := range sources {
		if (s.Kind != config.KindFiles && s.Kind != config.KindIceberg) || !e.attached[s.Name] {
			continue
		}
		loc, err := config.ExpandEntry(s)
		if err != nil {
			return err
		}
		if s.Kind == config.KindIceberg {
			allowed, err := icebergAllowed(loc)
			if err != nil {
				return err
			}
			for _, a := range allowed {
				dirs = append(dirs, quote(a))
			}
			continue
		}
		dirs = append(dirs, quote(globRoot(loc)))
	}
	stmts := []string{}
	if len(dirs) > 0 {
		stmts = append(stmts, "SET allowed_directories = ["+strings.Join(dirs, ", ")+"]")
	}
	stmts = append(stmts,
		"SET enable_external_access = false",
		"SET autoinstall_known_extensions = false",
		"SET lock_configuration = true",
	)
	for _, s := range stmts {
		if _, err := e.db.ExecContext(ctx, s); err != nil {
			return fmt.Errorf("%s: %w", s, err)
		}
	}
	return nil
}

// globRoot is the folder a file location reads from: the part before any glob character.
func globRoot(loc string) string {
	if i := strings.IndexAny(loc, "*?[{"); i >= 0 {
		loc = loc[:i]
	}
	if j := strings.LastIndex(loc, "/"); j >= 0 {
		return loc[:j+1]
	}
	return "./"
}

// ErrNotReadOnly is returned for any statement that is not a single SELECT.
var ErrNotReadOnly = fmt.Errorf("only a single SELECT statement is allowed")

// CheckSelect prepares the query and refuses it unless it is exactly one SELECT.
// Preparing binds the query, so unknown tables and columns are reported here too.
func (e *Engine) CheckSelect(ctx context.Context, query string) error {
	conn, err := e.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	return conn.Raw(func(dc any) error {
		c, ok := dc.(*duckdb.Conn)
		if !ok {
			return fmt.Errorf("unexpected driver connection %T", dc)
		}
		// Prepare, not PrepareContext: PrepareContext runs every statement but the last
		// while preparing, and Prepare refuses more than one statement outright.
		if n := sqltext.Count(query); n != 1 {
			return ErrNotReadOnly
		}
		s, err := c.Prepare(query)
		if err != nil {
			// Preparing binds names before the statement type is known, so an INSERT,
			// UPDATE or DELETE on a source's read-only view fails here as "not a table".
			// It is still a write, and the audit record must call it refused.
			if sqltext.HasWrite(query) {
				return ErrNotReadOnly
			}
			return err
		}
		defer s.Close()
		st, ok := s.(*duckdb.Stmt)
		if !ok {
			return fmt.Errorf("unexpected statement %T", s)
		}
		t, err := st.StatementType()
		if err != nil {
			return err
		}
		if t != duckdb.STATEMENT_TYPE_SELECT {
			return ErrNotReadOnly
		}
		return nil
	})
}
