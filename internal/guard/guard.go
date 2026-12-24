// Package guard applies the per-source policies of sources.yaml to a query before it runs:
// which tables it may read, which columns it may not touch, and how much it may scan.
package guard

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"

	"github.com/Meerkatia/fons/internal/config"
	"github.com/Meerkatia/fons/internal/engine"
	"github.com/Meerkatia/fons/internal/remote"
)

// safeFunctions are table functions that read no source: a policy never blocks them.
var safeFunctions = []string{"range", "generate_series", "unnest"}

// Parser reads the tables and table functions of one statement.
type Parser func(ctx context.Context, query string) (engine.Refs, error)

// Local checks DuckDB SQL over local sources (named <source>.<schema>.<table>) against
// the policies of the sources it attaches.
func Local(ctx context.Context, parse Parser, q string, srcs []config.Entry) error {
	if !anyRule(srcs) {
		return nil
	}
	refs, err := parse(ctx, q)
	if err != nil {
		return refuse(srcs, err)
	}
	if err := checkFunctions(refs, srcs); err != nil {
		return err
	}
	if err := checkShows(refs, srcs); err != nil {
		return err
	}
	if anyLimits(srcs) {
		for _, p := range refs.Tables {
			if err := checkLocalPath(p, srcs); err != nil {
				return err
			}
		}
	}
	return checkMasked(refs, srcs)
}

// Remote checks SQL that runs inside a remote source, written in its own dialect. Names
// are completed with the source's default catalog and schema before they are compared.
func Remote(ctx context.Context, parse Parser, q string, src config.Entry, catalog, schema string) error {
	srcs := []config.Entry{src}
	if !anyRule(srcs) {
		return nil
	}
	refs, err := parse(ctx, q)
	if err != nil {
		return refuse(srcs, err)
	}
	if err := checkFunctions(refs, srcs); err != nil {
		return err
	}
	if err := checkShows(refs, srcs); err != nil {
		return err
	}
	for _, p := range refs.Tables {
		if err := src.Policy.CheckTable(src.Name, RemoteName(src.Kind, catalog, schema, p)); err != nil {
			return err
		}
	}
	return checkMasked(refs, srcs)
}

// Table checks one table named for peek or describe: schema.table inside a local source,
// or the full name a remote source resolved.
func Table(src config.Entry, name string) error {
	if src.Kind == config.KindFiles {
		return nil
	}
	if !strings.Contains(name, ".") && !config.IsRemote(src.Kind) {
		name = DefaultSchema(src) + "." + name
	}
	return src.Policy.CheckTable(src.Name, name)
}

// RemoteName completes a table path as written in a remote source's SQL to
// [catalog.]schema.table with the source's defaults.
func RemoteName(kind, catalog, schema string, p []string) string {
	if kind == config.KindSpark && schema == "" {
		schema = "default"
	}
	full := slices.Clone(p)
	if len(full) == 1 {
		full = append([]string{schema}, full...)
	}
	if len(full) == 2 && catalog != "" && kind != config.KindRedshift {
		full = append([]string{catalog}, full...)
	}
	return strings.Join(full, ".")
}

// ListedName reads the full table name from one row of a table listing, so a listing can
// leave out what a policy does not allow. Most listings start with a "table" column
// (schema.table); Spark's SHOW TABLES gives database (or namespace) and tableName, in the
// catalog that was listed. ok is false for a listing that is not of tables.
func ListedName(kind, catalog, schema string, cols []string, row []any) (string, bool) {
	text := func(v any) string {
		switch t := v.(type) {
		case string:
			return t
		case []byte:
			return string(t)
		}
		return ""
	}
	switch {
	case len(cols) > 0 && len(row) > 0 && cols[0] == "table":
		name := text(row[0])
		if config.IsRemote(kind) {
			name = RemoteName(kind, catalog, schema, strings.Split(name, "."))
		}
		return name, name != ""
	case kind == config.KindSpark && len(cols) > 1 && len(row) > 1 && (cols[0] == "database" || cols[0] == "namespace") && cols[1] == "tableName":
		db, t := text(row[0]), text(row[1])
		if db == "" { // a temporary view
			db = "default"
		}
		name := db + "." + t
		if catalog != "" {
			name = catalog + "." + name
		}
		return name, t != ""
	}
	return "", false
}

// DefaultSchema is the schema DuckDB uses for <source>.<table> in an attached database.
func DefaultSchema(src config.Entry) string {
	switch src.Kind {
	case config.KindPostgres:
		return "public"
	case config.KindIceberg:
		return "default"
	case config.KindMySQL:
		if u, err := url.Parse(src.URL); err == nil {
			if db := strings.Trim(u.Path, "/"); db != "" {
				return db
			}
		}
	}
	return "main"
}

func anyRule(srcs []config.Entry) bool {
	for _, s := range srcs {
		if s.Policy.LimitsTables() || (s.Policy != nil && len(s.Policy.Mask) > 0) {
			return true
		}
	}
	return false
}

func anyLimits(srcs []config.Entry) bool {
	for _, s := range srcs {
		if s.Policy.LimitsTables() {
			return true
		}
	}
	return false
}

// strictest names the first source with a rule, for messages.
func strictest(srcs []config.Entry) string {
	for _, s := range srcs {
		if s.Policy != nil {
			return s.Name
		}
	}
	return srcs[0].Name
}

// LocalMask is the part of Local that SQLite's authorizer cannot do for a query run in
// SQLite itself (engine.SQLite): the masked-column rules. Tables, functions and SQLite's
// own catalog are checked by the authorizer, after SQLite has resolved every name.
func LocalMask(ctx context.Context, parse Parser, q string, srcs []config.Entry) error {
	if len(config.MaskColumns(srcs...)) == 0 {
		return nil
	}
	refs, err := parse(ctx, q)
	if err != nil {
		return refuse(srcs, err)
	}
	return checkMasked(refs, srcs)
}

// ErrUnreadable is wrapped by the refusal of a query DuckDB's parser cannot read. A query
// that runs in SQLite itself is checked by SQLite's authorizer instead (engine.SQLite).
var ErrUnreadable = errors.New("query not readable by DuckDB's parser")

func refuse(srcs []config.Entry, err error) error {
	return fmt.Errorf("policy of source %s: fons must read a query's tables before it runs, and %v; "+
		"write plainer SQL (DuckDB-readable), or change the source's policy%w", strictest(srcs), err, quiet{ErrUnreadable})
}

// quiet wraps an error for errors.Is without adding to the message.
type quiet struct{ err error }

func (q quiet) Error() string { return "" }
func (q quiet) Unwrap() error { return q.err }

// SQLitePolicy is what src's policy asks of a query run in SQLite itself. parsed tells
// whether Local read the query; when it did not, masked columns may not be read at all.
func SQLitePolicy(src config.Entry, parsed bool) engine.SQLitePolicy {
	pol := engine.SQLitePolicy{LimitsTables: src.Policy.LimitsTables()}
	if pol.LimitsTables {
		pol.Table = func(name string) error { return Table(src, name) }
	}
	if !parsed {
		for _, c := range config.MaskColumns(src) {
			if pol.Masked == nil {
				pol.Masked = map[string]bool{}
			}
			pol.Masked[strings.ToLower(strings.TrimSpace(c))] = true
		}
	}
	return pol
}

func checkFunctions(refs engine.Refs, srcs []config.Entry) error {
	for _, f := range refs.Functions {
		if slices.Contains(safeFunctions, f) {
			continue
		}
		// A file source reads through its own view; other table functions could reach a
		// source around the policy (postgres_query, query_table, system.query, ...).
		return fmt.Errorf("policy of source %s: table function %s() is not allowed while a policy applies; read tables by name", strictest(srcs), f)
	}
	return nil
}

// checkShows refuses SHOW statements while a policy limits tables: SHOW TABLES, SHOW USERS
// or SHOW GRANTS list what the engine holds, denied tables included, and name no table that
// can be checked. fons tables and the list_tables tool list what the policy allows.
func checkShows(refs engine.Refs, srcs []config.Entry) error {
	if len(refs.Shows) == 0 || !anyLimits(srcs) {
		return nil
	}
	return fmt.Errorf("policy of source %s: SHOW %s is not allowed while a policy limits tables; use fons tables (or list_tables) to see what the policy allows",
		strictest(srcs), refs.Shows[0])
}

func checkLocalPath(p []string, srcs []config.Entry) error {
	for _, s := range srcs {
		if !strings.EqualFold(s.Name, p[0]) {
			continue
		}
		if s.Kind == config.KindFiles || !s.Policy.LimitsTables() {
			return nil
		}
		rest := p[1:]
		if len(rest) == 0 {
			return fmt.Errorf("policy of source %s: name a table as %s.<schema>.<table>", s.Name, s.Name)
		}
		if len(rest) == 1 {
			rest = append([]string{DefaultSchema(s)}, rest...)
		}
		return s.Policy.CheckTable(s.Name, strings.Join(rest, "."))
	}
	return fmt.Errorf("policy of source %s: cannot tell which source %s belongs to; name tables as <source>.<schema>.<table>",
		strictest(srcs), strings.Join(p, "."))
}

// RemoteQuery runs every check for user SQL bound for a remote source, in order: one
// read-only statement, tables and masked columns, then the scan estimate.
func RemoteQuery(ctx context.Context, c *remote.Conn, src config.Entry, q string) error {
	if err := remote.CheckReadOnly(q); err != nil {
		return err
	}
	if err := Remote(ctx, engine.ParseTables, q, src, c.Catalog, c.Schema); err != nil {
		return err
	}
	return Scan(ctx, c, src, q)
}
