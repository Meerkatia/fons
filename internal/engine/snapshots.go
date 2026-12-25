package engine

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/Meerkatia/fons/internal/config"
)

// Snapshot is the version of one Iceberg table that an answer was read from. Running the
// same SQL with `<table> AT (VERSION => <ID>)` reads the same rows again, for as long as
// the catalog keeps the snapshot.
type Snapshot struct {
	Table string     `json:"table"`
	ID    string     `json:"snapshot_id,omitempty"` // text: a 64-bit number loses digits in JSON readers
	Time  *time.Time `json:"snapshot_time,omitempty"`
	Error string     `json:"error,omitempty"` // why it is not known; the answer itself is unaffected
}

// String says it in one line, with the age counted from now, since an agent has no clock.
func (s Snapshot) String() string {
	if s.Time == nil {
		return s.Table + ": snapshot not known (" + s.Error + ")"
	}
	return fmt.Sprintf("%s as of %s, %s ago, snapshot %s", s.Table, s.Time.UTC().Format("2006-01-02T15:04:05Z"), age(time.Since(*s.Time)), s.ID)
}

func age(d time.Duration) string {
	switch {
	case d < time.Minute:
		return fmt.Sprintf("%ds", max(0, int(d.Seconds())))
	case d < time.Hour:
		return fmt.Sprintf("%dm", int(d.Minutes()))
	case d < 48*time.Hour:
		return fmt.Sprintf("%dh%02dm", int(d.Hours()), int(d.Minutes())%60)
	}
	return fmt.Sprintf("%dd", int(d.Hours())/24)
}

// Reading runs one query and can then tell which Iceberg snapshots it read. Both happen in
// one transaction: DuckDB reads a table's metadata once per transaction, so a commit that
// lands between the query and the lookup cannot make the answer claim the wrong snapshot.
type Reading struct {
	runner
	tx     *sql.Tx
	tables []icebergRef
}

type runner interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// icebergRef is one Iceberg table a query reads, with its AT clause if it has one.
type icebergRef struct {
	src  config.Entry
	path []string
	unit string // VERSION or TIMESTAMP, "" for the current snapshot
	expr any    // the AT expression, as DuckDB's parse tree
}

// Reading prepares to run query over srcs. Without an Iceberg source it is the plain
// database. Until Close, the engine's one connection belongs to it.
func (e *Engine) Reading(ctx context.Context, query string, srcs []config.Entry) (*Reading, error) {
	lakes := map[string]config.Entry{}
	for _, s := range srcs {
		if s.Kind == config.KindIceberg {
			lakes[strings.ToLower(s.Name)] = s
		}
	}
	if len(lakes) == 0 {
		return &Reading{runner: e.db}, nil
	}
	// SQL the parser cannot serialize still runs; it only comes without its snapshots.
	refs, err := e.TablesIn(ctx, query)
	if err != nil {
		return &Reading{runner: e.db}, nil
	}
	tables := icebergRefs(refs.Tree, lakes)
	if len(tables) == 0 {
		return &Reading{runner: e.db}, nil
	}
	tx, err := e.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	return &Reading{runner: tx, tx: tx, tables: tables}, nil
}

// Close ends the transaction. Nothing was written, so there is nothing to keep.
func (r *Reading) Close() {
	if r.tx != nil {
		_ = r.tx.Rollback()
	}
}

// Snapshots names the snapshot of every Iceberg table the query read. Call it once the
// query's rows are closed. A lookup that fails is reported on its table, never as an error
// of the answer.
func (r *Reading) Snapshots(ctx context.Context) []Snapshot {
	var out []Snapshot
	seen := map[string]bool{}
	for _, t := range r.tables {
		s := Snapshot{Table: strings.Join(t.path, ".")}
		id, at, err := t.snapshot(ctx, r.runner)
		if err != nil {
			s.Error = redact(err, t.src).Error()
		} else {
			at = at.UTC()
			s.ID, s.Time = id, &at
		}
		if key := strings.ToLower(s.Table) + "\x00" + s.ID; !seen[key] {
			seen[key] = true
			out = append(out, s)
		}
	}
	return out
}

var errNoSnapshot = errors.New("the table has no snapshot yet")

// version is one row of iceberg_snapshots.
type version struct {
	id  string
	seq int64
	at  time.Time
}

func (t icebergRef) snapshot(ctx context.Context, db runner) (string, time.Time, error) {
	quoted := make([]string, len(t.path))
	for i, p := range t.path {
		quoted[i] = ident(p)
	}
	table := strings.Join(quoted, ".")
	all, err := versions(ctx, db, table)
	if err != nil {
		return "", time.Time{}, err
	}
	if len(all) == 0 {
		return "", time.Time{}, errNoSnapshot
	}
	matches := func(version) bool { return true }
	switch {
	case t.unit == "VERSION":
		var id string
		if err := evaluate(ctx, db, t.expr, "(%s)::UBIGINT::VARCHAR", &id); err != nil {
			return "", time.Time{}, err
		}
		matches = func(v version) bool { return v.id == id }
	case t.unit == "TIMESTAMP":
		// As DuckDB reads it: a value without a time zone is UTC.
		var ms int64
		if err := evaluate(ctx, db, t.expr, "CASE WHEN typeof(%[1]s) = 'TIMESTAMP WITH TIME ZONE' THEN epoch_ms((%[1]s)::TIMESTAMPTZ) ELSE epoch_ms((%[1]s)::TIMESTAMP) END", &ms); err != nil {
			return "", time.Time{}, err
		}
		matches = func(v version) bool { return v.at.UnixMilli() <= ms }
	case t.unit != "":
		return "", time.Time{}, fmt.Errorf("AT (%s => ...) is not a snapshot id or a time", t.unit)
	case len(all) > 1:
		// The newest snapshot is not always the current one: a rollback makes an older one
		// current, and a branch adds newer ones. DuckDB does not name the current snapshot,
		// but iceberg_metadata lists its manifests, and a commit stamps the manifest it
		// writes with its own sequence number.
		var seq sql.NullInt64
		if err := db.QueryRowContext(ctx, "SELECT max(manifest_sequence_number) FROM iceberg_metadata("+table+")").Scan(&seq); err != nil {
			return "", time.Time{}, err
		}
		if !seq.Valid {
			return "", time.Time{}, errors.New("the current snapshot holds no files to tell it by")
		}
		matches = func(v version) bool { return v.seq == seq.Int64 }
	}
	var found *version
	for i, v := range all {
		if matches(v) && (found == nil || v.at.After(found.at)) {
			found = &all[i]
		}
	}
	if found == nil {
		return "", time.Time{}, errors.New("no snapshot matches")
	}
	return found.id, found.at, nil
}

func versions(ctx context.Context, db runner, table string) ([]version, error) {
	rows, err := db.QueryContext(ctx, "SELECT snapshot_id::VARCHAR, sequence_number, timestamp_ms FROM iceberg_snapshots("+table+")")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []version
	for rows.Next() {
		var v version
		if err := rows.Scan(&v.id, &v.seq, &v.at); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

// evaluate computes an AT expression in the query's own transaction, so now() is the same
// moment it was for the query. form places the expression in the SELECT.
func evaluate(ctx context.Context, db runner, expr any, form string, dest any) error {
	text, err := exprSQL(ctx, db, expr)
	if err != nil {
		return err
	}
	return db.QueryRowContext(ctx, "SELECT "+fmt.Sprintf(form, text)).Scan(dest)
}

// exprSQL turns an expression of DuckDB's parse tree back into SQL.
func exprSQL(ctx context.Context, db runner, expr any) (string, error) {
	var js string
	if err := db.QueryRowContext(ctx, "SELECT json_serialize_sql('SELECT 1')::VARCHAR").Scan(&js); err != nil {
		return "", err
	}
	var doc struct {
		Error      bool             `json:"error"`
		Statements []map[string]any `json:"statements"`
	}
	if err := json.Unmarshal([]byte(js), &doc); err != nil {
		return "", err
	}
	if len(doc.Statements) != 1 {
		return "", errors.New("cannot read the AT clause")
	}
	node, _ := doc.Statements[0]["node"].(map[string]any)
	if node == nil {
		return "", errors.New("cannot read the AT clause")
	}
	node["select_list"] = []any{expr}
	b, err := json.Marshal(map[string]any{"error": false, "statements": []any{zeroLocations(doc.Statements[0])}})
	if err != nil {
		return "", err
	}
	var text string
	if err := db.QueryRowContext(ctx, "SELECT json_deserialize_sql(?::JSON)", string(b)).Scan(&text); err != nil {
		return "", err
	}
	return strings.TrimSuffix(strings.TrimSpace(strings.TrimPrefix(text, "SELECT ")), ";"), nil
}

// zeroLocations clears the positions in the original text: "none" is 2^64-1, which became
// a float64 on the way here and would not read back as the integer DuckDB wants.
func zeroLocations(v any) any {
	switch x := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, c := range x {
			if k == "query_location" || k == "query_location_length" {
				out[k] = 0
			} else {
				out[k] = zeroLocations(c)
			}
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, c := range x {
			out[i] = zeroLocations(c)
		}
		return out
	}
	return v
}

// icebergRefs finds the tables of Iceberg sources in a parse tree, each with its AT clause.
func icebergRefs(tree any, lakes map[string]config.Entry) []icebergRef {
	var out []icebergRef
	var walk func(v any)
	walk = func(v any) {
		switch x := v.(type) {
		case []any:
			for _, c := range x {
				walk(c)
			}
		case map[string]any:
			if t, _ := x["type"].(string); t == "BASE_TABLE" {
				if p := tablePath(x); len(p) > 1 {
					if src, ok := lakes[strings.ToLower(p[0])]; ok {
						ref := icebergRef{src: src, path: p}
						if at, ok := x["at_clause"].(map[string]any); ok {
							ref.unit, _ = at["unit"].(string)
							ref.unit = strings.ToUpper(ref.unit)
							ref.expr = at["expr"]
						}
						out = append(out, ref)
					}
				}
			}
			for _, k := range slices.Sorted(maps.Keys(x)) {
				walk(x[k])
			}
		}
	}
	walk(tree)
	return out
}
