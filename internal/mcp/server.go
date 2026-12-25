// Package mcp serves fons to AI agents over the Model Context Protocol (stdio, JSON-RPC 2.0).
//
// The agent sees only the sources in sources.yaml and only through read-only tools.
// Every call opens a fresh in-process DuckDB, attaches the sources it names, then locks
// the database: no new attachments, no file or network access beyond those sources, and
// no settings changes. Only a single SELECT runs. Sensitive-looking columns are masked,
// results are capped, and secrets from the environment never appear in a reply.
package mcp

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/Meerkatia/fons/internal/audit"
	"github.com/Meerkatia/fons/internal/auth"
	"github.com/Meerkatia/fons/internal/config"
	"github.com/Meerkatia/fons/internal/engine"
	"github.com/Meerkatia/fons/internal/guard"
	"github.com/Meerkatia/fons/internal/output"
	"github.com/Meerkatia/fons/internal/remote"
)

// Protocol versions this server speaks; the first is preferred.
var protocolVersions = []string{"2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"}

// Options are fixed by the person who starts the server, not by the agent.
type Options struct {
	Version     string
	MemoryLimit string
	Threads     int // DuckDB threads per call; 0 = all cores
	Timeout     time.Duration
	MaxRows     int  // hard cap on rows returned by one call
	NoMask      bool // show sensitive columns (the person chose this with --no-mask)
	// Format is how results reach the agent: "compact" (tab-separated text, fewer tokens)
	// or "json" (the default here, for programs that parse the reply).
	Format string
	// SchemaHint puts the tables and columns of local sources into the instructions the
	// client receives at startup (compact format only), so an agent can write its first
	// query without a listing call.
	SchemaHint bool
	// Context is what a repository's code says about the data (arche's fons-context.json):
	// added to the instructions, and the schema hint then lists the columns of the tables
	// the code reads and only the names of the others.
	Context *Context
	// GlobalOnly serves only the global sources.yaml, never a project file in the
	// folder the server was started in (the HTTP server sets it).
	GlobalOnly bool
}

// clientSession is one connected client: its name and, over HTTP, who signed in.
type clientSession struct {
	client  string
	id      *auth.Identity // nil on stdio: the person who started fons
	surface string
}

// Server answers MCP requests.
type Server struct {
	opt   Options
	mu    sync.Mutex    // one DuckDB at a time keeps memory bounded
	stdio clientSession // the one client of Serve
	Warn  io.Writer     // where a failed audit write is reported (stderr); nil to stay quiet
}

// New returns a server with defaults filled in.
func New(o Options) *Server {
	if o.MaxRows <= 0 {
		o.MaxRows = 1000
	}
	if o.Timeout <= 0 {
		o.Timeout = 60 * time.Second
	}
	if o.MemoryLimit == "" {
		o.MemoryLimit = "1GB"
	}
	return &Server{opt: o, stdio: clientSession{surface: "mcp"}}
}

type request struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type response struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// Serve reads one JSON-RPC message per line from in and writes replies to out until in ends.
func (s *Server) Serve(ctx context.Context, in io.Reader, out io.Writer) error {
	sc := bufio.NewScanner(in)
	sc.Buffer(make([]byte, 64*1024), 16*1024*1024)
	enc := json.NewEncoder(out)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var req request
		if err := json.Unmarshal([]byte(line), &req); err != nil {
			if err := enc.Encode(response{JSONRPC: "2.0", ID: json.RawMessage("null"), Error: &rpcError{-32700, "parse error"}}); err != nil {
				return err
			}
			continue
		}
		result, rerr := s.handle(ctx, &s.stdio, req)
		if len(req.ID) == 0 { // a notification gets no reply
			continue
		}
		resp := response{JSONRPC: "2.0", ID: req.ID, Result: result, Error: rerr}
		if rerr == nil && result == nil {
			resp.Result = struct{}{}
		}
		if err := enc.Encode(resp); err != nil {
			return err
		}
	}
	return sc.Err()
}

func (s *Server) handle(ctx context.Context, sess *clientSession, req request) (any, *rpcError) {
	switch req.Method {
	case "initialize":
		var p struct {
			ProtocolVersion string `json:"protocolVersion"`
			ClientInfo      struct {
				Name    string `json:"name"`
				Version string `json:"version"`
			} `json:"clientInfo"`
		}
		_ = json.Unmarshal(req.Params, &p)
		sess.client = strings.TrimSpace(p.ClientInfo.Name + " " + p.ClientInfo.Version)
		v := protocolVersions[0]
		for _, known := range protocolVersions {
			if p.ProtocolVersion == known {
				v = known
			}
		}
		instructions := baseInstructions
		if s.hasRemote(sess) {
			instructions += " " + remoteInstructions
		}
		if s.has(sess, config.KindSQLite) {
			instructions += " " + sqliteInstructions
		}
		if s.has(sess, config.KindIceberg) {
			instructions += " " + icebergInstructions
		}
		if s.has(sess, config.KindKafka) {
			instructions += " " + kafkaInstructions
		}
		if c := s.opt.Context; c != nil && c.Text != "" {
			instructions += "\n\n" + c.Text
		}
		if hint := s.schemaHint(ctx, sess); hint != "" {
			instructions += "\n\n" + hint
		}
		return map[string]any{
			"protocolVersion": v,
			"capabilities":    map[string]any{"tools": map[string]any{}},
			"serverInfo":      map[string]any{"name": "fons", "version": s.opt.Version},
			"instructions":    instructions,
		}, nil
	case "ping":
		return struct{}{}, nil
	case "tools/list":
		return map[string]any{"tools": s.tools()}, nil
	case "tools/call":
		var p struct {
			Name      string         `json:"name"`
			Arguments map[string]any `json:"arguments"`
		}
		if err := json.Unmarshal(req.Params, &p); err != nil {
			return nil, &rpcError{-32602, "invalid params"}
		}
		return s.call(ctx, sess, p.Name, p.Arguments), nil
	}
	if strings.HasPrefix(req.Method, "notifications/") {
		return nil, nil
	}
	return nil, &rpcError{-32601, "method not found: " + req.Method}
}

func (s *Server) tools() []map[string]any {
	list := tools()
	if c := s.opt.Context; c != nil && len(c.Blocks) > 0 {
		list = append(list, map[string]any{"name": "definitions",
			"description": "The repository SQL's definition of a business term: rows kept, joins, column formulas, comments. " +
				"search: words from the question; or names: tables, comma-separated.",
			"inputSchema": map[string]any{"type": "object", "properties": map[string]any{
				"search": map[string]any{"type": "string"}, "names": map[string]any{"type": "string"}}},
			"annotations": map[string]any{"readOnlyHint": true}})
	}
	return list
}

func tools() []map[string]any {
	str := func(desc string) map[string]any { return map[string]any{"type": "string", "description": desc} }
	num := func(desc string) map[string]any {
		return map[string]any{"type": "integer", "minimum": 1, "description": desc}
	}
	obj := func(props map[string]any, required ...string) map[string]any {
		o := map[string]any{"type": "object", "properties": props}
		if len(required) > 0 {
			o["required"] = required
		}
		return o
	}
	ro := map[string]any{"readOnlyHint": true}
	// Every word here is sent with every request of a session: keep them short.
	return []map[string]any{
		{"name": "list_sources", "description": "Registered data sources: name, kind, remote.",
			"inputSchema": obj(map[string]any{}), "annotations": ro},
		{"name": "list_tables", "description": "Tables of a source (a file source: its columns). columns=true adds every table's columns and types.",
			"inputSchema": obj(map[string]any{"source": str(""), "schema": str("Remote sources only."),
				"columns": map[string]any{"type": "boolean"}}, "source"), "annotations": ro},
		{"name": "describe", "description": "Columns and types of tables, comma-separated: source.schema.table (files: source).",
			"inputSchema": obj(map[string]any{"table": str("")}, "table"), "annotations": ro},
		{"name": "peek", "description": "Sample rows, sensitive columns masked.",
			"inputSchema": obj(map[string]any{"table": str(""), "rows": num("Default 5, at most 50.")}, "table"), "annotations": ro},
		{"name": "query", "description": "Run one read-only SELECT; rows come back capped. Local sources: DuckDB SQL, tables named <source>.<schema>.<table>, no source argument. " +
			"Remote sources (redshift, trino, presto, snowflake, spark): pass source, write that engine's SQL.",
			"inputSchema": obj(map[string]any{"sql": str(""), "source": str("Only for a remote source; omit it for local ones."),
				"max_rows": num("Default 200.")}, "sql"), "annotations": ro},
	}
}

const baseInstructions = "Read-only SQL over the user's sources. Use few calls and aggregate in SQL. " +
	"Name tables <source>.<schema>.<table> (file sources: <source>). Results are capped; sensitive columns are masked."

// remoteInstructions is added only when a remote source is registered.
const remoteInstructions = "For a Redshift, Trino, Presto, Snowflake or Spark source pass source=<name> to query and " +
	"write that engine's SQL with schema.table names (Hive tables are reached through Trino or Presto)."

// sqliteInstructions is added when a SQLite source is registered.
const sqliteInstructions = "A SQLite source runs SQLite SQL first (date('now', '-7 days'), julianday; the app's own SQL as written); DuckDB SQL works too."

// icebergInstructions is added when an Iceberg source is registered.
const icebergInstructions = "An answer from an Iceberg source ends with the snapshot it read and its age: say how fresh the data is. " +
	"To read an earlier state: FROM <table> AT (TIMESTAMP => TIMESTAMPTZ '2026-01-31 09:00:00+00') or AT (VERSION => <snapshot id>)."

// kafkaInstructions is added when a Kafka source is registered.
const kafkaInstructions = "A Kafka source has three tables, read live: main.topics, main.partitions (offsets, last_message_at) and " +
	"main.consumer_lag. Messages cannot be read. Jobs that keep offsets elsewhere (Spark, Flink) are not in consumer_lag."

// has tells whether the session can reach a source of this kind.
func (s *Server) has(sess *clientSession, kind string) bool {
	load := config.LoadAll
	if s.opt.GlobalOnly {
		load = config.LoadGlobal
	}
	every, err := load()
	if err != nil {
		return false
	}
	for _, e := range sess.id.Filter(every) {
		if e.Kind == kind {
			return true
		}
	}
	return false
}

// hasRemote tells whether the session can reach a source that runs queries itself.
func (s *Server) hasRemote(sess *clientSession) bool {
	load := config.LoadAll
	if s.opt.GlobalOnly {
		load = config.LoadGlobal
	}
	every, err := load()
	if err != nil {
		return true // say too much rather than too little
	}
	for _, e := range sess.id.Filter(every) {
		if config.IsRemote(e.Kind) {
			return true
		}
	}
	return false
}

// schemaHintMax bounds the schema put into the instructions: past it the agent lists
// tables itself, so a large catalog never bloats every request.
const schemaHintMax = 6000

// schemaHintTime is the most the schema hint may add to the client's startup.
const schemaHintTime = 5 * time.Second

// schemaHint lists every local source's tables with their columns, through the same
// list_tables call an agent would make (policy, masking and the audit record included).
// Remote sources are left out: reaching a warehouse at startup would slow every session.
func (s *Server) schemaHint(ctx context.Context, sess *clientSession) string {
	if !s.opt.SchemaHint || s.opt.Format != "compact" {
		return ""
	}
	load := config.LoadAll
	if s.opt.GlobalOnly {
		load = config.LoadGlobal
	}
	every, err := load()
	if err != nil {
		return ""
	}
	// An unreachable database must not hold up the client's connection.
	ctx, cancel := context.WithTimeout(ctx, schemaHintTime)
	defer cancel()
	var b strings.Builder
	for _, e := range sess.id.Filter(every) {
		if ctx.Err() != nil {
			return ""
		}
		if config.IsRemote(e.Kind) {
			continue
		}
		res := s.call(ctx, sess, "list_tables", map[string]any{"source": e.Name, "columns": true})
		if isErr, _ := res["isError"].(bool); isErr {
			continue
		}
		text, _ := res["content"].([]map[string]any)[0]["text"].(string)
		if c := s.opt.Context; c != nil && len(c.Tables) > 0 {
			text = c.narrow(e.Name, text)
		}
		fmt.Fprintf(&b, "Source %s (%s):\n%s\n", e.Name, e.Kind, text)
		if b.Len() > schemaHintMax {
			return ""
		}
	}
	if b.Len() == 0 {
		return ""
	}
	return "Tables and columns of the local sources, read when this session started " +
		"(no need to list them again; name tables <source>.<schema>.<table>):\n" + strings.TrimSpace(b.String())
}

// call runs one tool and always returns a CallToolResult; failures set isError.
func (s *Server) call(ctx context.Context, sess *clientSession, name string, args map[string]any) map[string]any {
	if name == "definitions" && s.opt.Context != nil {
		// Reads only the repository's SQL definitions loaded at startup, never a source.
		text, err := s.opt.Context.definitions(argString(args, "names"), argString(args, "search"))
		if err != nil {
			return failure(err, nil)
		}
		return map[string]any{"content": []map[string]any{{"type": "text", "text": text}}}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, s.opt.Timeout)
	defer cancel()
	load := config.LoadAll
	if s.opt.GlobalOnly {
		load = config.LoadGlobal
	}
	every, err := load()
	if err != nil {
		return failure(err, nil)
	}
	// A signed-in person sees only the sources server.yaml gives them: the others do not
	// exist for this call, so they can be neither listed nor attached.
	all := sess.id.Filter(every)
	trail := s.trail(sess, name, args, all)
	start := time.Now()
	var v any
	defer func() {
		if trail.Command == "" {
			return
		}
		if m, ok := v.(map[string]any); ok {
			if n, ok := m["row_count"].(int); ok {
				r := int64(n)
				trail.Rows = &r
			}
			trail.Snapshots, _ = m["as_of"].([]engine.Snapshot)
		}
		var secrets []string
		for _, e := range every {
			secrets = append(secrets, config.SecretValues(e.URL)...)
		}
		if aerr := audit.Finish(trail, start, err, secrets); aerr != nil && s.Warn != nil {
			fmt.Fprintln(s.Warn, "fons mcp: warning:", aerr)
		}
	}()
	switch name {
	case "list_sources":
		v, err = listSources(all)
	case "list_tables":
		v, err = s.listTables(ctx, all, argString(args, "source"), argString(args, "schema"), argBool(args, "columns"))
	case "describe":
		v, err = s.describeAll(ctx, all, argString(args, "table"))
	case "peek":
		n := clamp(argInt(args, "rows", 5), 1, 50)
		v, err = s.peek(ctx, all, argString(args, "table"), n)
	case "query":
		n := clamp(argInt(args, "max_rows", 200), 1, s.opt.MaxRows)
		v, err = s.query(ctx, all, argString(args, "sql"), argString(args, "source"), n)
	default:
		err = fmt.Errorf("unknown tool %q", name)
	}
	if err != nil {
		return failure(err, every)
	}
	if s.opt.Format == "compact" {
		return map[string]any{"content": []map[string]any{{"type": "text", "text": compact(name, v)}}}
	}
	b, err := json.Marshal(v)
	if err != nil {
		return failure(err, every)
	}
	return map[string]any{"content": []map[string]any{{"type": "text", "text": string(b)}}}
}

// failure reports an error to the agent with every secret the sources refer to hidden.
func failure(err error, all []config.Entry) map[string]any {
	msg := err.Error()
	if errors.Is(err, context.DeadlineExceeded) {
		msg = "the query took too long and was stopped; narrow it or aggregate"
	}
	for _, e := range all {
		for _, secret := range config.SecretValues(e.URL) {
			msg = strings.ReplaceAll(msg, secret, output.Mask)
		}
	}
	return map[string]any{"content": []map[string]any{{"type": "text", "text": msg}}, "isError": true}
}

// sourceInfo is one entry of list_sources.
type sourceInfo struct {
	Name   string `json:"name"`
	Kind   string `json:"kind"`
	Remote bool   `json:"remote,omitempty"`
}

func listSources(all []config.Entry) (any, error) {
	out := make([]sourceInfo, 0, len(all))
	for _, e := range all {
		out = append(out, sourceInfo{e.Name, e.Kind, config.IsRemote(e.Kind)})
	}
	return map[string]any{"sources": out}, nil
}

// open starts a locked engine with the given sources attached.
func (s *Server) open(ctx context.Context, srcs []config.Entry) (*engine.Engine, error) {
	e, err := engine.Open(ctx, engine.Options{MemoryLimit: s.opt.MemoryLimit, Threads: s.opt.Threads})
	if err != nil {
		return nil, err
	}
	for _, src := range srcs {
		if err := e.Attach(ctx, src); err != nil {
			e.Close()
			return nil, err
		}
	}
	if err := e.Lockdown(ctx, srcs); err != nil {
		e.Close()
		return nil, err
	}
	return e, nil
}

func find(all []config.Entry, name string) (config.Entry, error) {
	for _, e := range all {
		if e.Name == name {
			return e, nil
		}
	}
	return config.Entry{}, fmt.Errorf("no source named %q; call list_sources", name)
}

func (s *Server) rows(ctx context.Context, e *engine.Engine, q string, max int, srcs ...config.Entry) (map[string]any, error) {
	r, err := e.Reading(ctx, q, srcs)
	if err != nil {
		return nil, err
	}
	defer r.Close()
	rows, err := r.QueryContext(ctx, q)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	m, err := s.collect(rows, max, srcs...)
	if err != nil {
		return nil, err
	}
	rows.Close() // before the lookup: both use the engine's one connection
	if snaps := r.Snapshots(ctx); len(snaps) > 0 {
		m["as_of"] = snaps
	}
	return m, nil
}

// collect reads at most max rows, lowered by the sources' max_rows, masking their policy's columns too.
func (s *Server) collect(rows output.Rows, max int, srcs ...config.Entry) (map[string]any, error) {
	cols, data, res, err := output.Collect(rows, output.Options{
		MaxRows: config.RowCap(max, srcs...),
		NoMask:  s.opt.NoMask,
		Mask:    config.MaskColumns(srcs...),
	})
	if err != nil {
		return nil, err
	}
	out := make([][]any, len(data))
	for i, r := range data {
		row := make([]any, len(r))
		for j, v := range r {
			row[j] = output.JSONValue(v)
		}
		out[i] = row
	}
	m := map[string]any{"columns": cols, "rows": out, "row_count": res.Rows, "truncated": res.Truncated}
	if len(res.Masked) > 0 {
		m["masked_columns"] = res.Masked
	}
	return m, nil
}

// remoteRows runs SQL inside a remote source; userSQL is checked as one read-only statement.
func (s *Server) remoteRows(ctx context.Context, src config.Entry, q string, userSQL bool, max int) (map[string]any, error) {
	c, err := remote.Open(src)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	max = config.RowCap(max, src)
	if max > 0 {
		c.MaxRows = max + 1 // one more, to tell that the result was cut
	}
	var rows *remote.Rows
	if userSQL {
		if err := guard.RemoteQuery(ctx, c, src, q); err != nil {
			return nil, err
		}
		rows, err = c.Query(ctx, q)
	} else {
		rows, err = c.Run(ctx, q)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return s.collect(rows, max, src)
}

func (s *Server) listTables(ctx context.Context, all []config.Entry, name, schema string, columns bool) (any, error) {
	src, err := find(all, name)
	if err != nil {
		return nil, err
	}
	if config.IsRemote(src.Kind) {
		if columns {
			return s.remoteColumns(ctx, src, schema)
		}
		c, err := remote.Open(src)
		if err != nil {
			return nil, err
		}
		defer c.Close()
		if schema == "" && src.Kind != config.KindRedshift {
			schema = c.Schema
		}
		q, err := c.TablesSQL("", schema)
		if err != nil {
			return nil, err
		}
		rows, err := c.Run(ctx, q)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		m, err := s.collect(rows, 10000)
		if err != nil {
			return nil, err
		}
		catalog := c.Catalog
		if cat, sch, ok := strings.Cut(schema, "."); ok && src.Kind == config.KindSpark {
			catalog, schema = cat, sch
		}
		return hideDenied(m, src, catalog, schema), nil
	}
	e, err := s.open(ctx, []config.Entry{src})
	if err != nil {
		return nil, err
	}
	defer e.Close()
	q := fmt.Sprintf(`SELECT schema_name || '.' || table_name AS "table", estimated_size AS rows_estimate
FROM duckdb_tables() WHERE database_name = %s ORDER BY 1`, engine.Quote(src.Name))
	if columns {
		q = fmt.Sprintf(`SELECT t.schema_name || '.' || t.table_name AS "table", t.estimated_size AS rows_estimate,
  string_agg(c.column_name || ' ' || replace(replace(lower(c.data_type), 'integer', 'int'), 'boolean', 'bool'), ', ' ORDER BY c.column_index) AS columns
FROM duckdb_tables() t JOIN duckdb_columns() c
  ON c.database_name = t.database_name AND c.schema_name = t.schema_name AND c.table_name = t.table_name
WHERE t.database_name = %s GROUP BY ALL ORDER BY 1`, engine.Quote(src.Name))
	}
	if src.Kind == config.KindFiles {
		q = fmt.Sprintf("SELECT column_name, column_type FROM (DESCRIBE %s)", engine.Ident(src.Name))
	}
	m, err := s.rows(ctx, e, q, 10000)
	if err != nil || src.Kind == config.KindFiles {
		return m, err
	}
	return hideDenied(m, src, "", ""), nil
}

// remoteColumns lists every table of a remote source (or of one schema) with its columns,
// grouped from one catalog query, so an agent needs no describe per table.
func (s *Server) remoteColumns(ctx context.Context, src config.Entry, schema string) (any, error) {
	c, err := remote.Open(src)
	if err != nil {
		return nil, err
	}
	defer c.Close()
	catalog := c.Catalog
	if cat, sch, ok := strings.Cut(schema, "."); ok && src.Kind != config.KindRedshift {
		catalog, schema = cat, sch
	}
	q, err := c.AllColumnsSQL(catalog, schema)
	if err != nil {
		return nil, err
	}
	rows, err := c.Run(ctx, q)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	const most = 20000
	m, err := s.collect(rows, most)
	if err != nil {
		return nil, err
	}
	data, _ := m["rows"].([][]any)
	var out [][]any
	for _, r := range data {
		if len(r) < 3 {
			continue
		}
		t, col := fmt.Sprint(r[0]), fmt.Sprint(r[1])+" "+shortType(fmt.Sprint(r[2]))
		if n := len(out); n > 0 && out[n-1][0] == t {
			out[n-1][1] = out[n-1][1].(string) + ", " + col
			continue
		}
		out = append(out, []any{t, col})
	}
	res := map[string]any{"columns": []string{"table", "columns"}, "rows": out, "row_count": len(out), "truncated": m["truncated"]}
	if catalog == c.Catalog && src.Kind != config.KindRedshift && schema == "" {
		schema = c.Schema
	}
	return hideDenied(res, src, catalog, schema), nil
}

// shortType spells the long SQL type names of catalogs (Redshift's "character varying",
// "timestamp without time zone") the short way, which says the same in fewer tokens.
func shortType(t string) string {
	l := strings.ToLower(t)
	for _, r := range [][2]string{
		{"character varying", "varchar"}, {"timestamp without time zone", "timestamp"},
		{"timestamp with time zone", "timestamptz"}, {"time without time zone", "time"},
		{"double precision", "double"}, {"integer", "int"}, {"boolean", "bool"}, {"character", "char"},
	} {
		if strings.HasPrefix(l, r[0]) {
			return r[1] + l[len(r[0]):]
		}
	}
	return l
}

// hideDenied drops the tables a source's policy does not allow from a listing whose
// first column is schema.table, so an agent is not offered what it may not read.
func hideDenied(m map[string]any, src config.Entry, catalog, schema string) map[string]any {
	cols, _ := m["columns"].([]string)
	if !src.Policy.LimitsTables() {
		return m
	}
	if _, ok := guard.ListedName(src.Kind, "", "", cols, []any{"s.t", "t"}); !ok {
		return m
	}
	rows, _ := m["rows"].([][]any)
	kept := rows[:0]
	for _, r := range rows {
		if name, ok := guard.ListedName(src.Kind, catalog, schema, cols, r); ok && guard.Table(src, name) == nil {
			kept = append(kept, r)
		}
	}
	m["rows"], m["row_count"] = kept, len(kept)
	return m
}

// target parses <source>[.<schema>.<table>] and opens an engine for it.
func (s *Server) target(ctx context.Context, all []config.Entry, table string) (*engine.Engine, string, error) {
	parts := strings.Split(table, ".")
	src, err := find(all, parts[0])
	if err != nil {
		return nil, "", err
	}
	if src.Kind != config.KindFiles && len(parts) < 2 {
		return nil, "", fmt.Errorf("%s is a database; name a table such as %s.public.orders (see list_tables)", src.Name, src.Name)
	}
	if len(parts) > 1 {
		if err := guard.Table(src, strings.Join(parts[1:], ".")); err != nil {
			return nil, "", err
		}
	}
	quoted := make([]string, len(parts))
	for i, p := range parts {
		quoted[i] = engine.Ident(p)
	}
	e, err := s.open(ctx, []config.Entry{src})
	if err != nil {
		return nil, "", err
	}
	return e, strings.Join(quoted, "."), nil
}

// remoteTable resolves a table inside a remote source, or reports ok=false for a local one.
func remoteTable(all []config.Entry, table string) (config.Entry, *remote.Conn, remote.Table, bool, error) {
	parts := strings.Split(table, ".")
	src, err := find(all, parts[0])
	if err != nil || !config.IsRemote(src.Kind) {
		return src, nil, remote.Table{}, false, nil
	}
	c, err := remote.Open(src)
	if err != nil {
		return src, nil, remote.Table{}, true, err
	}
	t, err := c.ParseTable(parts[1:])
	if err == nil {
		err = guard.Table(src, guard.RemoteName(src.Kind, t.Catalog, t.Schema, []string{t.Name}))
	}
	if err != nil {
		c.Close()
		return src, nil, remote.Table{}, true, err
	}
	return src, c, t, true, nil
}

// describeAll describes one table, or several comma-separated ones as one listing of
// table and columns, so an agent learns the tables a question needs in a single call.
func (s *Server) describeAll(ctx context.Context, all []config.Entry, tables string) (any, error) {
	var names []string
	for _, t := range strings.Split(tables, ",") {
		if t = strings.TrimSpace(t); t != "" {
			names = append(names, t)
		}
	}
	if len(names) <= 1 {
		return s.describe(ctx, all, tables)
	}
	if len(names) > 50 {
		return nil, errors.New("describe takes at most 50 tables at once")
	}
	rows := make([][]any, 0, len(names))
	for _, t := range names {
		v, err := s.describe(ctx, all, t)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", t, err)
		}
		m, _ := v.(map[string]any)
		data, _ := m["rows"].([][]any)
		cols := make([]string, 0, len(data))
		for _, r := range data {
			if len(r) >= 2 {
				cols = append(cols, fmt.Sprint(r[0])+" "+shortType(fmt.Sprint(r[1])))
			}
		}
		rows = append(rows, []any{t, strings.Join(cols, ", ")})
	}
	return map[string]any{"columns": []string{"table", "columns"}, "rows": rows, "row_count": len(rows), "truncated": false}, nil
}

func (s *Server) describe(ctx context.Context, all []config.Entry, table string) (any, error) {
	if src, c, t, ok, err := remoteTable(all, table); ok {
		if err != nil {
			return nil, err
		}
		c.Close()
		return s.remoteRows(ctx, src, c.ColumnsSQL(t), false, 10000)
	}
	e, ref, err := s.target(ctx, all, table)
	if err != nil {
		return nil, err
	}
	defer e.Close()
	return s.rows(ctx, e, fmt.Sprintf("SELECT column_name, column_type, \"null\" AS nullable FROM (DESCRIBE %s)", ref), 10000)
}

func (s *Server) peek(ctx context.Context, all []config.Entry, table string, n int) (any, error) {
	if src, c, t, ok, err := remoteTable(all, table); ok {
		if err != nil {
			return nil, err
		}
		c.Close()
		return s.remoteRows(ctx, src, remote.PeekSQL(t, n), false, n)
	}
	e, ref, err := s.target(ctx, all, table)
	if err != nil {
		return nil, err
	}
	defer e.Close()
	src, _ := find(all, strings.Split(table, ".")[0])
	return s.rows(ctx, e, fmt.Sprintf("SELECT * FROM %s LIMIT %d", ref, n), n, src)
}

func (s *Server) query(ctx context.Context, all []config.Entry, q, source string, n int) (any, error) {
	if strings.TrimSpace(q) == "" {
		return nil, errors.New("sql is empty")
	}
	if source != "" {
		src, err := find(all, source)
		if err != nil {
			return nil, err
		}
		if config.IsRemote(src.Kind) {
			return s.remoteRows(ctx, src, q, true, n)
		}
		v, err := s.query(ctx, all, q, "", n)
		if err != nil && strings.Contains(err.Error(), "does not exist") {
			err = fmt.Errorf("%w\n%s is a local source: leave source out and name tables %s.<schema>.<table>", err, src.Name, src.Name)
		}
		return v, err
	}
	refs := engine.Referenced(q, all)
	if len(refs) == 0 {
		refs = engine.SoleSQLite(all) // SQL pasted from the app's code names its tables bare
	}
	for _, r := range refs {
		if config.IsRemote(r.Kind) {
			return nil, fmt.Errorf("%s is a %s source: pass source=%q and write %s SQL with schema.table names (no %s. prefix)", r.Name, r.Kind, r.Name, r.Kind, r.Name)
		}
	}
	// SQL on one SQLite source runs in SQLite itself first; DuckDB only parses it there,
	// so the source is attached to DuckDB only if SQLite refuses the query.
	ran, liteErr := false, error(nil)
	if len(refs) == 1 && refs[0].Kind == config.KindSQLite {
		v, r, err := s.sqlite(ctx, q, n, refs)
		if r && err == nil {
			return v, nil
		}
		if !r && err != nil {
			return nil, err
		}
		ran, liteErr = r, err
	}
	e, err := s.open(ctx, refs)
	if err != nil {
		return nil, withSQLite(err, ran, liteErr)
	}
	defer e.Close()
	if err := guard.Local(ctx, e.TablesIn, q, refs); err != nil {
		return nil, withSQLite(err, ran, liteErr)
	}
	if err := e.CheckSelect(ctx, q); err != nil {
		return nil, withSQLite(err, ran, liteErr)
	}
	v, err := s.rows(ctx, e, q, n, refs...)
	return v, withSQLite(err, ran, liteErr)
}

// sqlite checks q against the policy with DuckDB's parser and runs it in SQLite. ran is
// false when the query does not qualify; a policy refusal comes back with ran false too.
func (s *Server) sqlite(ctx context.Context, q string, n int, refs []config.Entry) (any, bool, error) {
	e, err := s.open(ctx, nil)
	if err != nil {
		return nil, false, err
	}
	defer e.Close()
	parsed := true
	if err := guard.LocalMask(ctx, e.TablesInSQLite, q, refs); err != nil {
		if !errors.Is(err, guard.ErrUnreadable) {
			return nil, false, err
		}
		parsed = false // SQLite's authorizer applies the policy, masked columns unread
	}
	rows, done, ran, err := e.SQLite(ctx, refs, q, guard.SQLitePolicy(refs[0], parsed))
	if !ran || err != nil {
		return nil, ran, err
	}
	defer done()
	v, err := s.collect(rows, n, refs...)
	return v, true, err
}

// withSQLite gives SQLite's own error first, then DuckDB's, when a query ran in both and failed in both:
// the SQLite one is usually the one to fix for SQL copied from a SQLite code base.
func withSQLite(err error, ran bool, liteErr error) error {
	if err == nil || !ran || liteErr == nil {
		return err
	}
	return fmt.Errorf("as SQLite SQL: %v\nas DuckDB SQL: %w", liteErr, err)
}

func argString(args map[string]any, k string) string {
	if v, ok := args[k].(string); ok {
		return strings.TrimSpace(v)
	}
	return ""
}

func argBool(args map[string]any, k string) bool {
	v, _ := args[k].(bool)
	return v
}

func argInt(args map[string]any, k string, d int) int {
	switch v := args[k].(type) {
	case float64:
		return int(v)
	case int:
		return v
	}
	return d
}

func clamp(v, lo, hi int) int { return max(lo, min(v, hi)) }

// trail starts the audit entry of one tool call; list_sources reads no data and is not recorded.
func (s *Server) trail(sess *clientSession, name string, args map[string]any, all []config.Entry) audit.Entry {
	e := audit.Entry{Surface: sess.surface, Client: sess.client, Command: name}
	if sess.id != nil {
		e.User = sess.id.Subject
	}
	switch name {
	case "list_tables":
		e.Sources = []string{argString(args, "source")}
		e.Target = strings.Trim(argString(args, "source")+"."+argString(args, "schema"), ".")
	case "describe", "peek":
		t := argString(args, "table")
		e.Target = t
		e.Sources = []string{strings.SplitN(t, ".", 2)[0]}
	case "query":
		e.SQL = argString(args, "sql")
		if src := argString(args, "source"); src != "" {
			e.Sources = []string{src}
		} else {
			refs := engine.Referenced(e.SQL, all)
			if len(refs) == 0 {
				refs = engine.SoleSQLite(all)
			}
			for _, r := range refs {
				e.Sources = append(e.Sources, r.Name)
			}
		}
	default:
		e.Command = ""
	}
	return e
}
