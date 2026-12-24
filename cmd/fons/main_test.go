package main

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// fons runs the CLI in-process with its own empty config home.
type fons struct {
	t   *testing.T
	dir string
}

func newFons(t *testing.T) *fons {
	t.Helper()
	home := t.TempDir()
	t.Setenv("FONS_HOME", home)
	t.Setenv("FONS_AUDIT", filepath.Join(home, "audit.jsonl"))
	t.Setenv("FONS_AUDIT_SQL", "")
	dir := t.TempDir()
	t.Chdir(dir)
	return &fons{t: t, dir: dir}
}

func (f *fons) run(args ...string) (int, string, string) {
	var out, errb bytes.Buffer
	code := run(args, &out, &errb)
	return code, out.String(), errb.String()
}

func (f *fons) ok(args ...string) string {
	f.t.Helper()
	code, out, errs := f.run(args...)
	if code != 0 {
		f.t.Fatalf("fons %s: exit %d\n%s%s", strings.Join(args, " "), code, out, errs)
	}
	return out
}

func (f *fons) write(name, body string) {
	f.t.Helper()
	if err := os.WriteFile(filepath.Join(f.dir, name), []byte(body), 0o600); err != nil {
		f.t.Fatal(err)
	}
}

func TestAddQueryJoinAcrossFiles(t *testing.T) {
	f := newFons(t)
	f.write("users.csv", "id,email,plan\n1,a@x.com,pro\n2,b@y.com,free\n")
	f.write("orders.jsonl", "{\"user_id\":1,\"amount\":10.5}\n{\"user_id\":1,\"amount\":4}\n{\"user_id\":2,\"amount\":1}\n")
	f.ok("add", "users", "./users.csv")
	f.ok("add", "orders", "./orders.jsonl")

	out := f.ok("sql", "--format", "csv", "select u.plan, sum(o.amount) as total from users u join orders o on o.user_id = u.id group by 1 order by 1")
	if out != "plan,total\nfree,1\npro,14.5\n" {
		t.Fatalf("got %q", out)
	}

	ls := f.ok("ls")
	if !strings.Contains(ls, "users") || !strings.Contains(ls, "orders") {
		t.Fatal(ls)
	}
	if !strings.Contains(f.ok("test", "users"), "ok  users") {
		t.Fatal("test")
	}
}

func TestSensitiveColumnsMaskedByDefault(t *testing.T) {
	f := newFons(t)
	f.write("users.csv", "id,email,plan\n1,a@x.com,pro\n")
	f.ok("add", "users", "users.csv")
	code, out, errs := f.run("peek", "users")
	if code != 0 || strings.Contains(out, "a@x.com") || !strings.Contains(errs, "masked: email") {
		t.Fatalf("peek leaked or failed: %d %q %q", code, out, errs)
	}
	if !strings.Contains(f.ok("peek", "users", "--no-mask"), "a@x.com") {
		t.Fatal("--no-mask must show the value")
	}
	if out := f.ok("sql", "--format", "json", "select * from users"); out != "{\"id\":1,\"email\":\"•••\",\"plan\":\"pro\"}\n" {
		t.Fatalf("json keeps column order and masks: %q", out)
	}
}

func TestMaxRowsStopsPrinting(t *testing.T) {
	f := newFons(t)
	code, out, errs := f.run("sql", "--max-rows", "3", "--format", "csv", "select * from range(10)")
	if code != 0 || strings.Count(out, "\n") != 4 || !strings.Contains(errs, "stopped at 3 rows") {
		t.Fatalf("%d %q %q", code, out, errs)
	}
}

func TestPullWritesWholeResult(t *testing.T) {
	f := newFons(t)
	f.ok("pull", "select * from range(5000)", "-o", "out.parquet")
	if out := f.ok("sql", "--format", "csv", "select count(*) as n from 'out.parquet'"); out != "n\n5000\n" {
		t.Fatal(out)
	}
	if _, err := os.Stat("out.parquet.fons-tmp"); !os.IsNotExist(err) {
		t.Fatal("temp file left behind")
	}
}

func TestPasswordInURLIsRefused(t *testing.T) {
	f := newFons(t)
	code, _, errs := f.run("add", "shop", "postgres://app:hunter2@db/shop")
	if code != exitError || !strings.Contains(errs, "${VAR}") {
		t.Fatalf("%d %q", code, errs)
	}
	f.ok("add", "shop", "postgres://app:${SHOP_PW}@db/shop")
	home := os.Getenv("FONS_HOME")
	b, _ := os.ReadFile(filepath.Join(home, "sources.yaml"))
	if strings.Contains(string(b), "hunter2") || !strings.Contains(string(b), "${SHOP_PW}") {
		t.Fatal(string(b))
	}
}

func TestUnsetSecretIsAProblemNotACrash(t *testing.T) {
	f := newFons(t)
	f.ok("add", "shop", "postgres://app:${FONS_T_NOT_SET}@db/shop")
	code, _, errs := f.run("test", "shop")
	if code != exitProblem || !strings.Contains(errs, "FONS_T_NOT_SET is not set") {
		t.Fatalf("%d %q", code, errs)
	}
}

func TestQueryWithoutSourcesDoesNotConnect(t *testing.T) {
	f := newFons(t)
	// An unreachable database is registered but never named: the query must not try to reach it.
	f.ok("add", "far", "postgres://app@unreachable.invalid/shop")
	if out := f.ok("sql", "--format", "csv", "select 42 as answer"); out != "answer\n42\n" {
		t.Fatal(out)
	}
}

func TestProjectScope(t *testing.T) {
	f := newFons(t)
	f.write("a.csv", "x\n1\n")
	f.ok("add", "a", "a.csv", "--project")
	if _, err := os.Stat(filepath.Join(".fons", "sources.yaml")); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(f.ok("ls"), "project") {
		t.Fatal("scope")
	}
	f.ok("rm", "a", "--project")
}

func TestUnknownCommandExits2(t *testing.T) {
	f := newFons(t)
	if code, _, _ := f.run("frobnicate"); code != exitError {
		t.Fatal(code)
	}
}

func TestRemoteSources(t *testing.T) {
	f := newFons(t)
	f.ok("add", "wh", "redshift://me:${FONS_T_RS_PW}@cluster.example.com:5439/dev")
	f.ok("add", "lake", "trino://me@trino.example.com/hive/default")
	f.ok("add", "old", "presto+http://me@presto.example.com:8080/hive")
	ls := f.ok("ls")
	for _, want := range []string{"redshift", "trino", "presto"} {
		if !strings.Contains(ls, want) {
			t.Errorf("ls is missing %s:\n%s", want, ls)
		}
	}
	if code, _, errs := f.run("add", "bad", "redshift://me:plain@cl/dev"); code != 2 || !strings.Contains(errs, "${VAR}") {
		t.Errorf("inline password: exit %d %s", code, errs)
	}
	// A DuckDB query that names a remote source says how to run it there instead.
	if code, _, errs := f.run("sql", "select * from wh.public.orders"); code != 2 || !strings.Contains(errs, "--on wh") {
		t.Errorf("remote reference: exit %d %s", code, errs)
	}
	// Writes are refused before any connection is made.
	if code, _, errs := f.run("sql", "--on", "lake", "drop table x"); code != 2 || !strings.Contains(errs, "read-only") {
		t.Errorf("write: exit %d %s", code, errs)
	}
	// --on a local source just runs in DuckDB.
	f.write("n.csv", "n\n1\n2\n")
	f.ok("add", "nums", "./n.csv")
	if out := f.ok("sql", "--on", "nums", "--format", "csv", "select sum(n) s from nums"); out != "s\n3\n" {
		t.Errorf("local --on: %q", out)
	}
}

func TestAddFolderReadsItsFiles(t *testing.T) {
	f := newFons(t)
	if err := os.MkdirAll(filepath.Join(f.dir, "data"), 0o755); err != nil {
		t.Fatal(err)
	}
	f.write("data/a.csv", "id,plan\n1,pro\n")
	f.write("data/b.csv", "id,plan\n2,free\n")
	f.write("data/notes.md", "not data\n")
	out := f.ok("add", "csvsrc", "./data")
	if !strings.Contains(out, "*.csv") {
		t.Fatalf("folder not turned into a CSV glob: %q", out)
	}
	if got := f.ok("sql", "--format", "csv", "select count(*) as n from csvsrc"); got != "n\n2\n" {
		t.Fatalf("got %q", got)
	}
}

func TestPostgresURLToRedshiftIsSavedAsRedshift(t *testing.T) {
	f := newFons(t)
	out := f.ok("add", "rs", "postgres://me:${RS_PW}@cl.abc.ap-northeast-2.redshift.amazonaws.com:5439/dev")
	if !strings.Contains(out, "(redshift)") || !strings.Contains(out, "redshift://") {
		t.Fatalf("%q", out)
	}
	b, _ := os.ReadFile(filepath.Join(os.Getenv("FONS_HOME"), "sources.yaml"))
	if !strings.Contains(string(b), "redshift://me:${RS_PW}@cl.abc") {
		t.Fatal(string(b))
	}
	if out := f.ok("add", "pg", "postgres://me:${RS_PW}@cl.abc.ap-northeast-2.redshift.amazonaws.com:5439/dev", "--kind", "postgres"); !strings.Contains(out, "(postgres)") {
		t.Fatalf("--kind postgres must win: %q", out)
	}
}

func TestPolicyAndLog(t *testing.T) {
	f := newFons(t)
	f.write("users.csv", "id,email,note\n1,a@x.com,vip\n2,b@y.com,n\n3,c@z.com,n\n")
	f.ok("add", "users", "./users.csv")
	path := filepath.Join(os.Getenv("FONS_HOME"), "sources.yaml")
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	yaml := strings.Replace(string(b), "kind: files", "kind: files\n        policy:\n            mask: [note]\n            max_rows: 2", 1)
	if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	out := f.ok("sql", "--format", "csv", "--no-mask", "--max-rows", "0", "select id, note from users order by id")
	if out != "id,note\n1,•••\n2,•••\n" {
		t.Fatalf("got %q", out)
	}
	if code, _, errs := f.run("sql", "select id from users where note = 'vip'"); code != 2 || !strings.Contains(errs, "masked") {
		t.Fatalf("filter on masked column: %d %s", code, errs)
	}
	if code, _, errs := f.run("pull", "select * from users", "-o", "x.csv"); code != 2 || !strings.Contains(errs, "EXCLUDE (note)") || !strings.Contains(errs, "policy of source users") {
		t.Fatalf("pull of a masked column: %d %s", code, errs)
	}
	f.ok("pull", "select * exclude (note) from users", "-o", "x.csv")

	log := f.ok("log")
	for _, want := range []string{"sql", "pull", "refused", "ok", "users"} {
		if !strings.Contains(log, want) {
			t.Errorf("log lacks %q:\n%s", want, log)
		}
	}
	refused := f.ok("log", "--refused", "--json")
	if n := strings.Count(refused, "\n"); n != 2 {
		t.Errorf("%d refused entries, want 2:\n%s", n, refused)
	}
	if code, _, _ := f.run("sql", "select 1", "--no-such-flag"); code == 0 {
		t.Error("bad flag")
	}
	if got := f.ok("log", "--since", "1h", "-n", "1", "--json"); strings.Count(got, "\n") != 1 || !strings.Contains(got, `"command":"pull"`) {
		t.Errorf("last entry: %s", got)
	}
}

// A write on a local file source fails while DuckDB binds it ("f is not an table"), before
// fons sees the statement type. It must still be refused and recorded as refused, not error.
func TestWriteOnFileSourceIsRefused(t *testing.T) {
	f := newFons(t)
	f.write("orders.csv", "id,amt\n1,10\n")
	f.ok("add", "orders", "./orders.csv")
	writes := []string{
		"INSERT INTO orders VALUES (2, 20)",
		"UPDATE orders SET amt = 0",
		"DELETE FROM orders",
		"insert into nosuch.table values (1)",
	}
	for _, q := range writes {
		code, _, errs := f.run("sql", q)
		if code != 2 || !strings.Contains(errs, "only a single SELECT") {
			t.Errorf("%s: %d %s", q, code, errs)
		}
	}
	// A typo in a SELECT stays an error.
	if code, _, errs := f.run("sql", "select * from nosuch"); code == 0 || strings.Contains(errs, "only a single SELECT") {
		t.Errorf("select typo: %d %s", code, errs)
	}
	refused := f.ok("log", "--refused", "--json")
	if n := strings.Count(refused, "\n"); n != len(writes) {
		t.Errorf("%d refused entries, want %d:\n%s", n, len(writes), refused)
	}
	if got := f.ok("log", "-n", "1", "--json"); !strings.Contains(got, `"outcome":"error"`) {
		t.Errorf("select typo not recorded as error: %s", got)
	}
}

func TestCatalog(t *testing.T) {
	f := newFons(t)
	f.write("events.csv", "id\n1\n")
	f.ok("add", "events", "./events.csv")
	db := filepath.Join(f.dir, "wh.duckdb")
	conn, err := sql.Open("duckdb", db)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{"CREATE SCHEMA sales", "CREATE TABLE sales.orders (id INT)", "CREATE SCHEMA hr",
		"CREATE TABLE hr.salaries (id INT)", "CREATE VIEW sales.recent AS SELECT * FROM sales.orders"} {
		if _, err := conn.Exec(s); err != nil {
			t.Fatal(err)
		}
	}
	conn.Close()
	f.ok("add", "wh", db)
	path := filepath.Join(os.Getenv("FONS_HOME"), "sources.yaml")
	b, _ := os.ReadFile(path)
	yaml := strings.Replace(string(b), "kind: duckdb", "kind: duckdb\n        policy:\n            deny: [hr.*]", 1)
	if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	var doc catalogDoc
	if err := json.Unmarshal([]byte(f.ok("catalog", "--json")), &doc); err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, s := range doc.Sources {
		got[s.Name] = s.Schema + "|" + strings.Join(s.Tables, ",")
	}
	if got["events"] != "|events" || got["wh"] != "main|sales.orders,sales.recent" {
		t.Errorf("catalog: %v", got)
	}
	if err := json.Unmarshal([]byte(f.ok("catalog", "wh", "--schema", "hr", "--json")), &doc); err != nil || len(doc.Sources[0].Tables) != 0 {
		t.Errorf("schema filter with a denied schema: %+v %v", doc, err)
	}
	if err := json.Unmarshal([]byte(f.ok("catalog", "wh", "--schema", "sales", "--json")), &doc); err != nil || len(doc.Sources[0].Tables) != 2 {
		t.Errorf("schema filter with a denied schema: %+v %v", doc, err)
	}
	if code, _, _ := f.run("catalog", "nope"); code != 2 {
		t.Error("unknown source")
	}
	// fons tables lists what catalog and list_tables list: not the denied tables.
	if out := f.ok("tables", "wh"); strings.Contains(out, "hr.salaries") || !strings.Contains(out, "sales.orders") {
		t.Errorf("tables shows a denied table:\n%s", out)
	}
	// SHOW <table> describes it: a denied table's columns stay hidden.
	if code, out, errs := f.run("sql", "show wh.hr.salaries"); code == 0 || !strings.Contains(errs, "policy of source wh") {
		t.Errorf("SHOW of a denied table: exit %d %s%s", code, out, errs)
	}
}

func TestSQLAndPullRunOneSelectOnly(t *testing.T) {
	f := newFons(t)
	f.write("a.csv", "x\n1\n2\n")
	f.ok("add", "a", "a.csv")
	for _, q := range []string{
		"select 1; select 2",
		"create table t as select 1",
		"copy (select 1) to 'out.csv'",
		"attach 'other.duckdb'",
		"install httpfs",
	} {
		if code, _, _ := f.run("sql", q); code == 0 {
			t.Errorf("fons sql %q ran", q)
		}
	}
	if code, _, _ := f.run("pull", "select * from a) to 'evil.csv'; copy (select 1", "-o", "out.csv"); code == 0 {
		t.Error("pull ran a second statement")
	}
	if _, err := os.Stat("evil.csv"); err == nil {
		t.Error("pull wrote evil.csv")
	}
	if out := f.ok("sql", "select sum(x) s from a"); !strings.Contains(out, "3") {
		t.Error(out)
	}
	f.ok("sql", "select * from 'a.csv'") // a plain file path still reads
	f.ok("pull", "a", "-o", "a.parquet")
}

func TestProjectSecretsNeedTrustCLI(t *testing.T) {
	f := newFons(t)
	t.Setenv("FONS_T_PW", "hunter22")
	if err := os.MkdirAll(".fons", 0o700); err != nil {
		t.Fatal(err)
	}
	f.write(".fons/sources.yaml", "version: 1\nsources:\n  wh: {kind: postgres, url: 'postgres://me:${FONS_T_PW}@127.0.0.1:1/x'}\n")
	code, _, errs := f.run("test", "wh")
	if code == 0 || !strings.Contains(errs, "fons trust") {
		t.Fatalf("untrusted: %d %s", code, errs)
	}
	out := f.ok("trust")
	if !strings.Contains(out, "postgres://127.0.0.1:1") {
		t.Errorf("trust should show where secrets go: %s", out)
	}
	if _, _, errs := f.run("test", "wh"); strings.Contains(errs, "fons trust") {
		t.Errorf("still untrusted after fons trust: %s", errs)
	}
	f.ok("trust", "--revoke")
	// fons add --project with ${VAR} trusts the file it wrote itself.
	f.write(".fons/sources.yaml", "version: 1\nsources: {}\n")
	f.ok("add", "pg", "postgres://me:${FONS_T_PW}@127.0.0.1:1/x", "--project")
	if _, _, errs := f.run("test", "pg"); strings.Contains(errs, "fons trust") {
		t.Errorf("own entry not trusted: %s", errs)
	}
}

// A SQLite source: catalog lists every table even when a view uses SQLite-only functions,
// and fons sql runs D1 SQL in SQLite itself under the policy.
func TestSQLiteSource(t *testing.T) {
	f := newFons(t)
	path := filepath.Join(f.dir, "app.sqlite")
	conn, err := sql.Open("sqlite3", path)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{
		"CREATE TABLE users (id INTEGER, provider_id TEXT, created_at TEXT)",
		"INSERT INTO users VALUES (1, 'kakao-1', '2026-01-01'), (2, 'naver-2', '2026-01-08')",
		"CREATE TABLE push_tokens (user_id INTEGER, token TEXT)",
		"INSERT INTO push_tokens VALUES (1, 'tok-secret')",
		"CREATE VIEW weekly AS SELECT date(created_at, 'weekday 0', '-6 days') AS week, count(*) AS n FROM users GROUP BY 1",
	} {
		if _, err := conn.Exec(s); err != nil {
			t.Fatal(err)
		}
	}
	conn.Close()
	f.ok("add", "app", path)
	cfg := filepath.Join(os.Getenv("FONS_HOME"), "sources.yaml")
	b, _ := os.ReadFile(cfg)
	yaml := strings.Replace(string(b), "kind: sqlite", "kind: sqlite\n        policy:\n            deny: [push_tokens]\n            mask: [provider_id]", 1)
	if err := os.WriteFile(cfg, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	var doc catalogDoc
	if err := json.Unmarshal([]byte(f.ok("catalog", "app", "--json")), &doc); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(doc.Sources[0].Tables, ","); got != "main.users,main.weekly" || doc.Sources[0].Error != "" {
		t.Errorf("catalog: %q %q", got, doc.Sources[0].Error)
	}
	if out := f.ok("sql", "select week, n from app.main.weekly order by 1", "--format", "csv"); !strings.Contains(out, "2025-12-29,1") || !strings.Contains(out, "2026-01-05,1") {
		t.Errorf("view: %s", out)
	}
	if out := f.ok("sql", "select 7/2 as x from app.main.users limit 1", "--format", "csv"); !strings.Contains(out, "\n3\n") {
		t.Errorf("SQLite division: %q", out)
	}
	// the only local source: SQL pasted from the app's code, with bare names
	if out := f.ok("sql", "select count(*) as n from users where created_at >= date('2026-01-08', '-1 days')", "--format", "csv"); !strings.Contains(out, "\n1\n") {
		t.Errorf("bare names: %q", out)
	}
	if code, _, errs := f.run("sql", "select count(*) from app.users where created_at >= DATE '2026-01-01' - INTERVAL 7 DAY and created_at < date('now')"); code == 0 || !strings.HasPrefix(strings.TrimPrefix(errs, "fons: "), "as SQLite SQL:") {
		t.Errorf("both errors, SQLite's first: %d %s", code, errs)
	}
	for _, q := range []string{
		"select token from push_tokens",
		"select token from app.push_tokens",
		"select count(*) from app.users where exists (select 1 from push_tokens) limit 0, 1",
		"select provider_id from app.users limit 0, 1",
		"select id from app.users; delete from app.users",
	} {
		if code, out, _ := f.run("sql", q); code == 0 || strings.Contains(out, "tok-secret") || strings.Contains(out, "kakao") {
			t.Errorf("%s: exit %d %s", q, code, out)
		}
	}
}

func TestFirstProjectQuery(t *testing.T) {
	f := newFons(t)
	f.write("plans.csv", "id,plan\n1,free\n2,paid\n3,free\n")
	f.ok("add", "demo_plans", "./plans.csv", "--project")
	query := "select plan, count(*) as users from demo_plans group by plan order by plan"
	if got := f.ok("sql", query, "--format", "csv"); strings.TrimSpace(got) != "plan,users\nfree,2\npaid,1" {
		t.Fatalf("unexpected sample result: %q", got)
	}
}
