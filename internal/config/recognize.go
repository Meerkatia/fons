package config

import (
	"errors"
	"fmt"
	"net/url"
	"path"
	"regexp"
	"strings"
)

// Recognized is what fons made of a location given to `fons add`.
type Recognized struct {
	Kind string
	URL  string // the location to save; may be rewritten (jdbc:, postgres:// for Redshift, ...)
	Note string // one line telling the user what was changed, or ""
}

// Recognize works out the kind of a location from its scheme, host and port, and turns
// what people usually paste (JDBC URLs from DBeaver or DataGrip, a Snowflake web address, a
// postgres:// URL that points at Redshift) into the URL fons expects. It never connects.
// Engines fons cannot reach yet get an error that says so and what to use instead.
func Recognize(loc string) (Recognized, error) {
	orig := loc
	jdbc := false
	if len(loc) > 5 && strings.EqualFold(loc[:5], "jdbc:") {
		loc, jdbc = loc[5:], true
	}
	if !strings.Contains(loc, "://") {
		k, err := DetectKind(loc)
		return Recognized{Kind: k, URL: loc}, err
	}
	u, restore, err := parseKeepVars(loc)
	if err != nil {
		k, derr := DetectKind(loc)
		return Recognized{Kind: k, URL: loc}, derr
	}
	scheme := strings.ToLower(u.Scheme)
	host := strings.ToLower(u.Hostname())
	port := u.Port()
	q := lowerQuery(u.Query())
	from := "the URL"
	if jdbc {
		from = "the JDBC URL"
	}
	done := func(kind string, out *url.URL, note string) (Recognized, error) {
		s := loc
		if out != nil {
			s = restore(out.String())
		}
		if note == "" && (jdbc || s != orig) {
			note = fmt.Sprintf("read %s as %s: %s", from, kind, s)
		}
		return Recognized{Kind: kind, URL: s, Note: note}, nil
	}

	switch {
	// Engines fons does not speak (yet): say so, with the way that works today.
	case scheme == "hive2" || scheme == "hive" || (port == "10000" || port == "10001") && !knownScheme(scheme):
		return Recognized{}, errors.New("HiveServer2 is not spoken directly; reach Hive through Trino or Presto, for example trino://me:${TRINO_PASSWORD}@trino.example.com/hive/default")
	case scheme == "clickhouse" || scheme == "clickhouses" || scheme == "ch" || strings.Contains(host, "clickhouse") || port == "8123" || port == "9440":
		return Recognized{}, errors.New("ClickHouse is not supported yet; export to Parquet or CSV and add the files, or reach it through Trino's clickhouse catalog")
	case scheme == "bigquery" || strings.Contains(host, "bigquery") || strings.HasSuffix(host, ".googleapis.com"):
		return Recognized{}, errors.New("BigQuery is not supported yet (planned); for now reach it through Trino's bigquery catalog, or export to Parquet")
	case scheme == "databricks" || isDatabricksHost(host):
		return Recognized{}, fmt.Errorf("Databricks is reached over Spark Connect: fons add <name> 'spark://%s:443/<database>?use_ssl=true&token=${DATABRICKS_TOKEN}&x-databricks-cluster-id=<cluster-id>' (serverless: x-databricks-session-id=<any UUID, e.g. from uuidgen> in place of the cluster id)", orDefault(host, "<workspace-host>"))
	case scheme == "sqlserver" || scheme == "mssql" || port == "1433":
		return Recognized{}, errors.New("SQL Server is not supported yet")
	case scheme == "oracle" || port == "1521":
		return Recognized{}, errors.New("Oracle is not supported yet")

	case strings.HasSuffix(host, ".snowflakecomputing.com") && (scheme == "snowflake" || scheme == "https" || scheme == "http"):
		out := snowflakeURL(u, host, q)
		r, _ := done(KindSnowflake, out, "")
		if _, ok := out.User.Password(); !ok {
			r.Note += " (add :${SNOWFLAKE_PASSWORD} after the user, or authenticator=externalbrowser)"
		}
		return r, nil
	case scheme == KindSnowflake:
		return done(KindSnowflake, nil, "")

	case scheme == "postgres" || scheme == "postgresql" || scheme == "redshift":
		if scheme == "redshift" || LooksLikeRedshift(restore(u.String())) {
			out := *u
			out.Scheme = "redshift"
			r, _ := done(KindRedshift, &out, "")
			if scheme != "redshift" {
				r.Note = "this is Redshift: saved as redshift://, so queries run inside Redshift (--kind postgres keeps the Postgres attach)"
			}
			return r, nil
		}
		if port == "3306" {
			r, _ := done(KindPostgres, nil, "")
			r.Note = "port 3306 is MySQL's; if this is MySQL, use mysql:// instead"
			return r, nil
		}
		out := *u
		out.Scheme = "postgres"
		return done(KindPostgres, &out, "")
	case scheme == "mysql" || scheme == "mariadb":
		out := *u
		out.Scheme = "mysql"
		return done(KindMySQL, &out, "")

	case scheme == "trino" || scheme == "presto":
		if !jdbc {
			return done(scheme, nil, "")
		}
		return done(scheme, jdbcTrino(u, scheme, q), "")
	case scheme == "trino+http" || scheme == "presto+http":
		return done(strings.TrimSuffix(scheme, "+http"), nil, "")
	case (scheme == "https" || scheme == "http") && path.Ext(u.Path) == "" && (strings.Contains(host, "trino") || strings.Contains(host, "presto")):
		kind := KindTrino
		if !strings.Contains(host, "trino") {
			kind = KindPresto
		}
		out := *u
		out.Scheme = kind
		if scheme == "http" {
			out.Scheme += "+http"
		}
		r, _ := done(kind, &out, "")
		if u.User == nil {
			r.Note += fmt.Sprintf(" (add your user before the host: %s://me@%s...)", out.Scheme, u.Host)
		}
		return r, nil

	case scheme == "spark" || scheme == "sc":
		return done(KindSpark, nil, "")
	}

	k, err := DetectKind(loc)
	if err != nil {
		if hint := portHint(port); hint != "" {
			return Recognized{}, fmt.Errorf("%v; port %s is usually %s", err, port, hint)
		}
		return Recognized{}, err
	}
	return Recognized{Kind: k, URL: loc}, nil
}

var varRe = regexp.MustCompile(`\$\{[A-Za-z_][A-Za-z0-9_]*\}`)

// parseKeepVars parses a URL that may hold ${VAR} placeholders (which do not parse as
// userinfo), and returns a function that puts them back into a URL string.
func parseKeepVars(loc string) (*url.URL, func(string) string, error) {
	var vars []string
	masked := varRe.ReplaceAllStringFunc(loc, func(v string) string {
		vars = append(vars, v)
		return fmt.Sprintf("fonsvar%dx", len(vars)-1)
	})
	u, err := url.Parse(masked)
	restore := func(s string) string {
		for i, v := range vars {
			s = strings.ReplaceAll(s, fmt.Sprintf("fonsvar%dx", i), v)
		}
		return s
	}
	return u, restore, err
}

func lowerQuery(q url.Values) map[string]string {
	m := map[string]string{}
	for k, v := range q {
		if len(v) > 0 {
			m[strings.ToLower(k)] = v[0]
		}
	}
	return m
}

func knownScheme(s string) bool {
	switch s {
	case "postgres", "postgresql", "redshift", "mysql", "mariadb", "trino", "presto", "trino+http", "presto+http", "snowflake", "spark", "sc", "kafka", "kafka+plaintext", "http", "https", "s3", "gs", "gcs", "az", "abfss":
		return true
	}
	return false
}

func isDatabricksHost(h string) bool {
	return strings.HasSuffix(h, ".cloud.databricks.com") || strings.HasSuffix(h, ".azuredatabricks.net") || strings.HasSuffix(h, ".gcp.databricks.com")
}

func orDefault(s, d string) string {
	if s == "" {
		return d
	}
	return s
}

// snowflakeURL turns https://acct.snowflakecomputing.com/?db=..&warehouse=.. (JDBC style)
// into snowflake://user@acct/db/schema?warehouse=..&role=..
func snowflakeURL(u *url.URL, host string, q map[string]string) *url.URL {
	out := &url.URL{Scheme: "snowflake", Host: strings.TrimSuffix(host, ".snowflakecomputing.com"), User: u.User}
	if out.User == nil && q["user"] != "" {
		out.User = url.User(q["user"])
	}
	db, schema := q["db"], q["schema"]
	if p := strings.Trim(u.Path, "/"); p != "" && db == "" {
		parts := strings.SplitN(p, "/", 2)
		db = parts[0]
		if len(parts) > 1 {
			schema = parts[1]
		}
	}
	if db != "" {
		out.Path = "/" + db
		if schema != "" {
			out.Path += "/" + schema
		}
	}
	keep := url.Values{}
	for k, v := range u.Query() {
		switch strings.ToLower(k) {
		case "db", "schema", "user", "ssl", "password":
			continue
		}
		keep[strings.ToLower(k)] = v
	}
	out.RawQuery = keep.Encode()
	return out
}

// jdbcTrino turns jdbc:trino://host:8080/catalog/schema?user=me&SSL=true into fons' form:
// the user goes before the host, and without SSL=true the scheme is trino+http.
func jdbcTrino(u *url.URL, scheme string, q map[string]string) *url.URL {
	out := *u
	if out.User == nil && q["user"] != "" {
		out.User = url.User(q["user"])
	}
	ssl := strings.EqualFold(q["ssl"], "true") || u.Port() == "443"
	if !ssl {
		out.Scheme = scheme + "+http"
	}
	keep := url.Values{}
	for k, v := range u.Query() {
		switch strings.ToLower(k) {
		case "user", "ssl", "password":
			continue
		}
		keep[k] = v
	}
	out.RawQuery = keep.Encode()
	return &out
}

func portHint(port string) string {
	switch port {
	case "5439":
		return "Redshift (redshift://)"
	case "5432":
		return "Postgres (postgres://)"
	case "3306":
		return "MySQL (mysql://)"
	case "8080", "8443":
		return "Trino or Presto (trino:// or presto://)"
	case "15002":
		return "Spark Connect (spark://)"
	case "9092", "9093", "19092":
		return "Kafka or Redpanda (kafka://, or kafka+plaintext:// without TLS)"
	case "443":
		return "a Snowflake or Databricks web address"
	}
	return ""
}
