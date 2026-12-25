// Package config reads and writes sources.yaml, the file that names every source fons can use.
//
// The file holds locations and references to secrets, never the secrets themselves:
// a value written as ${VAR} is read from the environment each time a command runs.
package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"gopkg.in/yaml.v3"
)

// Version is the sources.yaml format version this build reads and writes.
const Version = 1

// Kinds fons knows how to connect to.
const (
	KindFiles    = "files"
	KindPostgres = "postgres"
	KindMySQL    = "mysql"
	KindSQLite   = "sqlite"
	KindDuckDB   = "duckdb"
	KindIceberg  = "iceberg" // Iceberg tables through a REST catalog (R2 Data Catalog, Polaris, ...), read in fons
	KindKafka    = "kafka"   // topics, offsets and consumer lag of a Kafka or Redpanda cluster, never messages

	// Remote kinds run each query inside the source, in its own SQL dialect.
	KindRedshift  = "redshift"
	KindTrino     = "trino"     // Trino, and Hive or Iceberg tables through its catalogs
	KindPresto    = "presto"    // PrestoDB, and Hive tables through its catalogs
	KindSnowflake = "snowflake" // Snowflake, through the fons-snowflake plugin
	KindSpark     = "spark"     // Spark (and Hive tables in its catalog), through Spark Connect
)

// Kinds lists every supported kind, for help text and validation.
var Kinds = []string{KindFiles, KindPostgres, KindMySQL, KindSQLite, KindDuckDB, KindIceberg, KindKafka, KindRedshift, KindTrino, KindPresto, KindSnowflake, KindSpark}

// IsRemote reports whether queries for this kind run inside the source rather than in fons.
func IsRemote(kind string) bool {
	return kind == KindRedshift || kind == KindTrino || kind == KindPresto || kind == KindSnowflake || kind == KindSpark
}

// Source is one named entry in sources.yaml.
type Source struct {
	Kind   string  `yaml:"kind"`
	URL    string  `yaml:"url"`
	Policy *Policy `yaml:"policy,omitempty"`
}

// File is the whole sources.yaml document.
type File struct {
	Version int               `yaml:"version"`
	Sources map[string]Source `yaml:"sources"`
}

// Scope says which sources.yaml a source came from.
type Scope string

const (
	Global  Scope = "global"
	Project Scope = "project"
)

// Entry is a source with its name and the file it was read from.
type Entry struct {
	Name  string
	Scope Scope
	Source
	// Untrusted marks a project source whose ${VAR} references may not be expanded:
	// the project file was not trusted with `fons trust`, and the source is not the
	// same as a global one.
	Untrusted bool
}

// GlobalPath is ~/.config/fons/sources.yaml, or $FONS_HOME/sources.yaml when set.
func GlobalPath() (string, error) {
	if home := os.Getenv("FONS_HOME"); home != "" {
		return filepath.Join(home, "sources.yaml"), nil
	}
	dir := os.Getenv("XDG_CONFIG_HOME")
	if dir == "" {
		h, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("cannot find the home directory: %w", err)
		}
		dir = filepath.Join(h, ".config")
	}
	return filepath.Join(dir, "fons", "sources.yaml"), nil
}

// ProjectPath is .fons/sources.yaml in the working directory.
func ProjectPath() string { return filepath.Join(".fons", "sources.yaml") }

// Read loads one sources.yaml. A missing file is an empty one.
func Read(path string) (*File, error) {
	f := &File{Version: Version, Sources: map[string]Source{}}
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return f, nil
	}
	if err != nil {
		return nil, err
	}
	if err := yaml.Unmarshal(b, f); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if f.Version != Version {
		return nil, fmt.Errorf("%s: version %d is not supported (this fons reads version %d)", path, f.Version, Version)
	}
	if f.Sources == nil {
		f.Sources = map[string]Source{}
	}
	for name, s := range f.Sources {
		if err := ValidateName(name); err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		// An unknown kind is not an error here: a newer tool may have added it. It is
		// reported when that source is used, so the other sources keep working.
		if s.Kind == "" {
			return nil, fmt.Errorf("%s: source %q has no kind", path, name)
		}
		if err := s.Policy.Validate(s.Kind); err != nil {
			return nil, fmt.Errorf("%s: source %q: %w", path, name, err)
		}
	}
	return f, nil
}

// Write saves a sources.yaml, creating its directory. The file is private to the user.
func Write(path string, f *File) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	f.Version = Version
	b, err := yaml.Marshal(f)
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// LoadAll merges the global and the project file. A project source wins over a global one of the same name.
func LoadAll() ([]Entry, error) {
	gp, err := GlobalPath()
	if err != nil {
		return nil, err
	}
	g, err := Read(gp)
	if err != nil {
		return nil, err
	}
	p, err := Read(ProjectPath())
	if err != nil {
		return nil, err
	}
	trusted := len(p.Sources) == 0 || IsTrusted(ProjectPath())
	byName := map[string]Entry{}
	for n, s := range g.Sources {
		byName[n] = Entry{Name: n, Scope: Global, Source: s}
	}
	for n, s := range p.Sources {
		// A project file sits in a repository anyone (or an agent) can write to, so it may
		// replace where a source points but never loosen the policy the person set globally.
		g, inGlobal := byName[n]
		if inGlobal && g.Policy != nil {
			s.Policy = Tighter(g.Policy, s.Policy)
		}
		same := inGlobal && g.URL == s.URL
		byName[n] = Entry{Name: n, Scope: Project, Source: s, Untrusted: !trusted && !same && UsesEnv(s.URL)}
	}
	out := make([]Entry, 0, len(byName))
	for _, e := range byName {
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// LoadGlobal returns only the sources of the global file, for a server that others reach:
// what it offers must not depend on the folder it was started in.
func LoadGlobal() ([]Entry, error) {
	gp, err := GlobalPath()
	if err != nil {
		return nil, err
	}
	g, err := Read(gp)
	if err != nil {
		return nil, err
	}
	out := make([]Entry, 0, len(g.Sources))
	for n, s := range g.Sources {
		out = append(out, Entry{Name: n, Scope: Global, Source: s})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// Find returns the named source from the merged files.
func Find(name string) (Entry, error) {
	all, err := LoadAll()
	if err != nil {
		return Entry{}, err
	}
	for _, e := range all {
		if e.Name == name {
			return e, nil
		}
	}
	return Entry{}, fmt.Errorf("no source named %q (see `fons ls`)", name)
}

var nameRe = regexp.MustCompile(`^[a-z][a-z0-9_]{0,62}$`)

// reserved names would shadow DuckDB's own catalogs.
var reserved = map[string]bool{"main": true, "memory": true, "system": true, "temp": true, "information_schema": true, "pg_catalog": true}

// ValidateName accepts lower-case SQL identifiers, so a source name can be used unquoted in a query.
func ValidateName(name string) error {
	if !nameRe.MatchString(name) {
		return fmt.Errorf("source name %q must start with a letter and use only a-z, 0-9 and _", name)
	}
	if reserved[name] {
		return fmt.Errorf("source name %q is reserved by DuckDB", name)
	}
	return nil
}

// KnownKind reports whether this build can use a kind.
func KnownKind(k string) bool {
	for _, x := range Kinds {
		if x == k {
			return true
		}
	}
	return false
}

// DetectKind guesses the kind from a location. It never connects.
func DetectKind(loc string) (string, error) {
	l := strings.ToLower(loc)
	switch {
	case strings.HasPrefix(l, "postgres://"), strings.HasPrefix(l, "postgresql://"):
		if LooksLikeRedshift(loc) {
			return KindRedshift, nil
		}
		return KindPostgres, nil
	case strings.HasPrefix(l, "mysql://"):
		return KindMySQL, nil
	case strings.HasPrefix(l, "iceberg://"), strings.HasPrefix(l, "iceberg+http://"):
		return KindIceberg, nil
	case strings.HasPrefix(l, "kafka://"), strings.HasPrefix(l, "kafka+plaintext://"):
		return KindKafka, nil
	case strings.HasPrefix(l, "redshift://"):
		return KindRedshift, nil
	case strings.HasPrefix(l, "trino://"), strings.HasPrefix(l, "trino+http://"):
		return KindTrino, nil
	case strings.HasPrefix(l, "presto://"), strings.HasPrefix(l, "presto+http://"):
		return KindPresto, nil
	case strings.HasPrefix(l, "snowflake://"):
		return KindSnowflake, nil
	case strings.HasPrefix(l, "spark://"), strings.HasPrefix(l, "sc://"):
		return KindSpark, nil
	case strings.HasPrefix(l, "sqlite:"):
		return KindSQLite, nil
	case strings.HasSuffix(l, ".sqlite"), strings.HasSuffix(l, ".sqlite3"), strings.HasSuffix(l, ".db"):
		return KindSQLite, nil
	case strings.HasSuffix(l, ".duckdb"):
		return KindDuckDB, nil
	}
	if _, err := FileReader(loc); err == nil {
		return KindFiles, nil
	}
	return "", fmt.Errorf("cannot tell what %q is; pass --kind (%s)", loc, strings.Join(Kinds, ", "))
}

// LooksLikeRedshift reports whether a postgres:// or redshift:// URL points at Redshift:
// an *.redshift.amazonaws.com or *.redshift-serverless.amazonaws.com host, or port 5439.
func LooksLikeRedshift(loc string) bool {
	u, err := url.Parse(envRe.ReplaceAllString(loc, "x")) // ${VAR} does not parse as userinfo
	if err != nil {
		return false
	}
	host := strings.ToLower(u.Hostname())
	return strings.HasSuffix(host, ".redshift.amazonaws.com") ||
		strings.HasSuffix(host, ".redshift-serverless.amazonaws.com") ||
		strings.HasSuffix(host, ".redshift.amazonaws.com.cn") ||
		u.Port() == "5439"
}

// AsRedshiftURL turns a postgres:// or postgresql:// URL into the same redshift:// URL.
func AsRedshiftURL(loc string) string {
	for _, p := range []string{"postgresql://", "postgres://"} {
		if len(loc) >= len(p) && strings.EqualFold(loc[:len(p)], p) {
			return "redshift://" + loc[len(p):]
		}
	}
	return loc
}

// FolderGlob turns a local folder (given without a trailing /) into a glob over the kind of
// file it holds most: ./data with CSV files becomes ./data/*.csv. Files one level down
// (Hive-style partitions such as dt=2024-01-01/) count too, giving ./data/**/*.parquet.
// ok is false when loc is not a folder or holds no file fons can read.
func FolderGlob(loc string) (glob string, ok bool) {
	st, err := os.Stat(loc)
	if err != nil || !st.IsDir() {
		return "", false
	}
	best := func(pattern string) (string, int) {
		counts := map[string]int{}
		matches, _ := filepath.Glob(pattern)
		for _, m := range matches {
			if fi, err := os.Stat(m); err != nil || fi.IsDir() {
				continue
			}
			for _, ext := range folderExts {
				if strings.HasSuffix(strings.ToLower(m), ext) {
					counts[ext]++
					break
				}
			}
		}
		pick, n := "", 0
		for _, ext := range folderExts { // fixed order, so ties are stable
			if counts[ext] > n {
				pick, n = ext, counts[ext]
			}
		}
		return pick, n
	}
	dir := strings.TrimRight(loc, "/\\")
	if ext, n := best(filepath.Join(dir, "*")); n > 0 {
		return filepath.Join(dir, "*"+ext), true
	}
	if ext, n := best(filepath.Join(dir, "*", "*")); n > 0 {
		return filepath.Join(dir, "**", "*"+ext), true
	}
	return "", false
}

var folderExts = []string{".parquet", ".csv", ".tsv", ".jsonl", ".ndjson", ".json", ".csv.gz", ".jsonl.gz", ".xlsx"}

// FileReader picks the DuckDB table function for a file location, from its extension.
// A location ending in / is a folder of Parquet files.
func FileReader(loc string) (string, error) {
	l := strings.ToLower(loc)
	l = strings.TrimSuffix(l, ".gz")
	l = strings.TrimSuffix(l, ".zst")
	switch {
	case strings.HasSuffix(l, "/"):
		return "read_parquet", nil
	case strings.HasSuffix(l, ".parquet"):
		return "read_parquet", nil
	case strings.HasSuffix(l, ".csv"), strings.HasSuffix(l, ".tsv"), strings.HasSuffix(l, ".txt"):
		return "read_csv", nil
	case strings.HasSuffix(l, ".json"), strings.HasSuffix(l, ".jsonl"), strings.HasSuffix(l, ".ndjson"):
		return "read_json", nil
	case strings.HasSuffix(l, ".xlsx"):
		return "read_xlsx", nil
	}
	return "", fmt.Errorf("no reader for %q: use .csv, .tsv, .json, .jsonl, .parquet, .xlsx, or a folder ending in /", loc)
}

var envRe = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

// Expand replaces ${VAR} with the environment value. An unset variable is an error, not an empty string.
func Expand(s string) (string, error) {
	var missing []string
	out := envRe.ReplaceAllStringFunc(s, func(m string) string {
		name := envRe.FindStringSubmatch(m)[1]
		v, ok := os.LookupEnv(name)
		if !ok {
			missing = append(missing, name)
		}
		return v
	})
	if len(missing) > 0 {
		return "", fmt.Errorf("environment variable %s is not set", strings.Join(missing, ", "))
	}
	return out, nil
}

// CheckNoInlineSecret refuses a URL that carries a literal password, so none is ever written to sources.yaml.
func CheckNoInlineSecret(loc string) error {
	u, err := url.Parse(loc)
	if err != nil || u.User == nil {
		return checkQuerySecret(u)
	}
	if pw, ok := u.User.Password(); ok && !envRe.MatchString(pw) {
		return errors.New("the URL contains a password; write it as ${VAR} (for example postgres://app:${SHOP_PG_PASSWORD}@host/db) so it stays out of sources.yaml")
	}
	return checkQuerySecret(u)
}

func checkQuerySecret(u *url.URL) error {
	if u == nil {
		return nil
	}
	for k, vs := range u.Query() {
		lk := strings.ToLower(k)
		if IsSecretParam(lk) {
			for _, v := range vs {
				if !envRe.MatchString(v) {
					return fmt.Errorf("the URL parameter %q holds a secret; write it as ${VAR}", k)
				}
			}
		}
	}
	return nil
}

// IsSecretParam reports whether a URL query parameter holds a secret, such as token,
// password, client_secret or s3_secret. Such a value must be written as ${VAR}.
func IsSecretParam(k string) bool {
	k = strings.ToLower(k)
	return k == "passwd" || strings.Contains(k, "password") || strings.Contains(k, "token") || strings.Contains(k, "secret")
}

// SecretValues returns the environment values a location refers to, so error messages can hide them.
func SecretValues(s string) []string {
	var out []string
	for _, m := range envRe.FindAllStringSubmatch(s, -1) {
		if v, ok := os.LookupEnv(m[1]); ok && len(v) >= 3 {
			out = append(out, v)
		}
	}
	return out
}
