package engine

import (
	"fmt"
	"net/url"
	"sort"
	"strings"

	"github.com/Meerkatia/fons/internal/config"
)

// An iceberg source is an Iceberg REST catalog: Cloudflare R2 Data Catalog, Apache Polaris,
// Lakekeeper, the Iceberg REST fixture, ... It is attached read-only through DuckDB's
// iceberg extension, so a query reads the table's current snapshot: files that compaction
// replaced, or rows that a delete removed, are not read again, as they would be by
// read_parquet over the table's folder.
//
//	iceberg://catalog.cloudflarestorage.com/<account>/<bucket>?warehouse=<account>_<bucket>&token=${R2_CATALOG_TOKEN}&data=s3://<bucket>/
//	iceberg+http://localhost:8181?warehouse=lab&data=s3://warehouse/&s3_endpoint=localhost:9000&s3_key_id=${S3_KEY}&s3_secret=${S3_SECRET}&s3_url_style=path&s3_use_ssl=false
//
// warehouse is the catalog's warehouse name. data names where the table files live (one or
// more roots, comma-separated): `fons mcp` lets DuckDB read files there and nowhere else.
// token, or client_id and client_secret (OAuth2), sign in to the catalog; with neither the
// catalog is open. The s3_* parameters give storage credentials for a catalog that does not
// hand them out itself (R2 Data Catalog does).

// icebergParams are the query parameters an iceberg URL may carry.
var icebergParams = map[string]bool{
	"warehouse": true, "data": true, "token": true,
	"client_id": true, "client_secret": true, "oauth2_server_uri": true, "oauth2_scope": true,
	"s3_endpoint": true, "s3_key_id": true, "s3_secret": true, "s3_session_token": true,
	"s3_region": true, "s3_url_style": true, "s3_use_ssl": true,
}

// icebergCatalog is an iceberg source URL taken apart.
type icebergCatalog struct {
	Endpoint  string   // http(s)://host[:port][/path]
	Warehouse string   // the catalog's warehouse
	Data      []string // storage roots the table files live under, each ending in /
	q         url.Values
}

// parseIceberg reads an expanded iceberg:// or iceberg+http:// URL.
func parseIceberg(loc string) (icebergCatalog, error) {
	u, err := url.Parse(loc)
	if err != nil {
		return icebergCatalog{}, fmt.Errorf("the URL does not parse: %v", err)
	}
	var scheme string
	switch strings.ToLower(u.Scheme) {
	case "iceberg":
		scheme = "https"
	case "iceberg+http":
		scheme = "http"
	default:
		return icebergCatalog{}, fmt.Errorf("an iceberg source starts with iceberg:// (https) or iceberg+http://, not %s://", u.Scheme)
	}
	if u.Host == "" {
		return icebergCatalog{}, fmt.Errorf("the URL names no catalog host")
	}
	if u.User != nil {
		return icebergCatalog{}, fmt.Errorf("put the catalog token in token=${VAR}, not before the host")
	}
	q := u.Query()
	var unknown []string
	for k := range q {
		if !icebergParams[k] {
			unknown = append(unknown, k)
		}
	}
	if len(unknown) > 0 {
		sort.Strings(unknown)
		return icebergCatalog{}, fmt.Errorf("unknown URL parameter %s (an iceberg source takes warehouse, data, token, client_id, client_secret, oauth2_server_uri, oauth2_scope and s3_*)", strings.Join(unknown, ", "))
	}
	c := icebergCatalog{
		Endpoint:  scheme + "://" + u.Host + strings.TrimSuffix(u.EscapedPath(), "/"),
		Warehouse: q.Get("warehouse"),
		q:         q,
	}
	if c.Warehouse == "" {
		return icebergCatalog{}, fmt.Errorf("add warehouse=<name>: the catalog's warehouse (for R2 Data Catalog, <account id>_<bucket>)")
	}
	for _, d := range strings.Split(q.Get("data"), ",") {
		d = strings.TrimSpace(d)
		if d == "" {
			continue
		}
		if !strings.Contains(d, "://") {
			return icebergCatalog{}, fmt.Errorf("data=%s: name a storage root such as s3://bucket/", d)
		}
		if !strings.HasSuffix(d, "/") {
			d += "/"
		}
		c.Data = append(c.Data, d)
	}
	if len(c.Data) == 0 {
		return icebergCatalog{}, fmt.Errorf("add data=<root>: where the table files live, such as s3://bucket/ (fons reads files only there)")
	}
	if q.Has("token") && (q.Has("client_id") || q.Has("client_secret")) {
		return icebergCatalog{}, fmt.Errorf("give token, or client_id and client_secret, not both")
	}
	if q.Has("client_id") != q.Has("client_secret") {
		return icebergCatalog{}, fmt.Errorf("client_id and client_secret go together")
	}
	return c, nil
}

// icebergStmts are the statements that attach an iceberg source read-only as name.
func icebergStmts(src config.Entry, loc string) ([]string, error) {
	c, err := parseIceberg(loc)
	if err != nil {
		return nil, fmt.Errorf("source %s: %w", src.Name, err)
	}
	stmts := []string{"INSTALL iceberg", "LOAD iceberg", "INSTALL httpfs", "LOAD httpfs"}
	opt := func(parts []string, key, param string) []string {
		if v := c.q.Get(param); v != "" {
			parts = append(parts, key+" "+quote(v))
		}
		return parts
	}
	if c.q.Has("s3_endpoint") || c.q.Has("s3_key_id") {
		parts := []string{"TYPE s3"}
		parts = opt(parts, "KEY_ID", "s3_key_id")
		parts = opt(parts, "SECRET", "s3_secret")
		parts = opt(parts, "SESSION_TOKEN", "s3_session_token")
		parts = opt(parts, "REGION", "s3_region")
		parts = opt(parts, "ENDPOINT", "s3_endpoint")
		parts = opt(parts, "URL_STYLE", "s3_url_style")
		if v := c.q.Get("s3_use_ssl"); v != "" {
			b, err := boolParam(v)
			if err != nil {
				return nil, fmt.Errorf("source %s: s3_use_ssl: %w", src.Name, err)
			}
			parts = append(parts, "USE_SSL "+b)
		}
		var scope []string
		for _, d := range c.Data {
			scope = append(scope, quote(d))
		}
		parts = append(parts, "SCOPE ["+strings.Join(scope, ", ")+"]")
		stmts = append(stmts, fmt.Sprintf("CREATE OR REPLACE TEMP SECRET %s (%s)", ident("fons_"+src.Name+"_storage"), strings.Join(parts, ", ")))
	}
	attach := []string{"TYPE iceberg", "ENDPOINT " + quote(c.Endpoint)}
	if c.q.Has("token") || c.q.Has("client_id") {
		parts := []string{"TYPE iceberg"}
		parts = opt(parts, "TOKEN", "token")
		parts = opt(parts, "CLIENT_ID", "client_id")
		parts = opt(parts, "CLIENT_SECRET", "client_secret")
		parts = opt(parts, "OAUTH2_SERVER_URI", "oauth2_server_uri")
		parts = opt(parts, "OAUTH2_SCOPE", "oauth2_scope")
		secret := ident("fons_" + src.Name + "_catalog")
		stmts = append(stmts, fmt.Sprintf("CREATE OR REPLACE TEMP SECRET %s (%s)", secret, strings.Join(parts, ", ")))
		attach = append(attach, "SECRET "+secret)
	} else {
		attach = append(attach, "AUTHORIZATION_TYPE 'none'")
	}
	attach = append(attach, "READ_ONLY")
	stmts = append(stmts, fmt.Sprintf("ATTACH %s AS %s (%s)", quote(c.Warehouse), ident(src.Name), strings.Join(attach, ", ")))
	return stmts, nil
}

// icebergAllowed is what an attached iceberg source must still reach after Lockdown:
// the catalog, and the storage roots its tables live under.
func icebergAllowed(loc string) ([]string, error) {
	c, err := parseIceberg(loc)
	if err != nil {
		return nil, err
	}
	return append([]string{c.Endpoint + "/"}, c.Data...), nil
}

func boolParam(v string) (string, error) {
	switch strings.ToLower(v) {
	case "true", "1", "yes":
		return "true", nil
	case "false", "0", "no":
		return "false", nil
	}
	return "", fmt.Errorf("%q is not true or false", v)
}
