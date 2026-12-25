package engine

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Meerkatia/fons/internal/config"
)

func icebergEntry(url string) config.Entry {
	return config.Entry{Name: "lake", Source: config.Source{Kind: config.KindIceberg, URL: url}}
}

func TestIcebergR2CatalogAttach(t *testing.T) {
	t.Setenv("FONS_T_R2", "r2-token-value")
	stmts, err := AttachStmts(icebergEntry("iceberg://catalog.cloudflarestorage.com/acct/picca?warehouse=acct_picca&token=${FONS_T_R2}&data=s3://picca"))
	if err != nil {
		t.Fatal(err)
	}
	all := strings.Join(stmts, "\n")
	for _, want := range []string{
		`CREATE OR REPLACE TEMP SECRET "fons_lake_catalog" (TYPE iceberg, TOKEN 'r2-token-value')`,
		`ATTACH 'acct_picca' AS "lake" (TYPE iceberg, ENDPOINT 'https://catalog.cloudflarestorage.com/acct/picca', SECRET "fons_lake_catalog", READ_ONLY)`,
	} {
		if !strings.Contains(all, want) {
			t.Errorf("missing %s in\n%s", want, all)
		}
	}
	if strings.Contains(all, "TYPE s3") {
		t.Errorf("R2 hands out storage credentials; no s3 secret expected:\n%s", all)
	}
	allowed, err := icebergAllowed("iceberg://catalog.cloudflarestorage.com/acct/picca?warehouse=w&data=s3://picca")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(allowed, " ") != "https://catalog.cloudflarestorage.com/acct/picca/ s3://picca/" {
		t.Fatal(allowed)
	}
}

func TestIcebergOpenCatalogWithStorageKeys(t *testing.T) {
	t.Setenv("FONS_T_KEY", "admin")
	t.Setenv("FONS_T_SECRET", "password")
	stmts, err := AttachStmts(icebergEntry("iceberg+http://localhost:8181?warehouse=lab&data=s3://warehouse/,s3://other/x&s3_endpoint=localhost:9000&s3_key_id=${FONS_T_KEY}&s3_secret=${FONS_T_SECRET}&s3_url_style=path&s3_use_ssl=false&s3_region=us-east-1"))
	if err != nil {
		t.Fatal(err)
	}
	all := strings.Join(stmts, "\n")
	for _, want := range []string{
		`CREATE OR REPLACE TEMP SECRET "fons_lake_storage" (TYPE s3, KEY_ID 'admin', SECRET 'password', REGION 'us-east-1', ENDPOINT 'localhost:9000', URL_STYLE 'path', USE_SSL false, SCOPE ['s3://warehouse/', 's3://other/x/'])`,
		`ATTACH 'lab' AS "lake" (TYPE iceberg, ENDPOINT 'http://localhost:8181', AUTHORIZATION_TYPE 'none', READ_ONLY)`,
	} {
		if !strings.Contains(all, want) {
			t.Errorf("missing %s in\n%s", want, all)
		}
	}
}

func TestIcebergURLErrors(t *testing.T) {
	cases := map[string]string{
		"iceberg://host?data=s3://b/":                                            "warehouse=",
		"iceberg://host?warehouse=w":                                             "data=",
		"iceberg://host?warehouse=w&data=bucket":                                 "storage root",
		"iceberg://host?warehouse=w&data=s3://b/&tokn=x":                         "unknown URL parameter tokn",
		"iceberg://host?warehouse=w&data=s3://b/&client_id=a":                    "go together",
		"iceberg://host?warehouse=w&data=s3://b/&s3_use_ssl=maybe&s3_endpoint=x": "not true or false",
		"iceberg://me@host?warehouse=w&data=s3://b/":                             "token=${VAR}",
		"https://host?warehouse=w&data=s3://b/":                                  "iceberg://",
	}
	for url, want := range cases {
		_, err := AttachStmts(icebergEntry(url))
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v, want an error with %q", url, err, want)
		}
	}
}

func TestIcebergSecretsMustBeVars(t *testing.T) {
	for _, u := range []string{
		"iceberg://h?warehouse=w&data=s3://b/&token=abc",
		"iceberg://h?warehouse=w&data=s3://b/&client_id=a&client_secret=abc",
		"iceberg://h?warehouse=w&data=s3://b/&s3_secret=abc",
	} {
		if err := config.CheckNoInlineSecret(u); err == nil {
			t.Errorf("%s: a literal secret was accepted", u)
		}
	}
	if err := config.CheckNoInlineSecret("iceberg://h?warehouse=w&data=s3://b/&s3_secret=${S3_SECRET}"); err != nil {
		t.Error(err)
	}
}

func TestIcebergKindIsRecognized(t *testing.T) {
	for _, u := range []string{"iceberg://catalog.example.com/x?warehouse=w&data=s3://b/", "iceberg+http://localhost:8181?warehouse=w&data=s3://b/"} {
		r, err := config.Recognize(u)
		if err != nil || r.Kind != config.KindIceberg {
			t.Errorf("%s: kind %q, %v", u, r.Kind, err)
		}
	}
}

// TestLiveIceberg reads a real REST catalog seeded by testdata/iceberg/seed.py, as CI does:
//
//	FONS_IT_ICEBERG='iceberg+http://localhost:8181?warehouse=lab&data=s3://warehouse/&s3_endpoint=localhost:9000&s3_key_id=${FONS_IT_S3_KEY}&s3_secret=${FONS_IT_S3_SECRET}&s3_url_style=path&s3_use_ssl=false&s3_region=us-east-1'
func TestLiveIceberg(t *testing.T) {
	url := os.Getenv("FONS_IT_ICEBERG")
	if url == "" {
		t.Skip("FONS_IT_ICEBERG not set")
	}
	ctx := context.Background()
	e, err := Open(ctx, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	src := icebergEntry(url)
	if err := e.Attach(ctx, src); err != nil {
		t.Fatal(err)
	}
	count := func(q string) int64 {
		t.Helper()
		var n int64
		if err := e.DB().QueryRowContext(ctx, q).Scan(&n); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		return n
	}
	// The table's folder still holds the rows that were deleted; the table does not.
	if n := count("SELECT count(*) FROM read_parquet('s3://warehouse/bike/status/data/**/*.parquet')"); n <= 3 {
		t.Fatalf("expected the folder to hold more than the table's 3 rows, got %d", n)
	}
	if n := count("SELECT count(*) FROM lake.bike.status"); n != 3 {
		t.Fatalf("lake.bike.status: %d rows, want 3", n)
	}
	if n := count("SELECT count(*) FROM duckdb_tables() WHERE database_name = 'lake'"); n < 1 {
		t.Fatal("no tables listed")
	}
	if _, err := e.DB().ExecContext(ctx, "INSERT INTO lake.bike.status VALUES ('X', 1, 'x@x.com')"); err == nil {
		t.Fatal("the catalog was attached writable")
	}
	if err := e.Lockdown(ctx, []config.Entry{src}); err != nil {
		t.Fatal(err)
	}
	// Every answer names the snapshot it was read from, and that snapshot reads the same.
	read := func(q string) (int64, Snapshot) {
		t.Helper()
		r, err := e.Reading(ctx, q, []config.Entry{src})
		if err != nil {
			t.Fatal(err)
		}
		defer r.Close()
		var n int64
		if err := r.QueryRowContext(ctx, q).Scan(&n); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		snaps := r.Snapshots(ctx)
		if len(snaps) != 1 || snaps[0].Time == nil {
			t.Fatalf("%s: snapshots %+v", q, snaps)
		}
		return n, snaps[0]
	}
	n, now := read("SELECT count(*) FROM lake.bike.status")
	if n != 3 {
		t.Fatalf("%d rows, want 3", n)
	}
	if n, s := read("SELECT count(*) FROM lake.bike.status AT (VERSION => " + now.ID + ")"); n != 3 || s.ID != now.ID {
		t.Fatalf("read again: %d rows from %s, want 3 from %s", n, s.ID, now.ID)
	}
	var first string
	var after time.Time
	if err := e.DB().QueryRowContext(ctx, "SELECT snapshot_id::VARCHAR, timestamp_ms FROM iceberg_snapshots(lake.bike.status) ORDER BY timestamp_ms LIMIT 1").Scan(&first, &after); err != nil {
		t.Fatal(err)
	}
	for _, at := range []string{
		"'" + after.UTC().Format("2006-01-02 15:04:05.000") + "'",
		"TIMESTAMPTZ '" + after.UTC().Format("2006-01-02 15:04:05.000") + "+00'",
	} {
		if n, s := read("SELECT count(*) FROM lake.bike.status AT (TIMESTAMP => " + at + ")"); n != 3 || s.ID != first {
			t.Fatalf("at %s: %d rows from %s, want the first append's 3 from %s", at, n, s.ID, first)
		}
	}
	// After a rollback the newest snapshot is not the one a query reads.
	if err := e.DB().QueryRowContext(ctx, "SELECT snapshot_id::VARCHAR FROM iceberg_snapshots(lake.bike.rolled) ORDER BY timestamp_ms LIMIT 1").Scan(&first); err != nil {
		t.Fatal(err)
	}
	if n, s := read("SELECT count(*) FROM lake.bike.rolled"); n != 3 || s.ID != first {
		t.Fatalf("rolled back table: %d rows from %s, want 3 from %s", n, s.ID, first)
	}
	// After Lockdown the catalog and its data root still work; other paths do not.
	if n := count("SELECT count(*) FROM lake.bike.status WHERE bikes > 0"); n != 3 {
		t.Fatalf("after lockdown: %d rows, want 3", n)
	}
	if _, err := e.DB().ExecContext(ctx, "SELECT * FROM read_parquet('s3://elsewhere/x.parquet')"); err == nil {
		t.Fatal("read outside the data root after lockdown")
	}
}
