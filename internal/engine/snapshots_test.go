package engine

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/Meerkatia/fons/internal/config"
)

func TestIcebergRefs(t *testing.T) {
	ctx := context.Background()
	e, err := Open(ctx, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	lakes := map[string]config.Entry{"lake": icebergEntry("iceberg://h?warehouse=w&data=s3://b/")}
	refs, err := e.TablesIn(ctx, `WITH a AS (SELECT * FROM Lake.bike.status)
SELECT * FROM a JOIN shop.public.orders o ON true
WHERE x IN (SELECT y FROM lake.bike.status AT (VERSION => 7)) AND z > (SELECT max(t) FROM lake.bike.docks AT (TIMESTAMP => now() - INTERVAL 1 DAY))`)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, r := range icebergRefs(refs.Tree, lakes) {
		s := strings.ToLower(strings.Join(r.path, ".")) + " " + r.unit
		if r.expr != nil {
			text, err := exprSQL(ctx, e.DB(), r.expr)
			if err != nil {
				t.Fatal(err)
			}
			s += " " + text
		}
		got = append(got, s)
	}
	if len(got) != 3 {
		t.Fatalf("%q", got)
	}
	all := strings.Join(got, "\n")
	for _, want := range []string{"lake.bike.status \n", "lake.bike.status VERSION 7", "lake.bike.docks TIMESTAMP (now() - "} {
		if !strings.Contains(all+"\n", want) {
			t.Errorf("missing %q in\n%s", want, all)
		}
	}
}

func TestReadingWithoutIceberg(t *testing.T) {
	ctx := context.Background()
	e, err := Open(ctx, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	r, err := e.Reading(ctx, "SELECT 42", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	var n int
	if err := r.QueryRowContext(ctx, "SELECT 42").Scan(&n); err != nil || n != 42 {
		t.Fatal(n, err)
	}
	if s := r.Snapshots(ctx); len(s) != 0 {
		t.Errorf("%v", s)
	}
}

func TestSnapshotLine(t *testing.T) {
	at := time.Now().Add(-90 * time.Minute)
	s := Snapshot{Table: "lake.bike.status", ID: "3626838772478892381", Time: &at}.String()
	if !strings.Contains(s, "1h30m ago") || !strings.Contains(s, "snapshot 3626838772478892381") || !strings.Contains(s, at.UTC().Format("2006-01-02T15:04")) {
		t.Error(s)
	}
	if s := (Snapshot{Table: "lake.bike.status", Error: "gone"}).String(); s != "lake.bike.status: snapshot not known (gone)" {
		t.Error(s)
	}
	for d, want := range map[time.Duration]string{-time.Second: "0s", 59 * time.Second: "59s", 61 * time.Minute: "1h01m", 72 * time.Hour: "3d"} {
		if got := age(d); got != want {
			t.Errorf("age(%s) = %s, want %s", d, got, want)
		}
	}
}
