package engine_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Meerkatia/fons/internal/config"
	"github.com/Meerkatia/fons/internal/engine"
	"github.com/Meerkatia/fons/internal/guard"
)

func TestKafkaSourceIsPlainTables(t *testing.T) {
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "orders"))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	addr := c.ListenAddrs()[0]
	cl, err := kgo.NewClient(kgo.SeedBrokers(addr))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx := context.Background()
	if err := cl.ProduceSync(ctx, &kgo.Record{Topic: "orders", Value: []byte("body-of-a-message")}).FirstErr(); err != nil {
		t.Fatal(err)
	}

	src := config.Entry{Name: "bus", Source: config.Source{Kind: config.KindKafka, URL: "kafka+plaintext://" + addr,
		Policy: &config.Policy{Deny: []string{"main.consumer_lag"}}}}
	e, err := engine.Open(ctx, engine.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	if err := e.Attach(ctx, src); err != nil {
		t.Fatal(err)
	}
	// fons mcp closes the engine's way out after attaching; the tables stay readable.
	if err := e.Lockdown(ctx, []config.Entry{src}); err != nil {
		t.Fatal(err)
	}
	var end, messages int64
	var recent bool
	if err := e.DB().QueryRowContext(ctx, `SELECT p.end_offset, t.messages, t.last_message_at > now() - INTERVAL 1 HOUR
FROM bus.main.partitions p JOIN bus.topics t USING (topic) WHERE topic = 'orders' AND p."partition" = 0`).Scan(&end, &messages, &recent); err != nil {
		t.Fatal(err)
	}
	if end != 1 || messages != 1 || !recent {
		t.Errorf("end_offset %d, messages %d, recent %v", end, messages, recent)
	}
	// Nothing of a message is in any table.
	rows, err := e.DB().QueryContext(ctx, "SELECT to_json(p)::VARCHAR FROM bus.main.partitions p UNION ALL SELECT to_json(t)::VARCHAR FROM bus.main.topics t")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(s, "body-of") || !json.Valid([]byte(s)) {
			t.Errorf("row %s", s)
		}
	}
	rows.Close()
	if err := guard.Local(ctx, e.TablesIn, "SELECT * FROM bus.main.topics", []config.Entry{src}); err != nil {
		t.Errorf("topics: %v", err)
	}
	if err := guard.Local(ctx, e.TablesIn, "SELECT * FROM bus.consumer_lag", []config.Entry{src}); err == nil {
		t.Error("a denied table was allowed")
	}
}

func TestKafkaErrorHidesThePassword(t *testing.T) {
	t.Setenv("FONS_T_KAFKA", "hunter2hunter2")
	e, err := engine.Open(context.Background(), engine.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	err = e.Attach(context.Background(), config.Entry{Name: "bus", Source: config.Source{Kind: config.KindKafka,
		URL: "kafka+plaintext://me:${FONS_T_KAFKA}@127.0.0.1:1?sasl=scram-sha-256"}})
	if err == nil || strings.Contains(err.Error(), "hunter2") || !strings.Contains(err.Error(), "source bus") {
		t.Errorf("%v", err)
	}
}
