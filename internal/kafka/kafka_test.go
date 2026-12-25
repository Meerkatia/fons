package kafka

import (
	"context"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestParse(t *testing.T) {
	c, err := Parse("kafka://me:p%40ss@broker.example.com?sasl=SCRAM-SHA-256&topics=orders.*,%20users")
	if err != nil {
		t.Fatal(err)
	}
	if c.Broker != "broker.example.com:9092" || !c.TLS || c.User != "me" || c.Pass != "p@ss" || c.SASL != "scram-sha-256" {
		t.Errorf("%+v", c)
	}
	for topic, want := range map[string]bool{"orders.paid": true, "users": true, "users2": false, "payments": false} {
		if c.wants(topic) != want {
			t.Errorf("wants(%s) = %v", topic, !want)
		}
	}
	if c, err := Parse("kafka+plaintext://localhost:19092"); err != nil || c.TLS || c.Broker != "localhost:19092" || !c.wants("any") {
		t.Errorf("%+v %v", c, err)
	}
}

func TestParseErrors(t *testing.T) {
	for loc, want := range map[string]string{
		"kafka://":                                     "no broker",
		"kafka://a:1,b:2":                              "one broker",
		"kafka://h:9092/orders":                        "?topics=",
		"kafka://h:9092?group=x":                       "unknown URL parameter group",
		"kafka://me:pw@h:9092":                         "go together",
		"kafka://h:9092?sasl=plain":                    "go together",
		"kafka://me:pw@h:9092?sasl=gssapi":             "not supported",
		"kafka+plaintext://me:pw@h:9092?sasl=plain":    "needs TLS",
		"kafka://h:9092?topics=[a":                     "not a pattern",
		"http://h:9092":                                "kafka://",
		"kafka://me:secret%zz@h:9092?sasl=scram-sha-1": "does not parse",
	} {
		_, err := Parse(loc)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", loc, err, want)
		}
		if err != nil && strings.Contains(err.Error(), "secret") {
			t.Errorf("%s: the error repeats the password: %v", loc, err)
		}
	}
}

// cluster is an in-process Kafka with topic orders (2 partitions, 5 messages in partition
// 0), an empty topic quiet, and group billing, which has read 2 messages of partition 0.
func cluster(t *testing.T) (string, *kadm.Client, time.Time) {
	t.Helper()
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(2, "orders"), kfake.SeedTopics(1, "quiet"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	addr := c.ListenAddrs()[0]
	adm, last := seed(t, addr, "")
	return addr, adm, last
}

// seed writes the messages and the group's offset; prefix keeps live runs apart.
func seed(t *testing.T, addr, prefix string) (*kadm.Client, time.Time) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(addr), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	ctx := context.Background()
	last := time.Date(2026, 12, 25, 9, 0, 0, 0, time.UTC)
	for i := range 5 {
		r := &kgo.Record{Topic: prefix + "orders", Value: []byte("a message body"), Timestamp: last.Add(time.Duration(i-4) * time.Minute)}
		if err := cl.ProduceSync(ctx, r).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	adm := kadm.NewClient(cl)
	var offsets kadm.Offsets
	offsets.AddOffset(prefix+"orders", 0, 2, -1)
	if err := adm.CommitAllOffsets(ctx, prefix+"billing", offsets); err != nil {
		t.Fatal(err)
	}
	return adm, last
}

func TestRead(t *testing.T) {
	addr, adm, last := cluster(t)
	ctx := context.Background()
	st, err := Read(ctx, Config{Broker: addr})
	if err != nil {
		t.Fatal(err)
	}
	if len(st.Partitions) != 3 {
		t.Fatalf("%+v", st.Partitions)
	}
	p := st.Partitions[0]
	if p.Topic != "orders" || p.Partition != 0 || p.StartOffset != 0 || p.EndOffset != 5 || p.Err != "" {
		t.Errorf("%+v", p)
	}
	if p.LastMessage == nil || !p.LastMessage.Equal(last) {
		t.Errorf("last message %v, want %v", p.LastMessage, last)
	}
	for _, p := range st.Partitions[1:] {
		if p.LastMessage != nil || p.EndOffset != 0 {
			t.Errorf("an empty partition has a last message: %+v", p)
		}
	}
	if len(st.Lags) != 2 || st.Lags[0].Group != "billing" || st.Lags[0].Lag != 3 || *st.Lags[0].Committed != 2 || st.Lags[1].Committed != nil {
		t.Errorf("%+v", st.Lags)
	}

	// Looking changes nothing: no group of its own, no commit, no topic.
	groups, err := adm.ListGroups(ctx)
	if err != nil || len(groups) != 1 {
		t.Errorf("groups after reading: %v %v", groups.Groups(), err)
	}
	got, err := adm.FetchOffsets(ctx, "billing")
	if o, ok := got.Lookup("orders", 0); err != nil || !ok || o.At != 2 {
		t.Errorf("the group's offset moved: %+v %v", o, err)
	}
	if topics, err := adm.ListTopics(ctx); err != nil || len(topics) != 2 {
		t.Errorf("topics after reading: %v %v", topics.Names(), err)
	}
}

// TestLiveKafka reads a real broker, as CI does with Redpanda (FONS_IT_KAFKA=localhost:19092).
// Redpanda answers "newest timestamp" with the oldest one, which only a real one shows.
func TestLiveKafka(t *testing.T) {
	addr := os.Getenv("FONS_IT_KAFKA")
	if addr == "" {
		t.Skip("FONS_IT_KAFKA not set")
	}
	ctx := context.Background()
	cl, err := kgo.NewClient(kgo.SeedBrokers(addr))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	prefix := "fons-it-" + strconv.FormatInt(time.Now().UnixNano(), 36) + "."
	if _, err := kadm.NewClient(cl).CreateTopic(ctx, 2, 1, nil, prefix+"orders"); err != nil {
		t.Fatal(err)
	}
	adm, last := seed(t, addr, prefix)
	defer func() {
		_, _ = adm.DeleteTopics(ctx, prefix+"orders")
		_, _ = adm.DeleteGroups(ctx, prefix+"billing")
	}()
	st, err := Read(ctx, Config{Broker: addr, Topics: []string{prefix + "*"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(st.Partitions) != 2 || st.Partitions[0].EndOffset != 5 || st.Partitions[0].LastMessage == nil || !st.Partitions[0].LastMessage.Equal(last) {
		t.Errorf("%+v", st.Partitions)
	}
	if len(st.Lags) == 0 || st.Lags[0].Group != prefix+"billing" || st.Lags[0].Lag != 3 {
		t.Errorf("%+v", st.Lags)
	}
}

func TestReadOnlyTheNamedTopics(t *testing.T) {
	addr, _, _ := cluster(t)
	st, err := Read(context.Background(), Config{Broker: addr, Topics: []string{"q*"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(st.Partitions) != 1 || st.Partitions[0].Topic != "quiet" || len(st.Lags) != 0 {
		t.Errorf("%+v", st)
	}
	// A filter that matches nothing is not "every topic".
	st, err = Read(context.Background(), Config{Broker: addr, Topics: []string{"nope"}})
	if err != nil || len(st.Partitions) != 0 {
		t.Errorf("%+v %v", st, err)
	}
}

func TestSignIn(t *testing.T) {
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.EnableSASL(), kfake.Superuser("SCRAM-SHA-256", "me", "right"), kfake.SeedTopics(1, "orders"))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	addr := c.ListenAddrs()[0]
	st, err := Read(context.Background(), Config{Broker: addr, User: "me", Pass: "right", SASL: "scram-sha-256"})
	if err != nil || len(st.Partitions) != 1 {
		t.Errorf("%+v %v", st, err)
	}
	start := time.Now()
	if _, err := Read(context.Background(), Config{Broker: addr, User: "me", Pass: "wrong", SASL: "scram-sha-256"}); err == nil {
		t.Error("a wrong password was accepted")
	}
	if d := time.Since(start); d > readTimeout {
		t.Errorf("a wrong password took %s to fail", d)
	}
}

func TestTLSMismatchSaysWhatToWrite(t *testing.T) {
	addr, _, _ := cluster(t)
	_, err := Read(context.Background(), Config{Broker: addr, TLS: true})
	if err == nil || !strings.Contains(err.Error(), "kafka+plaintext://") {
		t.Errorf("%v", err)
	}
}
