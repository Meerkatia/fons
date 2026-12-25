// Package kafka reads the state of a Kafka-compatible cluster (Kafka, Redpanda, ...): which
// topics it has, how far each partition reaches, and how far behind each consumer group is.
//
// It only looks. It joins no group, commits no offset, creates no topic, and never hands
// out a message: to learn when a partition last received one, it fetches the last record
// batch and keeps nothing of it but the timestamp.
package kafka

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/url"
	"path"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

// A kafka source is one bootstrap broker, with TLS unless the scheme says otherwise:
//
//	kafka://user:${KAFKA_PASSWORD}@broker.example.com:9092?sasl=scram-sha-256&topics=orders.*
//	kafka+plaintext://localhost:9092
//
// sasl is plain, scram-sha-256 or scram-sha-512, and goes with a user. topics limits the
// source to the named topics (comma-separated, * and ? as wildcards).

const (
	// readTimeout bounds reading the whole cluster state: an unreachable broker must fail,
	// not hang, since franz-go keeps retrying.
	readTimeout = 15 * time.Second
	// lastTimeout bounds the fetch of the last batches. A partition that has not answered
	// by then has no last_message_at.
	lastTimeout = 5 * time.Second
	// lastMax is the most partitions whose last batch is fetched. Each may be a megabyte.
	lastMax = 500
)

// Config is a kafka source URL taken apart.
type Config struct {
	Broker string
	TLS    bool
	User   string
	Pass   string
	SASL   string
	Topics []string
}

// Parse reads an expanded kafka:// or kafka+plaintext:// URL.
func Parse(loc string) (Config, error) {
	u, err := url.Parse(loc)
	if err != nil {
		// The parse error repeats the URL, which holds the expanded password.
		return Config{}, errors.New("the URL does not parse (percent-encode special characters in the user and password, and give one broker)")
	}
	c := Config{TLS: true}
	switch strings.ToLower(u.Scheme) {
	case "kafka":
	case "kafka+plaintext":
		c.TLS = false
	default:
		return Config{}, fmt.Errorf("a kafka source starts with kafka:// (TLS) or kafka+plaintext://, not %s://", u.Scheme)
	}
	if u.Hostname() == "" {
		return Config{}, errors.New("the URL names no broker")
	}
	if strings.Contains(u.Host, ",") {
		return Config{}, errors.New("give one broker; the client finds the others from it")
	}
	if strings.Trim(u.Path, "/") != "" {
		return Config{}, errors.New("a kafka source has no path; limit it to some topics with ?topics=orders,payments.*")
	}
	c.Broker = u.Host
	if u.Port() == "" {
		c.Broker = net.JoinHostPort(u.Hostname(), "9092")
	}
	q := u.Query()
	for k := range q {
		if k != "sasl" && k != "topics" {
			return Config{}, fmt.Errorf("unknown URL parameter %s (a kafka source takes sasl and topics)", k)
		}
	}
	if u.User != nil {
		c.User = u.User.Username()
		c.Pass, _ = u.User.Password()
	}
	c.SASL = strings.ToLower(q.Get("sasl"))
	switch c.SASL {
	case "", "plain", "scram-sha-256", "scram-sha-512":
	default:
		return Config{}, fmt.Errorf("sasl=%s is not supported; use plain, scram-sha-256 or scram-sha-512", c.SASL)
	}
	if (c.User != "") != (c.SASL != "") {
		return Config{}, errors.New("a user and sasl= go together, for example kafka://me:${KAFKA_PASSWORD}@host:9092?sasl=scram-sha-256")
	}
	if c.SASL == "plain" && !c.TLS {
		return Config{}, errors.New("sasl=plain sends the password as it is, so it needs TLS: use kafka:// or a scram mechanism")
	}
	for _, t := range strings.Split(q.Get("topics"), ",") {
		if t = strings.TrimSpace(t); t == "" {
			continue
		}
		if _, err := path.Match(t, ""); err != nil {
			return Config{}, fmt.Errorf("topics=%s is not a pattern", t)
		}
		c.Topics = append(c.Topics, t)
	}
	return c, nil
}

func (c Config) wants(topic string) bool {
	if len(c.Topics) == 0 {
		return true
	}
	return slices.ContainsFunc(c.Topics, func(p string) bool {
		ok, _ := path.Match(p, topic) // checked by Parse; topic names hold no slash
		return ok
	})
}

// Partition is one partition of a topic. An offset is the position of a message; EndOffset
// is where the next one will go. Offsets mean nothing when Err is set.
type Partition struct {
	Topic       string
	Partition   int32 // -1 when the topic itself could not be read
	Leader      int32
	Replicas    int
	StartOffset int64
	EndOffset   int64
	LastMessage *time.Time
	Err         string
}

// Lag is how far one consumer group has read one partition. With Err set, the rest of the
// row that could not be read is empty.
type Lag struct {
	Group     string
	State     string
	Topic     string
	Partition int32  // -1 when the group itself could not be read
	Committed *int64 // nil: the group has committed nothing here
	EndOffset int64
	Lag       int64
	Err       string
}

// State is what a cluster looks like at one moment.
type State struct {
	Partitions []Partition
	Lags       []Lag
}

// Read asks the cluster for its state.
func Read(ctx context.Context, c Config) (State, error) {
	ctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	opts := []kgo.Opt{
		kgo.SeedBrokers(c.Broker),
		kgo.ClientID("fons"),
		kgo.DialTimeout(5 * time.Second),
		kgo.RetryTimeout(8 * time.Second),
	}
	if c.TLS {
		opts = append(opts, kgo.DialTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12}))
	}
	if m := c.mechanism(); m != nil {
		opts = append(opts, kgo.SASL(m))
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return State{}, err
	}
	defer cl.Close()
	// One request with a clear answer first: a wrong port or password fails here at once
	// rather than after every retry.
	if err := cl.Ping(ctx); err != nil {
		return State{}, c.explain(err)
	}
	adm := kadm.NewClient(cl)
	meta, err := adm.ListTopics(ctx)
	if err != nil {
		return State{}, c.explain(err)
	}
	var names []string
	for name := range meta {
		if c.wants(name) {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	var st State
	if len(names) > 0 { // no names would mean every topic
		starts, err := adm.ListStartOffsets(ctx, names...)
		if err != nil {
			return State{}, c.explain(err)
		}
		ends, err := adm.ListEndOffsets(ctx, names...)
		if err != nil {
			return State{}, c.explain(err)
		}
		for _, name := range names {
			if err := meta[name].Err; err != nil {
				st.Partitions = append(st.Partitions, Partition{Topic: name, Partition: -1, Err: err.Error()})
				continue
			}
			for _, p := range meta[name].Partitions.Sorted() {
				row := Partition{Topic: name, Partition: p.Partition, Leader: p.Leader, Replicas: len(p.Replicas)}
				s, sok := starts.Lookup(name, p.Partition)
				e, eok := ends.Lookup(name, p.Partition)
				switch {
				case p.Err != nil:
					row.Err = p.Err.Error()
				case !sok || !eok:
					row.Err = "the broker gave no offsets"
				case s.Err != nil:
					row.Err = s.Err.Error()
				case e.Err != nil:
					row.Err = e.Err.Error()
				default:
					row.StartOffset, row.EndOffset = s.Offset, e.Offset
				}
				st.Partitions = append(st.Partitions, row)
			}
		}
	}
	lastMessages(ctx, opts, st.Partitions)
	st.Lags = lags(ctx, adm, c)
	return st, nil
}

func (c Config) mechanism() sasl.Mechanism {
	switch c.SASL {
	case "plain":
		return plain.Auth{User: c.User, Pass: c.Pass}.AsMechanism()
	case "scram-sha-256":
		return scram.Auth{User: c.User, Pass: c.Pass}.AsSha256Mechanism()
	case "scram-sha-512":
		return scram.Auth{User: c.User, Pass: c.Pass}.AsSha512Mechanism()
	}
	return nil
}

// explain adds what usually fixes a connection error.
func (c Config) explain(err error) error {
	var rec tls.RecordHeaderError
	var eof *kgo.ErrFirstReadEOF
	switch {
	case c.TLS && (errors.As(err, &rec) || errors.As(err, &eof)):
		return fmt.Errorf("the broker at %s hung up on TLS; if it does not use TLS, write kafka+plaintext:// (%w)", c.Broker, err)
	case !c.TLS && errors.As(err, &eof):
		return fmt.Errorf("the broker at %s hung up; if it wants TLS, write kafka://, and if it wants a user, add me:${KAFKA_PASSWORD}@ and sasl= (%w)", c.Broker, err)
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("%w (the broker at %s was reached or advertised under an address that does not answer from here; check the port and advertised.listeners)", err, c.Broker)
	}
	return err
}

// lastMessages fills LastMessage. Kafka 3.0 can answer this without reading a record
// (ListOffsets with the max timestamp), but Redpanda returns the first one's, so the last
// batch is fetched and only its timestamp kept.
func lastMessages(ctx context.Context, opts []kgo.Opt, parts []Partition) {
	at := map[string]map[int32]kgo.Offset{}
	want := map[string]map[int32]*Partition{}
	n := 0
	for i := range parts {
		p := &parts[i]
		if p.Err != "" || p.EndOffset <= p.StartOffset || n == lastMax {
			continue
		}
		if at[p.Topic] == nil {
			at[p.Topic], want[p.Topic] = map[int32]kgo.Offset{}, map[int32]*Partition{}
		}
		at[p.Topic][p.Partition] = kgo.NewOffset().At(p.EndOffset - 1)
		want[p.Topic][p.Partition] = p
		n++
	}
	if n == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, lastTimeout)
	defer cancel()
	cl, err := kgo.NewClient(append(slices.Clone(opts),
		kgo.ConsumePartitions(at),
		kgo.KeepControlRecords(),      // the last record of a transactional topic is a commit marker
		kgo.FetchMaxPartitionBytes(1), // a broker still sends one whole batch
		kgo.FetchMaxWait(250*time.Millisecond),
	)...)
	if err != nil {
		return
	}
	defer cl.Close()
	for n > 0 {
		fs := cl.PollFetches(ctx)
		if ctx.Err() != nil || fs.IsClientClosed() {
			return
		}
		fs.EachRecord(func(r *kgo.Record) {
			p := want[r.Topic][r.Partition]
			if p == nil {
				return
			}
			if p.LastMessage == nil {
				n--
			}
			if p.LastMessage == nil || r.Timestamp.After(*p.LastMessage) {
				t := r.Timestamp.UTC()
				p.LastMessage = &t
			}
		})
	}
}

func lags(ctx context.Context, adm *kadm.Client, c Config) []Lag {
	groups, err := adm.Lag(ctx)
	if err != nil {
		// Often a missing permission. Topics can still be read, and an empty list would say
		// that nobody is behind.
		return []Lag{{Partition: -1, Err: "the consumer groups could not be read: " + err.Error()}}
	}
	var out []Lag
	for _, g := range groups.Sorted() {
		if err := g.Error(); err != nil {
			// Not left out: a group that cannot be read must not look like one without lag.
			out = append(out, Lag{Group: g.Group, State: g.State, Partition: -1, Err: err.Error()})
			continue
		}
		for _, l := range g.Lag.Sorted() {
			if !c.wants(l.Topic) {
				continue
			}
			row := Lag{Group: g.Group, State: g.State, Topic: l.Topic, Partition: l.Partition, EndOffset: l.End.Offset, Lag: l.Lag}
			if l.Commit.At >= 0 {
				at := l.Commit.At
				row.Committed = &at
			}
			if l.Err != nil {
				row.Err = l.Err.Error()
			}
			out = append(out, row)
		}
	}
	return out
}
