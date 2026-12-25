package engine

import (
	"context"
	"database/sql/driver"
	"fmt"
	"strings"

	duckdb "github.com/duckdb/duckdb-go/v2"

	"github.com/Meerkatia/fons/internal/config"
	"github.com/Meerkatia/fons/internal/kafka"
)

// A kafka source is read once, when it is attached, into in-memory tables. From there on
// it is a database like any other: SQL, joins with other sources, policies, masking and
// the audit record work as they do everywhere else. What could not be read is NULL with
// the reason in error, never a zero.
const (
	kafkaTables = `CREATE TABLE %[1]s.main.partitions (topic VARCHAR, "partition" INTEGER, leader INTEGER, replicas INTEGER, start_offset BIGINT, end_offset BIGINT, messages BIGINT, last_message_at TIMESTAMPTZ, error VARCHAR);
CREATE TABLE %[1]s.main.consumer_lag (consumer_group VARCHAR, state VARCHAR, topic VARCHAR, "partition" INTEGER, committed_offset BIGINT, end_offset BIGINT, lag BIGINT, error VARCHAR)`
	kafkaTopics = `CREATE TABLE %[1]s.main.topics AS SELECT topic, count("partition")::INTEGER AS partitions, max(replicas) AS replicas,
CASE WHEN count(error) = 0 THEN sum(messages)::BIGINT END AS messages, max(last_message_at) AS last_message_at, min(error) AS error
FROM %[1]s.main.partitions GROUP BY topic ORDER BY topic`
)

func (e *Engine) attachKafka(ctx context.Context, src config.Entry) error {
	loc, err := config.ExpandEntry(src)
	if err != nil {
		return err
	}
	c, err := kafka.Parse(loc)
	if err != nil {
		return err
	}
	st, err := kafka.Read(ctx, c)
	if err != nil {
		return err
	}
	var parts, lags [][]driver.Value
	for _, p := range st.Partitions {
		row := []driver.Value{p.Topic, nil, nil, nil, nil, nil, nil, nil, orNull(p.Err)}
		if p.Partition >= 0 {
			row[1], row[2], row[3] = p.Partition, p.Leader, int32(p.Replicas)
		}
		if p.Err == "" {
			row[4], row[5], row[6] = p.StartOffset, p.EndOffset, p.EndOffset-p.StartOffset
		}
		if p.LastMessage != nil {
			row[7] = *p.LastMessage
		}
		parts = append(parts, row)
	}
	for _, l := range st.Lags {
		row := []driver.Value{orNull(l.Group), orNull(l.State), orNull(l.Topic), nil, nil, nil, nil, orNull(l.Err)}
		if l.Partition >= 0 {
			row[3] = l.Partition
		}
		if l.Committed != nil {
			row[4] = *l.Committed
		}
		if l.Err == "" {
			row[5], row[6] = l.EndOffset, l.Lag
		}
		lags = append(lags, row)
	}
	name := ident(src.Name)
	if _, err := e.db.ExecContext(ctx, "ATTACH ':memory:' AS "+name); err != nil {
		return err
	}
	if _, err := e.db.ExecContext(ctx, fmt.Sprintf(kafkaTables, name)); err != nil {
		return err
	}
	if err := e.fill(ctx, src.Name, "partitions", parts); err != nil {
		return err
	}
	if err := e.fill(ctx, src.Name, "consumer_lag", lags); err != nil {
		return err
	}
	_, err = e.db.ExecContext(ctx, fmt.Sprintf(kafkaTopics, name))
	return err
}

// fill appends rows to a table fons just made in an attached in-memory database.
func (e *Engine) fill(ctx context.Context, catalog, table string, rows [][]driver.Value) error {
	conn, err := e.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	return conn.Raw(func(dc any) error {
		c, ok := dc.(driver.Conn)
		if !ok {
			return fmt.Errorf("unexpected driver connection %T", dc)
		}
		a, err := duckdb.NewAppender(c, catalog, "main", table)
		if err != nil {
			return err
		}
		for _, r := range rows {
			if err := a.AppendRow(r...); err != nil {
				a.Close()
				return err
			}
		}
		return a.Close()
	})
}

func orNull(s string) driver.Value {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	return s
}
