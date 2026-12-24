// Package sqltext looks at SQL text without running it: how many statements it holds,
// and which keywords appear outside quotes and comments.
package sqltext

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
)

// Split splits on semicolons outside quotes and comments. Comments are dropped. Quotes
// close the standard SQL way: a doubled quote stays inside.
func Split(q string) []string { return split(q, false) }

// split with backslash set also reads \' inside quotes as an escaped quote, the way
// Redshift, Snowflake, Spark and MySQL do.
func split(q string, backslash bool) []string {
	var parts []string
	var b strings.Builder
	for i := 0; i < len(q); i++ {
		c := q[i]
		switch {
		case c == '\'' || c == '"' || c == '`':
			j := i + 1
			for j < len(q) {
				if backslash && q[j] == '\\' {
					j += 2
					continue
				}
				if q[j] == c {
					if j+1 < len(q) && q[j+1] == c {
						j += 2
						continue
					}
					break
				}
				j++
			}
			b.WriteString(q[i:min(j+1, len(q))])
			i = j
		case c == '-' && i+1 < len(q) && q[i+1] == '-':
			for i < len(q) && q[i] != '\n' {
				i++
			}
			b.WriteByte(' ')
		case c == '/' && i+1 < len(q) && q[i+1] == '*':
			end := strings.Index(q[i+2:], "*/")
			if end < 0 {
				i = len(q)
			} else {
				i += end + 3
			}
			b.WriteByte(' ')
		case c == ';':
			parts = append(parts, b.String())
			b.Reset()
		default:
			b.WriteByte(c)
		}
	}
	return append(parts, b.String())
}

// Count counts the non-empty statements in q, the way Split cuts them.
func Count(q string) int {
	n := 0
	for _, part := range Split(q) {
		if strings.TrimSpace(part) != "" {
			n++
		}
	}
	return n
}

var (
	quoted          = regexp.MustCompile("'(?:[^']|'')*'|\"(?:[^\"]|\"\")*\"|`(?:[^`]|``)*`")
	quotedBackslash = regexp.MustCompile("'(?:[^'\\\\]|\\\\.|'')*'|\"(?:[^\"\\\\]|\\\\.|\"\")*\"|`(?:[^`]|``)*`")
)

// Words returns the lower-case bare words of q, with comments, string literals and
// quoted identifiers removed, so a word inside 'text' or "a name" never counts.
func Words(q string) []string { return words(q, false) }

func words(q string, backslash bool) []string {
	re := quoted
	if backslash {
		re = quotedBackslash
	}
	var out []string
	for _, part := range split(q, backslash) {
		part = re.ReplaceAllString(part, " ")
		for _, w := range wordRe.FindAllString(part, -1) {
			out = append(out, strings.ToLower(w))
		}
	}
	return out
}

var wordRe = regexp.MustCompile(`[A-Za-z_][A-Za-z0-9_$]*`)

// ErrNotReadOnly is returned for anything but one read-only statement.
var ErrNotReadOnly = errors.New("only one read-only statement (SELECT, WITH, SHOW, DESCRIBE or EXPLAIN) is allowed")

var leading = []string{"select", "with", "show", "describe", "desc", "explain", "values", "table"}

// Words that change data, schema or grants, or write files. Any of them outside quotes
// and comments refuses the query, even inside a WITH, a subquery or EXPLAIN ANALYZE.
// Transaction and session statements (BEGIN, SET, ...) are already refused because the
// statement must start with a read-only keyword.
var writes = []string{
	"insert", "update", "delete", "merge", "upsert", "create", "drop", "alter", "truncate",
	"rename", "grant", "revoke", "copy", "unload", "into", "call", "execute", "prepare",
	"deallocate", "refresh", "vacuum", "analyze",
}

// CheckReadOnly accepts exactly one statement that starts with a read-only keyword and has
// no writing keyword anywhere. The READ ONLY transaction is the second line of defence.
// Engines differ on whether a backslash escapes a quote ('a\” is one string in Spark and
// Redshift, and a string followed by a quote in Trino), so the text must pass read both ways:
// otherwise a write could hide in what one reading takes for a string.
func CheckReadOnly(q string) error {
	if err := checkReadOnly(q, false); err != nil {
		return err
	}
	return checkReadOnly(q, true)
}

// HasWrite reports whether a word that changes data, schema or grants, or writes files,
// appears outside quotes and comments in either reading of backslashes. Engines that bind
// names before they say what kind of statement a query is (DuckDB reports "not a table"
// for an INSERT into a source view) use it to name such a query a refusal, not an error.
func HasWrite(q string) bool {
	for _, backslash := range []bool{false, true} {
		for _, w := range words(q, backslash) {
			if slices.Contains(writes, w) {
				return true
			}
		}
	}
	return false
}

func checkReadOnly(q string, backslash bool) error {
	n := 0
	for _, part := range split(q, backslash) {
		if strings.TrimSpace(part) != "" {
			n++
		}
	}
	if n != 1 {
		return ErrNotReadOnly
	}
	words := words(q, backslash)
	if len(words) == 0 || !slices.Contains(leading, words[0]) {
		return ErrNotReadOnly
	}
	for _, w := range words {
		if slices.Contains(writes, w) {
			return fmt.Errorf("%w (found %s)", ErrNotReadOnly, strings.ToUpper(w))
		}
	}
	return nil
}
