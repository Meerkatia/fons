package mcp

import (
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/Meerkatia/fons/internal/engine"
	"github.com/Meerkatia/fons/internal/output"
)

// peekCell is the longest a cell of peek shows in compact form: a sample row is for
// seeing what a column holds, and long text (user agents, descriptions, JSON) costs
// tokens on every call without telling the agent more.
const peekCell = 80

// compact renders a tool result as tab-separated text with one header line and a short
// footer: the same rows as the JSON form in fewer tokens, since no value is quoted and
// no key or bracket repeats.
func compact(tool string, v any) string {
	switch m := v.(type) {
	case map[string]any:
		if cols, ok := m["columns"].([]string); ok {
			return table(tool, cols, m)
		}
		if srcs, ok := m["sources"]; ok {
			return sources(srcs)
		}
	}
	return fmt.Sprint(v)
}

func table(tool string, cols []string, m map[string]any) string {
	var b strings.Builder
	b.WriteString(strings.Join(cols, "\t"))
	b.WriteByte('\n')
	rows, _ := m["rows"].([][]any)
	for _, r := range rows {
		for i, v := range r {
			if i > 0 {
				b.WriteByte('\t')
			}
			s := cell(value(v))
			if tool == "peek" && utf8.RuneCountInString(s) > peekCell {
				s = string([]rune(s)[:peekCell-1]) + "…"
			}
			b.WriteString(s)
		}
		b.WriteByte('\n')
	}
	n := len(rows)
	word := "rows"
	if n == 1 {
		word = "row"
	}
	foot := []string{fmt.Sprintf("%d %s", n, word)}
	if t, _ := m["truncated"].(bool); t {
		foot = append(foot, "cut at the row cap; aggregate in SQL, or pass a larger max_rows")
	}
	if masked, ok := m["masked_columns"].([]string); ok && len(masked) > 0 {
		foot = append(foot, "masked: "+strings.Join(masked, ", "))
	}
	if tool == "peek" {
		foot = append(foot, fmt.Sprintf("long text cut to %d characters", peekCell))
	}
	if snaps, ok := m["as_of"].([]engine.Snapshot); ok {
		for _, s := range snaps {
			foot = append(foot, s.String())
		}
	}
	b.WriteString("(" + strings.Join(foot, "; ") + ")")
	return b.String()
}

// value prints numbers in plain decimal, never 1.2e+06, so an agent reads them as written.
func value(v any) string {
	switch x := v.(type) {
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64)
	case float32:
		return strconv.FormatFloat(float64(x), 'f', -1, 32)
	}
	return output.Text(v)
}

// cell keeps one value on one line, so tabs and newlines in data cannot shift columns.
func cell(s string) string {
	if !strings.ContainsAny(s, "\t\n\r") {
		return s
	}
	return strings.NewReplacer("\t", " ", "\r\n", `\n`, "\n", `\n`, "\r", `\n`).Replace(s)
}

func sources(v any) string {
	var b strings.Builder
	b.WriteString("name\tkind\twhere")
	if list, ok := v.([]sourceInfo); ok {
		for _, s := range list {
			where := "local (DuckDB SQL, no source arg)"
			if s.Remote {
				where = "remote (pass source, its own SQL)"
			}
			fmt.Fprintf(&b, "\n%s\t%s\t%s", s.Name, s.Kind, where)
		}
	}
	return b.String()
}
