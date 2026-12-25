// Package audit keeps a local record of every data access fons makes: who asked (the
// command line or an MCP client), which sources, what SQL, how many rows, how long, and
// whether it ran or was refused. One JSON object per line, appended; fons never sends it
// anywhere.
//
//	FONS_AUDIT=off             keep no record
//	FONS_AUDIT=/path/file      write there instead of ~/.local/state/fons/audit.jsonl
//	FONS_AUDIT_SQL=hash        keep a SHA-256 of the SQL instead of its text
package audit

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/Meerkatia/fons/internal/engine"
)

// Outcomes.
const (
	OK      = "ok"
	Refused = "refused" // a policy or the read-only rule stopped it before it ran
	Failed  = "error"
)

// Entry is one line of the record.
type Entry struct {
	Time    time.Time `json:"time"`
	Surface string    `json:"surface"`          // cli, mcp (stdio) or mcp-http
	Client  string    `json:"client,omitempty"` // the MCP client's name and version
	User    string    `json:"user,omitempty"`   // who signed in, on a remote server
	Command string    `json:"command"`          // sql, peek, pull, tables; or the MCP tool
	Sources []string  `json:"sources,omitempty"`
	Target  string    `json:"target,omitempty"` // the table of peek, describe or tables
	SQL     string    `json:"sql,omitempty"`
	SQLHash string    `json:"sql_sha256,omitempty"`
	Rows    *int64    `json:"rows,omitempty"`
	// Snapshots are the Iceberg table versions the answer was read from, so it can be
	// read again later: <table> AT (VERSION => <snapshot_id>).
	Snapshots []engine.Snapshot `json:"snapshots,omitempty"`
	Ms        int64             `json:"ms"`
	Outcome   string            `json:"outcome"`
	Reason    string            `json:"reason,omitempty"`
}

// Path is where the record is kept, or "" when FONS_AUDIT=off.
func Path() (string, error) {
	v := strings.TrimSpace(os.Getenv("FONS_AUDIT"))
	switch strings.ToLower(v) {
	case "off", "0", "false", "no":
		return "", nil
	case "":
	default:
		return v, nil
	}
	dir := os.Getenv("XDG_STATE_HOME")
	if dir == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", err
		}
		dir = filepath.Join(home, ".local", "state")
	}
	return filepath.Join(dir, "fons", "audit.jsonl"), nil
}

// Outcome names what an error means for the record.
func Outcome(err error) string {
	if err == nil {
		return OK
	}
	msg := err.Error()
	for _, s := range []string{"policy of source", "only a single SELECT", "read-only"} {
		if strings.Contains(msg, s) {
			return Refused
		}
	}
	return Failed
}

// Finish fills the outcome, duration and SQL form, hides the secrets, and appends the
// entry. A record that cannot be written is reported, not fatal.
func Finish(e Entry, start time.Time, err error, secrets []string) error {
	e.Time = start.UTC()
	e.Ms = time.Since(start).Milliseconds()
	e.Outcome = Outcome(err)
	if err != nil {
		e.Reason = err.Error()
	}
	for _, s := range secrets {
		if s == "" {
			continue
		}
		e.SQL = strings.ReplaceAll(e.SQL, s, "•••")
		e.Reason = strings.ReplaceAll(e.Reason, s, "•••")
	}
	if e.SQL != "" && strings.EqualFold(os.Getenv("FONS_AUDIT_SQL"), "hash") {
		sum := sha256.Sum256([]byte(e.SQL))
		e.SQLHash, e.SQL = hex.EncodeToString(sum[:]), ""
	}
	return Append(e)
}

// Append writes one entry. The file and its folder are private to the user.
func Append(e Entry) error {
	path, err := Path()
	if err != nil || path == "" {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return fmt.Errorf("audit record: %w", err)
	}
	b, err := json.Marshal(e)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("audit record: %w", err)
	}
	defer f.Close()
	// One write per line, so lines from concurrent fons processes do not interleave.
	if _, err := f.Write(append(b, '\n')); err != nil {
		return fmt.Errorf("audit record: %w", err)
	}
	return nil
}

// Filter picks entries for fons log.
type Filter struct {
	Source  string
	Since   time.Time
	Outcome string
	Surface string
	User    string
}

func (f Filter) match(e Entry) bool {
	if !f.Since.IsZero() && e.Time.Before(f.Since) {
		return false
	}
	if f.Outcome != "" && e.Outcome != f.Outcome {
		return false
	}
	if f.Surface != "" && e.Surface != f.Surface {
		return false
	}
	if f.User != "" && !strings.EqualFold(e.User, f.User) {
		return false
	}
	if f.Source != "" {
		for _, s := range e.Sources {
			if s == f.Source {
				return true
			}
		}
		return false
	}
	return true
}

// Read returns the last n matching entries (all when n <= 0), oldest first.
// Lines that do not parse are skipped.
func Read(r io.Reader, f Filter, n int) ([]Entry, error) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64*1024), 16*1024*1024)
	var out []Entry
	for sc.Scan() {
		var e Entry
		if json.Unmarshal(sc.Bytes(), &e) != nil || !f.match(e) {
			continue
		}
		out = append(out, e)
		if n > 0 && len(out) > n {
			out = out[1:]
		}
	}
	return out, sc.Err()
}

// ErrNoRecord is returned by Open when there is nothing recorded yet.
var ErrNoRecord = errors.New("no audit record yet")

// Open opens the record for reading.
func Open() (*os.File, string, error) {
	path, err := Path()
	if err != nil {
		return nil, "", err
	}
	if path == "" {
		return nil, "", errors.New("FONS_AUDIT=off: fons keeps no record")
	}
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, path, ErrNoRecord
	}
	return f, path, err
}
