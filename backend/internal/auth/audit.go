package auth

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"time"
)

const maxAuditEntries = 250

type AuditEntry struct {
	Timestamp string `json:"timestamp"`
	Actor     string `json:"actor"`
	Role      string `json:"role"`
	Method    string `json:"method"`
	Path      string `json:"path"`
	Action    string `json:"action"`
	Status    int    `json:"status"`
	Source    string `json:"source"`
}

type AuditLogger struct {
	mu      sync.RWMutex
	path    string
	entries []AuditEntry
}

func NewAuditLogger(path string) *AuditLogger {
	al := &AuditLogger{path: path}
	al.loadExisting()
	return al
}

func (a *AuditLogger) loadExisting() {
	if a.path == "" {
		return
	}
	f, err := os.Open(a.path)
	if err != nil {
		return
	}
	defer f.Close()

	var loaded []AuditEntry
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		var entry AuditEntry
		if err := json.Unmarshal(scanner.Bytes(), &entry); err == nil {
			loaded = append(loaded, entry)
		}
	}
	if len(loaded) > maxAuditEntries {
		loaded = loaded[len(loaded)-maxAuditEntries:]
	}
	a.entries = loaded
}

func (a *AuditLogger) Record(entry AuditEntry) {
	if entry.Timestamp == "" {
		entry.Timestamp = time.Now().UTC().Format(time.RFC3339)
	}

	a.mu.Lock()
	a.entries = append(a.entries, entry)
	if len(a.entries) > maxAuditEntries {
		a.entries = a.entries[len(a.entries)-maxAuditEntries:]
	}
	path := a.path
	a.mu.Unlock()

	if path == "" {
		return
	}
	dir := filepath.Dir(path)
	if dir != "" && dir != "." {
		_ = os.MkdirAll(dir, 0o755)
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return
	}
	defer f.Close()
	if line, err := json.Marshal(entry); err == nil {
		_, _ = f.Write(append(line, '\n'))
	}
}

func (a *AuditLogger) Recent(limit int) []AuditEntry {
	if limit <= 0 || limit > maxAuditEntries {
		limit = 100
	}
	a.mu.RLock()
	defer a.mu.RUnlock()

	n := len(a.entries)
	if n == 0 {
		return []AuditEntry{}
	}
	if limit > n {
		limit = n
	}
	out := make([]AuditEntry, 0, limit)
	for i := n - 1; i >= n-limit; i-- {
		out = append(out, a.entries[i])
	}
	return out
}
