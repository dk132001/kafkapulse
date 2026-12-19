package kafka

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
)

type persistedClusters struct {
	ActiveID string           `json:"activeId"`
	Profiles []ClusterProfile `json:"profiles"`
}

// ClusterStore persists Kafka cluster profiles atomically to a JSON file.
type ClusterStore struct {
	path string
	mu   sync.Mutex
}

// NewClusterStore creates a JSON-backed store at the given file path.
func NewClusterStore(path string) *ClusterStore {
	return &ClusterStore{path: path}
}

// Load reads saved cluster profiles and the active cluster ID from disk.
func (cs *ClusterStore) Load() (string, []ClusterProfile, error) {
	if cs == nil || cs.path == "" {
		return "", nil, nil
	}
	cs.mu.Lock()
	defer cs.mu.Unlock()

	raw, err := os.ReadFile(cs.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", nil, nil
		}
		return "", nil, err
	}
	if len(raw) == 0 {
		return "", nil, nil
	}

	var data persistedClusters
	if err := json.Unmarshal(raw, &data); err != nil {
		return "", nil, err
	}
	return data.ActiveID, data.Profiles, nil
}

// Save writes cluster profiles atomically using a temporary file and rename.
func (cs *ClusterStore) Save(activeID string, profiles []ClusterProfile) error {
	if cs == nil || cs.path == "" {
		return nil
	}
	cs.mu.Lock()
	defer cs.mu.Unlock()

	dir := filepath.Dir(cs.path)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}

	payload := persistedClusters{
		ActiveID: activeID,
		Profiles: make([]ClusterProfile, len(profiles)),
	}
	for i, p := range profiles {
		p.Active = p.ID == activeID
		payload.Profiles[i] = p
	}

	encoded, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		return err
	}

	tmp, err := os.CreateTemp(dir, ".clusters-*.json.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()

	if _, err := tmp.Write(append(encoded, '\n')); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, cs.path); err != nil {
		return err
	}
	cleanup = false
	return nil
}
