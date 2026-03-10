package store

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"minidynamo/internal/vectorclock"
)

var ErrNotFound = errors.New("not found")

type Version struct {
	Value     string            `json:"value"`
	Clock     vectorclock.Clock `json:"clock"`
	Timestamp int64             `json:"timestamp"`
	Tombstone bool              `json:"tombstone"`
}

type Store interface {
	Get(key string) ([]Version, bool)
	Put(key string, versions []Version) error
	Keys() []string
	Digest() string
	RangeDigest(prefix string) string
}

type Memory struct {
	mu   sync.RWMutex
	data map[string][]Version
	path string
}

func NewMemory(path string) (*Memory, error) {
	m := &Memory{data: map[string][]Version{}, path: path}
	if path == "" {
		return m, nil
	}
	b, err := os.ReadFile(path)
	if err == nil && len(b) > 0 {
		if err := json.Unmarshal(b, &m.data); err != nil {
			return nil, err
		}
	}
	return m, nil
}

func NewVersion(value string, clock vectorclock.Clock, tombstone bool) Version {
	return Version{Value: value, Clock: clock.Clone(), Timestamp: time.Now().UnixNano(), Tombstone: tombstone}
}

func (m *Memory) Get(key string) ([]Version, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	versions, ok := m.data[key]
	if !ok {
		return nil, false
	}
	return cloneVersions(versions), true
}

func (m *Memory) Put(key string, versions []Version) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	existing := m.data[key]
	m.data[key] = MergeVersions(existing, versions)
	return m.persistLocked()
}

func (m *Memory) Keys() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	keys := make([]string, 0, len(m.data))
	for k := range m.data {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func (m *Memory) Digest() string {
	return m.RangeDigest("")
}

func (m *Memory) RangeDigest(prefix string) string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	keys := make([]string, 0, len(m.data))
	for k := range m.data {
		if prefix == "" || len(k) >= len(prefix) && k[:len(prefix)] == prefix {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	h := sha256.New()
	for _, k := range keys {
		h.Write([]byte(k))
		for _, v := range m.data[k] {
			h.Write([]byte(vectorclock.Canonical(v.Clock)))
			h.Write([]byte(v.Value))
			if v.Tombstone {
				h.Write([]byte{1})
			} else {
				h.Write([]byte{0})
			}
		}
	}
	return hex.EncodeToString(h.Sum(nil))
}

func (m *Memory) persistLocked() error {
	if m.path == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(m.path), 0755); err != nil {
		return err
	}
	b, err := json.MarshalIndent(m.data, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(m.path, b, 0644)
}

func MergeVersions(existing, incoming []Version) []Version {
	all := append(cloneVersions(existing), cloneVersions(incoming)...)
	out := make([]Version, 0, len(all))
	for i, candidate := range all {
		dominated := false
		duplicate := false
		for j, other := range all {
			if i == j {
				continue
			}
			rel := vectorclock.Compare(candidate.Clock, other.Clock)
			if rel == vectorclock.Before {
				dominated = true
				break
			}
			if rel == vectorclock.Equal && candidate.Value == other.Value && candidate.Tombstone == other.Tombstone && j < i {
				duplicate = true
				break
			}
		}
		if !dominated && !duplicate {
			out = append(out, candidate)
		}
	}
	sort.Slice(out, func(i, j int) bool { return vectorclock.Canonical(out[i].Clock) < vectorclock.Canonical(out[j].Clock) })
	return out
}

func cloneVersions(in []Version) []Version {
	out := make([]Version, len(in))
	for i, v := range in {
		out[i] = v
		out[i].Clock = v.Clock.Clone()
	}
	return out
}
