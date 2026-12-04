package store

import (
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"sync"

	"github.com/hashicorp/raft"
)

// Command is the only state-changing operation replicated through the Raft log.
type Command struct {
	Operation string `json:"operation"`
	Key       string `json:"key"`
	Value     string `json:"value"`
}

// ApplyResult is returned to the client after the Raft entry has been committed.
type ApplyResult struct {
	Key   string `json:"key"`
	Value string `json:"value"`
	Index uint64 `json:"index"`
}

// FSM is the deterministic state machine replicated on all three nodes.
type FSM struct {
	mu    sync.RWMutex
	items map[string]string
	index uint64
}

func NewFSM() *FSM {
	return &FSM{items: make(map[string]string)}
}

func (f *FSM) Apply(log *raft.Log) interface{} {
	var command Command
	if err := json.Unmarshal(log.Data, &command); err != nil {
		return fmt.Errorf("decode raft command: %w", err)
	}
	if command.Operation != "PUT" || command.Key == "" {
		return fmt.Errorf("invalid command: operation must be PUT and key must not be empty")
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	f.items[command.Key] = command.Value
	f.index = log.Index
	return ApplyResult{Key: command.Key, Value: command.Value, Index: log.Index}
}

func (f *FSM) Get(key string) (string, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	value, ok := f.items[key]
	return value, ok
}

func (f *FSM) State() (map[string]string, uint64) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	copyOfItems := make(map[string]string, len(f.items))
	for key, value := range f.items {
		copyOfItems[key] = value
	}
	return copyOfItems, f.index
}

func (f *FSM) Snapshot() (raft.FSMSnapshot, error) {
	items, index := f.State()
	return &snapshot{items: items, index: index}, nil
}

func (f *FSM) Restore(reader io.ReadCloser) error {
	defer reader.Close()
	var saved snapshotData
	if err := json.NewDecoder(reader).Decode(&saved); err != nil {
		return fmt.Errorf("decode snapshot: %w", err)
	}
	if saved.Items == nil {
		saved.Items = make(map[string]string)
	}
	f.mu.Lock()
	f.items = saved.Items
	f.index = saved.Index
	f.mu.Unlock()
	return nil
}

type snapshotData struct {
	Items map[string]string `json:"items"`
	Index uint64            `json:"index"`
}

type snapshot struct {
	items map[string]string
	index uint64
}

func (s *snapshot) Persist(sink raft.SnapshotSink) error {
	keys := make([]string, 0, len(s.items))
	for key := range s.items {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	ordered := make(map[string]string, len(s.items))
	for _, key := range keys {
		ordered[key] = s.items[key]
	}

	if err := json.NewEncoder(sink).Encode(snapshotData{Items: ordered, Index: s.index}); err != nil {
		_ = sink.Cancel()
		return fmt.Errorf("write snapshot: %w", err)
	}
	return sink.Close()
}

func (s *snapshot) Release() {}
