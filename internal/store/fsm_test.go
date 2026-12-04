package store

import (
	"bytes"
	"encoding/json"
	"io"
	"testing"

	"github.com/hashicorp/raft"
)

func TestApplyPutAndSnapshotRestore(t *testing.T) {
	fsm := NewFSM()
	payload, err := json.Marshal(Command{Operation: "PUT", Key: "course", Value: "distributed-systems"})
	if err != nil {
		t.Fatal(err)
	}
	response := fsm.Apply(&raft.Log{Index: 7, Data: payload})
	if _, ok := response.(ApplyResult); !ok {
		t.Fatalf("expected ApplyResult, got %T", response)
	}
	if value, ok := fsm.Get("course"); !ok || value != "distributed-systems" {
		t.Fatalf("unexpected FSM value: %q, found=%v", value, ok)
	}
	if _, index := fsm.State(); index != 7 {
		t.Fatalf("expected FSM index 7, got %d", index)
	}

	snapshot, err := fsm.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	sink := &memorySink{}
	if err := snapshot.Persist(sink); err != nil {
		t.Fatal(err)
	}
	restored := NewFSM()
	if err := restored.Restore(io.NopCloser(bytes.NewReader(sink.data))); err != nil {
		t.Fatal(err)
	}
	if value, ok := restored.Get("course"); !ok || value != "distributed-systems" {
		t.Fatalf("snapshot restore lost key: %q, found=%v", value, ok)
	}
	if _, index := restored.State(); index != 7 {
		t.Fatalf("expected restored index 7, got %d", index)
	}
}

type memorySink struct {
	data   []byte
	closed bool
}

func (s *memorySink) ID() string                  { return "test-snapshot" }
func (s *memorySink) Write(p []byte) (int, error) { s.data = append(s.data, p...); return len(p), nil }
func (s *memorySink) Close() error                { s.closed = true; return nil }
func (s *memorySink) Cancel() error               { return nil }
