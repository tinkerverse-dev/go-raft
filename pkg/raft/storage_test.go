package raft_test

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/tinkerverse-dev/go-raft/pkg/raft"
)

func TestMemoryAndFileStorageRoundTripAndCorruption(t *testing.T) {
	st := raft.PersistentState{
		CurrentTerm: 3,
		VotedFor:    "n2",
		BaseIndex:   5,
		Log: []raft.LogEntry{
			{Index: 5, Term: 2},
			{Index: 6, Term: 3, Command: "set a=1"},
		},
		SnapshotData: []byte("snap-5"),
	}

	// MemoryStorage
	ms := raft.NewMemoryStorage()
	if _, err := ms.Load(); !errors.Is(err, raft.ErrNoSavedState) {
		t.Fatalf("expected ErrNoSavedState on empty MemoryStorage, got %v", err)
	}
	if err := ms.Save(st); err != nil {
		t.Fatalf("MemoryStorage.Save: %v", err)
	}
	gotM, err := ms.Load()
	if err != nil || gotM.CurrentTerm != 3 || gotM.VotedFor != "n2" || len(gotM.Log) != 2 || string(gotM.SnapshotData) != "snap-5" {
		t.Fatalf("MemoryStorage.Load mismatch: %+v (err=%v)", gotM, err)
	}

	// FileStorage
	path := filepath.Join(t.TempDir(), "state.json")
	fs := raft.NewFileStorage(path)
	if _, err := fs.Load(); !errors.Is(err, raft.ErrNoSavedState) {
		t.Fatalf("expected ErrNoSavedState on missing FileStorage, got %v", err)
	}
	if err := fs.Save(st); err != nil {
		t.Fatalf("FileStorage.Save: %v", err)
	}
	gotF, err := fs.Load()
	if err != nil || gotF.BaseIndex != 5 || gotF.Log[1].Command != "set a=1" {
		t.Fatalf("FileStorage.Load mismatch: %+v (err=%v)", gotF, err)
	}

	// Corrupt JSON must be rejected
	if err := os.WriteFile(path, []byte("{corrupt"), 0o644); err != nil {
		t.Fatalf("write corrupt: %v", err)
	}
	if _, err := fs.Load(); err == nil {
		t.Fatal("expected error loading corrupt JSON")
	}

	// Structurally invalid state (empty log) must be rejected
	if err := os.WriteFile(path, []byte(`{"current_term":1,"base_index":0,"log":[]}`), 0o644); err != nil {
		t.Fatalf("write empty log: %v", err)
	}
	if _, err := fs.Load(); err == nil {
		t.Fatal("expected error loading state with empty log")
	}
	// Non-contiguous log indices must be rejected
	if err := os.WriteFile(path, []byte(`{"current_term":1,"base_index":0,"log":[{"index":0,"term":0},{"index":3,"term":1}]}`), 0o644); err != nil {
		t.Fatalf("write non-contiguous log: %v", err)
	}
	if _, err := fs.Load(); err == nil {
		t.Fatal("expected error loading state with non-contiguous log indices")
	}

	// Concurrent FileStorage saves/loads under -race
	fsConc := raft.NewFileStorage(filepath.Join(t.TempDir(), "conc.json"))
	_ = fsConc.Save(st)
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(term int) {
			defer wg.Done()
			for i := 0; i < 8; i++ {
				s := st
				s.CurrentTerm = term + i
				if err := fsConc.Save(s); err != nil {
					t.Errorf("Save: %v", err)
				}
				if _, err := fsConc.Load(); err != nil {
					t.Errorf("Load: %v", err)
				}
			}
		}(g + 1)
	}
	wg.Wait()
}
