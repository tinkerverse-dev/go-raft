package raft

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
)

// Storage persists Raft term, vote, log, and snapshot metadata across crashes.
type Storage interface {
	Save(state PersistentState) error
	Load() (PersistentState, error)
}

// ErrNoSavedState indicates storage has not been initialized yet.
var ErrNoSavedState = errors.New("no saved raft state")

func validateState(st PersistentState) error {
	if st.CurrentTerm < 0 {
		return fmt.Errorf("corrupt raft state: negative term %d", st.CurrentTerm)
	}
	if st.BaseIndex < 0 {
		return fmt.Errorf("corrupt raft state: negative base index %d", st.BaseIndex)
	}
	if len(st.Log) == 0 {
		return errors.New("corrupt raft state: empty log without sentinel")
	}
	if st.Log[0].Index != st.BaseIndex {
		return fmt.Errorf("corrupt raft state: sentinel index %d != base index %d", st.Log[0].Index, st.BaseIndex)
	}
	for i, e := range st.Log {
		if e.Index != st.BaseIndex+i {
			return fmt.Errorf("corrupt raft state: log[%d] index %d != expected %d", i, e.Index, st.BaseIndex+i)
		}
	}
	return nil
}

// MemoryStorage stores serialized state in memory for cluster simulations.
type MemoryStorage struct {
	mu   sync.Mutex
	data []byte
}

// NewMemoryStorage returns an empty in-memory Storage.
func NewMemoryStorage() *MemoryStorage {
	return &MemoryStorage{}
}

func (m *MemoryStorage) Save(state PersistentState) error {
	raw, err := json.Marshal(state)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.data = raw
	return nil
}

func (m *MemoryStorage) Load() (PersistentState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.data) == 0 {
		return PersistentState{}, ErrNoSavedState
	}
	var st PersistentState
	if err := json.Unmarshal(m.data, &st); err != nil {
		return PersistentState{}, err
	}
	if err := validateState(st); err != nil {
		return PersistentState{}, err
	}
	return st, nil
}

// FileStorage persists Raft state atomically using temp file + fsync + rename.
type FileStorage struct {
	mu   sync.Mutex
	path string
}

// NewFileStorage creates a durable file-backed Storage at path.
func NewFileStorage(path string) *FileStorage {
	return &FileStorage{path: path}
}

func (f *FileStorage) Save(state PersistentState) error {
	raw, err := json.Marshal(state)
	if err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	tmp := f.path + ".tmp"
	file, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := file.Write(raw); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, f.path)
}

func (f *FileStorage) Load() (PersistentState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	raw, err := os.ReadFile(f.path)
	if err != nil {
		if os.IsNotExist(err) {
			return PersistentState{}, ErrNoSavedState
		}
		return PersistentState{}, err
	}
	var st PersistentState
	if err := json.Unmarshal(raw, &st); err != nil {
		return PersistentState{}, err
	}
	if err := validateState(st); err != nil {
		return PersistentState{}, err
	}
	return st, nil
}
