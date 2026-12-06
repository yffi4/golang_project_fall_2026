package task

import (
	"fmt"
	"slices"
	"sync"
)

// Store is the storage abstraction used by the Service. Checkpoint 1 has only
// an in-memory implementation; the interface lets later checkpoints add
// synchronization (or another backend) without touching the Service.
//
// Implementations must hand out copies, never references to internal state.
type Store interface {
	Add(t Task) error
	Get(id string) (Task, error)
	Update(t Task) error
	Delete(id string) error
	List() []Task
}

// MemoryStore keeps tasks in a map (lookup by ID) and a slice (insertion order).
// It is safe for concurrent use: mu guards both fields, so worker-pool
// goroutines can Get/Update/List different (or the same) tasks concurrently.
// Every method hands out or stores a Clone, so callers never hold a reference
// into the map, and the lock is only ever held for the map/slice access
// itself, never across task processing.
type MemoryStore struct {
	mu    sync.RWMutex
	tasks map[string]Task
	order []string
}

var _ Store = (*MemoryStore)(nil)

// NewMemoryStore creates an empty store. Pointer receivers are used on
// MemoryStore because its methods mutate the maps and slices it owns.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{tasks: make(map[string]Task)}
}

// Add stores a copy of t. It fails if a task with the same ID already exists.
func (s *MemoryStore) Add(t Task) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.tasks[t.ID]; ok {
		return fmt.Errorf("%w: %s", ErrAlreadyExists, t.ID)
	}
	s.tasks[t.ID] = t.Clone()
	s.order = append(s.order, t.ID)
	return nil
}

// Get returns a copy of the task with the given ID.
func (s *MemoryStore) Get(id string) (Task, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	t, ok := s.tasks[id]
	if !ok {
		return Task{}, fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	return t.Clone(), nil
}

// Update replaces the stored task with a copy of t.
func (s *MemoryStore) Update(t Task) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.tasks[t.ID]; !ok {
		return fmt.Errorf("%w: %s", ErrNotFound, t.ID)
	}
	s.tasks[t.ID] = t.Clone()
	return nil
}

// List returns copies of all tasks in creation order.
func (s *MemoryStore) List() []Task {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Task, 0, len(s.order))
	for _, id := range s.order {
		out = append(out, s.tasks[id].Clone())
	}
	return out
}

// Delete removes the task with the given ID.
func (s *MemoryStore) Delete(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.tasks[id]; !ok {
		return fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	delete(s.tasks, id)
	s.order = slices.DeleteFunc(s.order, func(o string) bool { return o == id })
	return nil
}
