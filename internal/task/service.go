package task

import (
	"fmt"

	"sis/internal/analyzer"
)

// Service implements the use cases: create, get, process and list tasks.
// It depends on two interfaces (Store and analyzer.Processor), not on
// concrete types.
type Service struct {
	store     Store
	processor analyzer.Processor
	nextID    int
}

// NewService wires a Service from its dependencies.
func NewService(store Store, processor analyzer.Processor) *Service {
	return &Service{store: store, processor: processor, nextID: 1}
}

// Create validates the input, assigns a unique ID and stores a new pending task.
func (s *Service) Create(input string) (Task, error) {
	if err := s.processor.Validate(input); err != nil {
		return Task{}, fmt.Errorf("%w: %w", ErrInvalidInput, err)
	}
	t := New(fmt.Sprintf("task-%d", s.nextID), input)
	if err := s.store.Add(t); err != nil {
		return Task{}, err
	}
	s.nextID++ // consumed only after a successful Add
	return t, nil
}

// Get returns a copy of the task with the given ID.
func (s *Service) Get(id string) (Task, error) {
	return s.store.Get(id)
}

// List returns copies of all tasks in creation order.
func (s *Service) List() []Task {
	return s.store.List()
}

// Process runs the task through its lifecycle:
// pending -> processing -> completed (or failed if the processor returns an error).
// Processing a task that is not pending is an invalid operation.
func (s *Service) Process(id string) (Task, error) {
	t, err := s.store.Get(id)
	if err != nil {
		return Task{}, err
	}

	if err := t.Start(); err != nil {
		return t, err
	}
	if err := s.store.Update(t); err != nil {
		return t, err
	}

	res, procErr := s.processor.Process(t.Input)
	if procErr != nil {
		if err := t.Fail(procErr); err != nil {
			return t, err
		}
		if err := s.store.Update(t); err != nil {
			return t, err
		}
		return t, fmt.Errorf("processing %s: %w", id, procErr)
	}

	if err := t.Complete(res); err != nil {
		return t, err
	}
	if err := s.store.Update(t); err != nil {
		return t, err
	}
	return t.Clone(), nil
}
