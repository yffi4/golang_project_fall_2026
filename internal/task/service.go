package task

import (
	"context"
	"fmt"
	"sync/atomic"

	"sis/internal/analyzer"
)

// Service implements the use cases: create, get, process and list tasks.
// It depends on two interfaces (Store and analyzer.Processor), not on
// concrete types.
type Service struct {
	store     Store
	processor analyzer.Processor
	nextID    atomic.Int64 // allocated with Add, so concurrent Create calls never see the same ID
}

// NewService wires a Service from its dependencies.
func NewService(store Store, processor analyzer.Processor) *Service {
	return &Service{store: store, processor: processor}
}

// Create validates the input, assigns a unique ID and stores a new pending task.
// Safe to call from multiple goroutines concurrently.
func (s *Service) Create(input string) (Task, error) {
	if err := s.processor.Validate(input); err != nil {
		return Task{}, fmt.Errorf("%w: %w", ErrInvalidInput, err)
	}
	id := s.nextID.Add(1) // reserve the ID first: two concurrent Creates must never collide
	t := New(fmt.Sprintf("task-%d", id), input)
	if err := s.store.Add(t); err != nil {
		return Task{}, err
	}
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

// Delete removes a task that is still pending (for example because it could
// not be handed to the worker pool). Other states are an invalid operation.
func (s *Service) Delete(id string) error {
	t, err := s.store.Get(id)
	if err != nil {
		return err
	}
	if t.Status != StatusPending {
		return fmt.Errorf("%w: cannot delete %s task", ErrInvalidTransition, t.Status)
	}
	return s.store.Delete(id)
}

// Process runs the task through its lifecycle:
// pending -> processing -> completed (or failed if the processor returns an error).
// Processing a task that is not pending is an invalid operation.
func (s *Service) Process(id string) (Task, error) {
	return s.ProcessContext(context.Background(), id)
}

// ProcessContext is Process with cancellation. If ctx is canceled or its
// deadline expires while the task is processing, the task is moved to Failed
// (with the context error as its reason) and the returned error wraps
// ctx.Err(); it is never marked Completed in that case.
func (s *Service) ProcessContext(ctx context.Context, id string) (Task, error) {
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

	var (
		res     analyzer.Result
		procErr error
	)
	if cp, ok := s.processor.(analyzer.ContextProcessor); ok {
		res, procErr = cp.ProcessContext(ctx, t.Input)
	} else {
		res, procErr = s.processor.Process(t.Input)
	}
	// A processor that ignores ctx may still have finished "successfully"
	// after the deadline; treat that as canceled rather than completed.
	if procErr == nil {
		procErr = ctx.Err()
	}
	if procErr != nil {
		if err := t.Fail(procErr); err != nil {
			return t, err
		}
		if err := s.store.Update(t); err != nil {
			return t, err
		}
		return t.Clone(), fmt.Errorf("processing %s: %w", id, procErr)
	}

	if err := t.Complete(res); err != nil {
		return t, err
	}
	if err := s.store.Update(t); err != nil {
		return t, err
	}
	return t.Clone(), nil
}
