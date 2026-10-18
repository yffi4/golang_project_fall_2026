// Package task contains the task domain model, its lifecycle,
// in-memory storage and the service that ties them together.
package task

import (
	"errors"
	"fmt"
	"slices"

	"sis/internal/analyzer"
)

// Expected application errors. Callers check them with errors.Is.
var (
	ErrNotFound          = errors.New("task not found")
	ErrAlreadyExists     = errors.New("task already exists")
	ErrInvalidInput      = errors.New("invalid task input")
	ErrInvalidTransition = errors.New("invalid state transition")
)

// Status is the lifecycle state of a task.
type Status string

const (
	StatusPending    Status = "pending"
	StatusProcessing Status = "processing"
	StatusCompleted  Status = "completed"
	StatusFailed     Status = "failed"
)

// allowedTransitions is the single source of truth for the lifecycle.
// Completed and Failed are terminal: they have no outgoing transitions.
var allowedTransitions = map[Status][]Status{
	StatusPending:    {StatusProcessing},
	StatusProcessing: {StatusCompleted, StatusFailed},
}

// CanTransitionTo reports whether moving from s to next is allowed.
func (s Status) CanTransitionTo(next Status) bool {
	return slices.Contains(allowedTransitions[s], next)
}

// Task is one unit of work: a log to analyze, its state and its result.
type Task struct {
	ID     string
	Input  string
	Status Status
	Result *analyzer.Result // nil until the task is completed
	Error  string           // reason of failure, empty otherwise
}

// New creates a pending task. It does not validate the input;
// that is the job of the Service (which knows the Processor).
func New(id, input string) Task {
	return Task{ID: id, Input: input, Status: StatusPending}
}

// Start moves the task from pending to processing.
func (t *Task) Start() error {
	return t.transition(StatusProcessing)
}

// Complete moves the task from processing to completed and attaches the result.
func (t *Task) Complete(res analyzer.Result) error {
	if err := t.transition(StatusCompleted); err != nil {
		return err
	}
	c := res.Clone()
	t.Result = &c
	return nil
}

// Fail moves the task from processing to failed and records the cause.
func (t *Task) Fail(cause error) error {
	if err := t.transition(StatusFailed); err != nil {
		return err
	}
	if cause != nil {
		t.Error = cause.Error()
	} else {
		t.Error = "unknown error"
	}
	return nil
}

func (t *Task) transition(next Status) error {
	if !t.Status.CanTransitionTo(next) {
		return fmt.Errorf("%w: %s -> %s", ErrInvalidTransition, t.Status, next)
	}
	t.Status = next
	return nil
}

// Clone returns a deep copy of the task. Because Result is a pointer to a
// struct with a map and a slice, a plain assignment would share them.
func (t Task) Clone() Task {
	c := t
	if t.Result != nil {
		r := t.Result.Clone()
		c.Result = &r
	}
	return c
}
