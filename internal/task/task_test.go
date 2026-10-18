package task

import (
	"errors"
	"testing"

	"sis/internal/analyzer"
)

func TestTaskTransitions(t *testing.T) {
	tests := []struct {
		name    string
		from    Status
		action  func(*Task) error
		want    Status
		wantErr error
	}{
		{"pending -> processing", StatusPending, (*Task).Start, StatusProcessing, nil},
		{"processing -> completed", StatusProcessing, func(t *Task) error { return t.Complete(analyzer.Result{}) }, StatusCompleted, nil},
		{"processing -> failed", StatusProcessing, func(t *Task) error { return t.Fail(errors.New("boom")) }, StatusFailed, nil},
		{"completed -> processing is invalid", StatusCompleted, (*Task).Start, StatusCompleted, ErrInvalidTransition},
		{"failed -> processing is invalid", StatusFailed, (*Task).Start, StatusFailed, ErrInvalidTransition},
		{"pending -> completed is invalid", StatusPending, func(t *Task) error { return t.Complete(analyzer.Result{}) }, StatusPending, ErrInvalidTransition},
		{"pending -> failed is invalid", StatusPending, func(t *Task) error { return t.Fail(errors.New("boom")) }, StatusPending, ErrInvalidTransition},
		{"processing -> processing is invalid", StatusProcessing, (*Task).Start, StatusProcessing, ErrInvalidTransition},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tk := New("t", "input")
			tk.Status = tt.from

			err := tt.action(&tk)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("error = %v, want %v", err, tt.wantErr)
			}
			if tk.Status != tt.want {
				t.Errorf("status = %s, want %s", tk.Status, tt.want)
			}
		})
	}
}

func TestFailedTaskRecordsCause(t *testing.T) {
	tk := New("t", "input")
	_ = tk.Start()
	if err := tk.Fail(errors.New("boom")); err != nil {
		t.Fatal(err)
	}
	if tk.Error != "boom" {
		t.Errorf("Error = %q, want %q", tk.Error, "boom")
	}
	if tk.Result != nil {
		t.Error("failed task must not have a result")
	}
}

func TestTaskCloneIsDeep(t *testing.T) {
	res, err := analyzer.LogAnalyzer{}.Process("2026-10-13 12:00:00 ERROR boom")
	if err != nil {
		t.Fatal(err)
	}
	tk := New("t", "x")
	_ = tk.Start()
	_ = tk.Complete(res)

	c := tk.Clone()
	c.Result.LevelCounts[analyzer.LevelError] = 42

	if tk.Result.LevelCounts[analyzer.LevelError] != 1 {
		t.Error("modifying the clone's result changed the original task")
	}
}
