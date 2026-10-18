package task

import (
	"errors"
	"strings"
	"testing"

	"sis/internal/analyzer"
)

const (
	logA = "2026-10-13 12:00:01 INFO started\n2026-10-13 12:00:02 ERROR disk full\n2026-10-13 12:00:03 ERROR disk full"
	logB = "2026-10-14 08:00:00 WARN slow query\n2026-10-14 08:00:10 INFO done"
)

func newTestService() *Service {
	return NewService(NewMemoryStore(), analyzer.LogAnalyzer{})
}

// failingProcessor accepts any input but always fails to process it.
// It shows why Processor is an interface: the failure path of the
// lifecycle can be tested without contriving a log that breaks the analyzer.
type failingProcessor struct{ err error }

func (failingProcessor) Validate(string) error { return nil }
func (f failingProcessor) Process(string) (analyzer.Result, error) {
	return analyzer.Result{}, f.err
}

func TestCreate(t *testing.T) {
	svc := newTestService()

	tk, err := svc.Create(logA)
	if err != nil {
		t.Fatalf("Create() unexpected error: %v", err)
	}
	if tk.ID == "" {
		t.Error("task has no ID")
	}
	if tk.Status != StatusPending {
		t.Errorf("status = %s, want %s", tk.Status, StatusPending)
	}
	if tk.Input != logA {
		t.Error("input was not stored")
	}
	if tk.Result != nil {
		t.Error("new task must not have a result")
	}
}

func TestCreateInvalidInput(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		wantErr error
	}{
		{"empty", "", analyzer.ErrEmptyInput},
		{"whitespace only", " \n\t ", analyzer.ErrEmptyInput},
		{"no valid log lines", "not a log", analyzer.ErrNoValidEntries},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			svc := newTestService()
			_, err := svc.Create(tt.input)
			if !errors.Is(err, ErrInvalidInput) {
				t.Errorf("error = %v, want ErrInvalidInput", err)
			}
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("error = %v, want cause %v", err, tt.wantErr)
			}
			if n := len(svc.List()); n != 0 {
				t.Errorf("invalid task was stored: %d tasks in store", n)
			}
		})
	}
}

func TestCreateAssignsUniqueIDs(t *testing.T) {
	svc := newTestService()
	seen := make(map[string]bool)
	for range 5 {
		tk, err := svc.Create(logA)
		if err != nil {
			t.Fatal(err)
		}
		if seen[tk.ID] {
			t.Fatalf("duplicate ID %q", tk.ID)
		}
		seen[tk.ID] = true
	}
}

func TestGet(t *testing.T) {
	svc := newTestService()
	created, err := svc.Create(logA)
	if err != nil {
		t.Fatal(err)
	}

	got, err := svc.Get(created.ID)
	if err != nil {
		t.Fatalf("Get() unexpected error: %v", err)
	}
	if got.ID != created.ID || got.Input != logA || got.Status != StatusPending {
		t.Errorf("Get() = %+v, want the created task %+v", got, created)
	}
}

func TestGetNotFound(t *testing.T) {
	svc := newTestService()
	_, err := svc.Get("task-404")
	if !errors.Is(err, ErrNotFound) {
		t.Errorf("error = %v, want ErrNotFound", err)
	}
}

func TestProcess(t *testing.T) {
	svc := newTestService()
	created, _ := svc.Create(logA)

	done, err := svc.Process(created.ID)
	if err != nil {
		t.Fatalf("Process() unexpected error: %v", err)
	}

	// The returned task and the stored task must both reflect the final state.
	stored, err := svc.Get(created.ID)
	if err != nil {
		t.Fatal(err)
	}
	for name, tk := range map[string]Task{"returned": done, "stored": stored} {
		if tk.Status != StatusCompleted {
			t.Errorf("%s status = %s, want %s", name, tk.Status, StatusCompleted)
		}
		if tk.Result == nil {
			t.Fatalf("%s task has no result", name)
		}
		r := tk.Result
		if r.ValidEntries != 3 || r.LevelCounts[analyzer.LevelError] != 2 || r.LevelCounts[analyzer.LevelInfo] != 1 {
			t.Errorf("%s result = %+v, want 3 entries (2 ERROR, 1 INFO)", name, *r)
		}
		if len(r.TopErrors) != 1 || r.TopErrors[0].Message != "disk full" || r.TopErrors[0].Count != 2 {
			t.Errorf("%s TopErrors = %v, want [{disk full 2}]", name, r.TopErrors)
		}
	}
}

func TestProcessNotFound(t *testing.T) {
	svc := newTestService()
	_, err := svc.Process("task-404")
	if !errors.Is(err, ErrNotFound) {
		t.Errorf("error = %v, want ErrNotFound", err)
	}
}

func TestProcessTwiceIsInvalid(t *testing.T) {
	svc := newTestService()
	created, _ := svc.Create(logA)
	first, err := svc.Process(created.ID)
	if err != nil {
		t.Fatal(err)
	}

	_, err = svc.Process(created.ID)
	if !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("second Process() error = %v, want ErrInvalidTransition", err)
	}

	// The failed attempt must not damage the completed task.
	stored, _ := svc.Get(created.ID)
	if stored.Status != StatusCompleted || stored.Result == nil ||
		stored.Result.ValidEntries != first.Result.ValidEntries {
		t.Errorf("completed task was changed by an invalid operation: %+v", stored)
	}
}

func TestProcessFailure(t *testing.T) {
	boom := errors.New("boom")
	svc := NewService(NewMemoryStore(), failingProcessor{err: boom})
	created, err := svc.Create("anything")
	if err != nil {
		t.Fatal(err)
	}

	_, err = svc.Process(created.ID)
	if !errors.Is(err, boom) {
		t.Fatalf("error = %v, want it to wrap boom", err)
	}

	stored, _ := svc.Get(created.ID)
	if stored.Status != StatusFailed {
		t.Errorf("status = %s, want %s", stored.Status, StatusFailed)
	}
	if stored.Error != "boom" || stored.Result != nil {
		t.Errorf("failed task = %+v, want Error=boom and no result", stored)
	}

	// Failed is terminal: it cannot be processed again.
	if _, err := svc.Process(created.ID); !errors.Is(err, ErrInvalidTransition) {
		t.Errorf("reprocessing failed task: error = %v, want ErrInvalidTransition", err)
	}
}

func TestMultipleIndependentTasks(t *testing.T) {
	svc := newTestService()
	a, _ := svc.Create(logA)
	b, _ := svc.Create(logB)
	c, _ := svc.Create(logA) // same input as a, still a separate task

	if a.ID == b.ID || a.ID == c.ID || b.ID == c.ID {
		t.Fatalf("IDs are not unique: %s %s %s", a.ID, b.ID, c.ID)
	}

	// Process only a and b; c must stay untouched.
	if _, err := svc.Process(a.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Process(b.ID); err != nil {
		t.Fatal(err)
	}

	gotA, _ := svc.Get(a.ID)
	gotB, _ := svc.Get(b.ID)
	gotC, _ := svc.Get(c.ID)

	if gotA.Input != logA || gotB.Input != logB {
		t.Error("inputs were mixed up between tasks")
	}
	if gotA.Result.ValidEntries != 3 || gotA.Result.LevelCounts[analyzer.LevelError] != 2 {
		t.Errorf("task A result = %+v", *gotA.Result)
	}
	if gotB.Result.ValidEntries != 2 || gotB.Result.LevelCounts[analyzer.LevelWarn] != 1 ||
		gotB.Result.LevelCounts[analyzer.LevelError] != 0 {
		t.Errorf("task B result = %+v", *gotB.Result)
	}
	if gotC.Status != StatusPending || gotC.Result != nil {
		t.Errorf("task C was affected by processing others: %+v", gotC)
	}

	ids := make([]string, 0, 3)
	for _, tk := range svc.List() {
		ids = append(ids, tk.ID)
	}
	if want := strings.Join([]string{a.ID, b.ID, c.ID}, ","); strings.Join(ids, ",") != want {
		t.Errorf("List() order = %v, want %s", ids, want)
	}
}

func TestStoreReturnsCopies(t *testing.T) {
	svc := newTestService()
	created, _ := svc.Create(logA)
	if _, err := svc.Process(created.ID); err != nil {
		t.Fatal(err)
	}

	got, _ := svc.Get(created.ID)
	got.Status = StatusPending
	got.Result.LevelCounts[analyzer.LevelError] = 99

	again, _ := svc.Get(created.ID)
	if again.Status != StatusCompleted || again.Result.LevelCounts[analyzer.LevelError] != 2 {
		t.Errorf("mutating a returned task changed the stored one: %+v", again)
	}
}

func TestMemoryStoreErrors(t *testing.T) {
	s := NewMemoryStore()
	if err := s.Add(New("x", "in")); err != nil {
		t.Fatal(err)
	}
	if err := s.Add(New("x", "in")); !errors.Is(err, ErrAlreadyExists) {
		t.Errorf("duplicate Add: error = %v, want ErrAlreadyExists", err)
	}
	if err := s.Update(New("missing", "in")); !errors.Is(err, ErrNotFound) {
		t.Errorf("Update of missing task: error = %v, want ErrNotFound", err)
	}
}
