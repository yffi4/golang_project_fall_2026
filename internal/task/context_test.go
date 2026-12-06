package task

import (
	"context"
	"errors"
	"testing"

	"sis/internal/analyzer"
)

func TestProcessContextCanceledFailsTask(t *testing.T) {
	svc := NewService(NewMemoryStore(), analyzer.LogAnalyzer{})
	tk, err := svc.Create("2026-10-13 12:00:01 INFO hi")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := svc.ProcessContext(ctx, tk.ID); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	got, _ := svc.Get(tk.ID)
	if got.Status != StatusFailed || got.Result != nil {
		t.Errorf("task = %+v, want Failed without result", got)
	}
}

// ignoringProcessor does not look at ctx; the service must still not report
// success for a task whose context has expired.
type ignoringProcessor struct{}

func (ignoringProcessor) Validate(string) error { return nil }
func (ignoringProcessor) Process(string) (analyzer.Result, error) {
	return analyzer.Result{}, nil
}

func TestProcessContextExpiredWithNonContextProcessor(t *testing.T) {
	svc := NewService(NewMemoryStore(), ignoringProcessor{})
	tk, _ := svc.Create("x")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := svc.ProcessContext(ctx, tk.ID); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if got, _ := svc.Get(tk.ID); got.Status != StatusFailed {
		t.Errorf("status = %s, want failed", got.Status)
	}
}

func TestDelete(t *testing.T) {
	svc := NewService(NewMemoryStore(), analyzer.LogAnalyzer{})
	tk, _ := svc.Create("2026-10-13 12:00:01 INFO hi")
	if err := svc.Delete(tk.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Get(tk.ID); !errors.Is(err, ErrNotFound) {
		t.Errorf("Get after Delete = %v, want ErrNotFound", err)
	}
	if len(svc.List()) != 0 {
		t.Error("List not empty after Delete")
	}
	if err := svc.Delete(tk.ID); !errors.Is(err, ErrNotFound) {
		t.Errorf("second Delete = %v, want ErrNotFound", err)
	}
	done, _ := svc.Create("2026-10-13 12:00:01 INFO hi")
	if _, err := svc.Process(done.ID); err != nil {
		t.Fatal(err)
	}
	if err := svc.Delete(done.ID); !errors.Is(err, ErrInvalidTransition) {
		t.Errorf("Delete completed = %v, want ErrInvalidTransition", err)
	}
}
