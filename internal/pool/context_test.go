package pool

import (
	"context"
	"errors"
	"testing"
	"time"

	"sis/internal/analyzer"
	"sis/internal/task"
)

// gateProcessor blocks inside ProcessContext until ctx is done or release is
// closed, signaling on started when a task has begun. No sleeps involved.
type gateProcessor struct {
	started chan struct{}
	release chan struct{}
}

func newGate() *gateProcessor {
	return &gateProcessor{started: make(chan struct{}, 16), release: make(chan struct{})}
}

func (g *gateProcessor) Validate(string) error { return nil }
func (g *gateProcessor) Process(in string) (analyzer.Result, error) {
	return g.ProcessContext(context.Background(), in)
}
func (g *gateProcessor) ProcessContext(ctx context.Context, _ string) (analyzer.Result, error) {
	g.started <- struct{}{}
	select {
	case <-g.release:
		return analyzer.Result{}, nil
	case <-ctx.Done():
		return analyzer.Result{}, ctx.Err()
	}
}

func newTask(t *testing.T, svc *task.Service) string {
	t.Helper()
	tk, err := svc.Create("x")
	if err != nil {
		t.Fatal(err)
	}
	return tk.ID
}

func waitDone(t *testing.T, ch <-chan error) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting (deadlock?)")
		return nil
	}
}

func TestTaskTimeoutFailsTask(t *testing.T) {
	g := newGate()
	svc := task.NewService(task.NewMemoryStore(), g)
	p := New(svc, 1, 1, WithTaskTimeout(20*time.Millisecond))
	id := newTask(t, svc)
	if err := p.Submit(id); err != nil {
		t.Fatal(err)
	}
	if err := p.Shutdown(); err != nil { // waits until the worker is done
		t.Fatal(err)
	}
	got, _ := svc.Get(id)
	if got.Status != task.StatusFailed || got.Result != nil {
		t.Fatalf("task = %+v, want Failed with no result", got)
	}
	if got.Error != context.DeadlineExceeded.Error() {
		t.Errorf("Error = %q, want %q", got.Error, context.DeadlineExceeded)
	}
}

func TestShutdownTimeoutCancelsRunningTasks(t *testing.T) {
	g := newGate()
	svc := task.NewService(task.NewMemoryStore(), g)
	p := New(svc, 1, 2)
	id := newTask(t, svc)
	if err := p.Submit(id); err != nil {
		t.Fatal(err)
	}
	<-g.started

	ctx, cancel := context.WithCancel(context.Background())
	res := make(chan error, 1)
	go func() { res <- p.ShutdownContext(ctx) }()
	cancel() // shutdown deadline "expires" while the task is still running

	err := waitDone(t, res)
	if !errors.Is(err, ErrShutdownTimeout) || !errors.Is(err, context.Canceled) {
		t.Fatalf("ShutdownContext = %v, want ErrShutdownTimeout wrapping context.Canceled", err)
	}
	// The aborted task must reach Failed (never Completed); a second
	// Shutdown waits for the worker to actually exit.
	if err := p.Shutdown(); err != nil {
		t.Fatal(err)
	}
	got, _ := svc.Get(id)
	if got.Status != task.StatusFailed || got.Result != nil {
		t.Errorf("task = %+v, want Failed", got)
	}
}

func TestGracefulShutdownLetsAcceptedTasksFinish(t *testing.T) {
	g := newGate()
	svc := task.NewService(task.NewMemoryStore(), g)
	p := New(svc, 1, 2)
	a, b := newTask(t, svc), newTask(t, svc)
	if err := p.Submit(a); err != nil {
		t.Fatal(err)
	}
	if err := p.Submit(b); err != nil {
		t.Fatal(err)
	}
	<-g.started

	res := make(chan error, 1)
	go func() { res <- p.ShutdownContext(context.Background()) }()
	close(g.release)
	if err := waitDone(t, res); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{a, b} {
		if got, _ := svc.Get(id); got.Status != task.StatusCompleted {
			t.Errorf("%s = %s, want completed", id, got.Status)
		}
	}
	if err := p.Submit(newTask(t, svc)); !errors.Is(err, ErrStopped) {
		t.Errorf("Submit after shutdown = %v, want ErrStopped", err)
	}
}

func TestSubmitContextCanceled(t *testing.T) {
	svc := task.NewService(task.NewMemoryStore(), newGate())
	p := New(svc, 1, 1)
	defer p.Shutdown()
	id := newTask(t, svc)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := p.SubmitContext(ctx, id); !errors.Is(err, context.Canceled) {
		t.Fatalf("SubmitContext = %v, want context.Canceled", err)
	}
	if got, _ := svc.Get(id); got.Status != task.StatusPending {
		t.Errorf("status = %s, want pending (untouched)", got.Status)
	}
}

// A canceled submit context must not affect a task that was already accepted.
func TestSubmitContextDoesNotCancelAcceptedTask(t *testing.T) {
	g := newGate()
	svc := task.NewService(task.NewMemoryStore(), g)
	p := New(svc, 1, 1)
	id := newTask(t, svc)
	ctx, cancel := context.WithCancel(context.Background())
	if err := p.SubmitContext(ctx, id); err != nil {
		t.Fatal(err)
	}
	<-g.started
	cancel() // the "request" ends while the task runs
	close(g.release)
	if err := p.Shutdown(); err != nil {
		t.Fatal(err)
	}
	if got, _ := svc.Get(id); got.Status != task.StatusCompleted {
		t.Errorf("status = %s, want completed", got.Status)
	}
}
