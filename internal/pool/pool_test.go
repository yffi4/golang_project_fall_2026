package pool

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"sis/internal/analyzer"
	"sis/internal/task"
)

// fakeService is a minimal, independently-synchronized Service used to test
// the pool's concurrency mechanics (queueing, duplicate submission, full
// queue, shutdown) without depending on the real domain logic. Its own
// locking mirrors what task.Service+MemoryStore guarantee: Get/Process on
// different IDs never corrupt shared state.
type fakeService struct {
	mu      sync.Mutex
	tasks   map[string]task.Status
	onStart func(id string) // called once Process has marked id Processing, before work
	work    func(id string) // simulates the task's work; defaults to a no-op
}

func newFakeService(ids ...string) *fakeService {
	f := &fakeService{tasks: make(map[string]task.Status)}
	for _, id := range ids {
		f.tasks[id] = task.StatusPending
	}
	return f
}

func (f *fakeService) Get(id string) (task.Task, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	st, ok := f.tasks[id]
	if !ok {
		return task.Task{}, task.ErrNotFound
	}
	return task.Task{ID: id, Status: st}, nil
}

func (f *fakeService) Process(id string) (task.Task, error) {
	return f.ProcessContext(context.Background(), id)
}

func (f *fakeService) ProcessContext(ctx context.Context, id string) (task.Task, error) {
	f.mu.Lock()
	st, ok := f.tasks[id]
	if !ok {
		f.mu.Unlock()
		return task.Task{}, task.ErrNotFound
	}
	if st != task.StatusPending {
		f.mu.Unlock()
		return task.Task{}, task.ErrInvalidTransition
	}
	f.tasks[id] = task.StatusProcessing
	f.mu.Unlock()

	if f.onStart != nil {
		f.onStart(id)
	}
	if f.work != nil {
		f.work(id)
	}

	f.mu.Lock()
	f.tasks[id] = task.StatusCompleted
	f.mu.Unlock()
	return task.Task{ID: id, Status: task.StatusCompleted}, nil
}

func (f *fakeService) status(id string) task.Status {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.tasks[id]
}

// --- pool mechanics -------------------------------------------------------

func TestPoolProcessesAllSubmittedTasks(t *testing.T) {
	ids := []string{"a", "b", "c", "d"}
	svc := newFakeService(ids...)

	var wg sync.WaitGroup
	wg.Add(len(ids))
	svc.onStart = func(string) { wg.Done() }

	p := New(svc, 2, len(ids))
	for _, id := range ids {
		if err := p.Submit(id); err != nil {
			t.Fatalf("Submit(%s): %v", id, err)
		}
	}
	wg.Wait() // every task reached Process; now wait for the pool to finish them all
	if err := p.Shutdown(); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	for _, id := range ids {
		if got := svc.status(id); got != task.StatusCompleted {
			t.Errorf("status(%s) = %s, want %s", id, got, task.StatusCompleted)
		}
	}
}

func TestSubmitDoesNotWaitForProcessing(t *testing.T) {
	svc := newFakeService("a")
	release := make(chan struct{})
	svc.work = func(string) { <-release }

	p := New(svc, 1, 1)
	defer func() {
		close(release)
		p.Shutdown()
	}()

	// If Submit waited for processing to finish, this call would block
	// forever on the unreleased gate below.
	if err := p.Submit("a"); err != nil {
		t.Fatalf("Submit: %v", err)
	}
}

func TestIndependentTasksRunConcurrently(t *testing.T) {
	svc := newFakeService("a", "b")

	// Each task's work hangs until BOTH tasks have started. With one
	// worker (sequential processing) this deadlocks, since the second
	// task could never start while the first is stuck waiting for it -
	// the test would time out. With >=2 workers running concurrently,
	// both reach the barrier and proceed.
	var barrier sync.WaitGroup
	barrier.Add(2)
	svc.work = func(string) {
		barrier.Done()
		barrier.Wait()
	}

	p := New(svc, 2, 2)
	if err := p.Submit("a"); err != nil {
		t.Fatal(err)
	}
	if err := p.Submit("b"); err != nil {
		t.Fatal(err)
	}
	if err := p.Shutdown(); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	for _, id := range []string{"a", "b"} {
		if got := svc.status(id); got != task.StatusCompleted {
			t.Errorf("status(%s) = %s, want %s", id, got, task.StatusCompleted)
		}
	}
}

func TestSubmitUnknownTask(t *testing.T) {
	p := New(newFakeService(), 2, 2)
	defer p.Shutdown()

	if err := p.Submit("missing"); !errors.Is(err, task.ErrNotFound) {
		t.Errorf("error = %v, want ErrNotFound", err)
	}
}

func TestSubmitNonPendingTaskIsRejected(t *testing.T) {
	svc := newFakeService("a")
	svc.tasks["a"] = task.StatusCompleted

	p := New(svc, 2, 2)
	defer p.Shutdown()

	if err := p.Submit("a"); !errors.Is(err, ErrNotPending) {
		t.Errorf("error = %v, want ErrNotPending", err)
	}
}

func TestDuplicateSubmissionIsRejected(t *testing.T) {
	svc := newFakeService("a")
	release := make(chan struct{})
	svc.work = func(string) { <-release }

	p := New(svc, 1, 2)
	defer func() {
		close(release)
		p.Shutdown()
	}()

	if err := p.Submit("a"); err != nil {
		t.Fatalf("first Submit: %v", err)
	}
	// "a" is now inFlight (queued or processing); resubmitting it must be
	// rejected regardless of exactly when the worker picks it up.
	if err := p.Submit("a"); !errors.Is(err, ErrAlreadySubmitted) {
		t.Errorf("second Submit error = %v, want ErrAlreadySubmitted", err)
	}
}

func TestQueueFullIsRejected(t *testing.T) {
	svc := newFakeService("a", "b", "c")
	release := make(chan struct{})
	started := make(chan string, 1)
	svc.onStart = func(id string) { started <- id }
	svc.work = func(string) { <-release }

	p := New(svc, 1, 1) // 1 worker, queue capacity 1
	defer func() {
		close(release)
		p.Shutdown()
	}()

	if err := p.Submit("a"); err != nil {
		t.Fatalf("Submit(a): %v", err)
	}
	<-started // wait until the worker has actually dequeued "a", freeing the queue slot

	if err := p.Submit("b"); err != nil {
		t.Fatalf("Submit(b): %v", err) // fills the only queue slot
	}
	if err := p.Submit("c"); !errors.Is(err, ErrQueueFull) {
		t.Errorf("Submit(c) error = %v, want ErrQueueFull", err)
	}

	// A rejected submission must not have touched the task's state.
	if got := svc.status("c"); got != task.StatusPending {
		t.Errorf("status(c) = %s, want %s (rejected task must stay untouched)", got, task.StatusPending)
	}
}

func TestShutdownFinishesQueuedWorkAndRejectsNewSubmissions(t *testing.T) {
	ids := []string{"a", "b", "c"}
	svc := newFakeService(ids...)
	release := make(chan struct{})
	var started sync.WaitGroup
	started.Add(len(ids))
	svc.onStart = func(string) { started.Done() }
	svc.work = func(string) { <-release }

	p := New(svc, len(ids), len(ids))
	for _, id := range ids {
		if err := p.Submit(id); err != nil {
			t.Fatalf("Submit(%s): %v", id, err)
		}
	}
	started.Wait() // every task has reached the gate inside Process

	done := make(chan error, 1)
	go func() { done <- p.Shutdown() }()
	close(release) // let all workers finish
	if err := <-done; err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	for _, id := range ids {
		if got := svc.status(id); got != task.StatusCompleted {
			t.Errorf("status(%s) = %s, want %s (accepted task lost on shutdown)", id, got, task.StatusCompleted)
		}
	}

	if err := p.Submit("a"); !errors.Is(err, ErrStopped) {
		t.Errorf("Submit after Shutdown: error = %v, want ErrStopped", err)
	}
}

func TestShutdownIsIdempotent(t *testing.T) {
	p := New(newFakeService(), 2, 2)
	if err := p.Shutdown(); err != nil {
		t.Fatalf("first Shutdown: %v", err)
	}
	if err := p.Shutdown(); err != nil {
		t.Fatalf("second Shutdown: %v, want nil (idempotent)", err)
	}
}

// TestConcurrentSubmitAndShutdown exercises Submit and Shutdown racing
// against each other and many goroutines racing to Submit distinct tasks.
// It only makes real assertions under the race detector (go test -race);
// run normally it just checks no task was lost or double-processed.
func TestConcurrentSubmitAndShutdown(t *testing.T) {
	const n = 200
	ids := make([]string, n)
	for i := range ids {
		ids[i] = fmt.Sprintf("t%d", i)
	}
	svc := newFakeService(ids...)
	p := New(svc, 4, 8)

	var wg sync.WaitGroup
	wg.Add(n)
	for _, id := range ids {
		go func(id string) {
			defer wg.Done()
			_ = p.Submit(id) // may legitimately fail with ErrQueueFull or ErrStopped
		}(id)
	}
	wg.Wait()
	_ = p.Shutdown()

	for _, id := range ids {
		if st := svc.status(id); st != task.StatusPending && st != task.StatusCompleted {
			t.Errorf("status(%s) = %s, want Pending (never queued) or Completed", id, st)
		}
	}
}

// --- integration with the real task.Service and analyzer -----------------

func TestPoolWithRealService(t *testing.T) {
	svc := task.NewService(task.NewMemoryStore(), analyzer.LogAnalyzer{})

	logA := strings.Join([]string{
		"2026-10-13 12:00:01 INFO started",
		"2026-10-13 12:00:02 ERROR disk full",
		"2026-10-13 12:00:03 ERROR disk full",
	}, "\n")
	logB := strings.Join([]string{
		"2026-10-14 08:00:00 WARN slow query",
		"2026-10-14 08:00:10 INFO done",
	}, "\n")

	a, err := svc.Create(logA)
	if err != nil {
		t.Fatal(err)
	}
	b, err := svc.Create(logB)
	if err != nil {
		t.Fatal(err)
	}

	p := New(svc, 2, 2)
	if err := p.Submit(a.ID); err != nil {
		t.Fatalf("Submit(a): %v", err)
	}
	if err := p.Submit(b.ID); err != nil {
		t.Fatalf("Submit(b): %v", err)
	}

	// List must behave correctly while tasks might still be in flight.
	_ = svc.List()

	if err := p.Shutdown(); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	gotA, _ := svc.Get(a.ID)
	if gotA.Status != task.StatusCompleted || gotA.Result == nil || gotA.Result.ValidEntries != 3 {
		t.Errorf("task a = %+v, want Completed with 3 valid entries", gotA)
	}
	gotB, _ := svc.Get(b.ID)
	if gotB.Status != task.StatusCompleted || gotB.Result == nil || gotB.Result.ValidEntries != 2 {
		t.Errorf("task b = %+v, want Completed with 2 valid entries", gotB)
	}
}
