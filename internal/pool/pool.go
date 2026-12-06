// Package pool adds concurrent, asynchronous processing on top of the
// Checkpoint 1 task.Service: a fixed set of worker goroutines pull task IDs
// off a bounded, channel-based queue and run them through Service.Process.
//
// Submit is non-blocking: it either places the task on the queue and returns
// immediately, or returns an error (invalid task, duplicate submission, full
// queue, or a stopped pool). It never waits for processing to finish.
package pool

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"sis/internal/task"
)

// Expected errors. Callers check them with errors.Is.
var (
	// ErrStopped is returned by Submit once Shutdown has been called.
	ErrStopped = errors.New("pool: stopped")
	// ErrQueueFull is returned by Submit when the bounded queue has no
	// free slot. This pool rejects on a full queue rather than blocking
	// (Option A in the checkpoint spec): a blocking Submit could hang
	// forever if Shutdown is called while callers are waiting to enqueue.
	ErrQueueFull = errors.New("pool: queue is full")
	// ErrAlreadySubmitted is returned by Submit for a task that is already
	// queued or being processed by this pool.
	ErrAlreadySubmitted = errors.New("pool: task is already queued or processing")
	// ErrNotPending is returned by Submit for a task that is not in the
	// Pending state (e.g. already completed or failed).
	ErrNotPending = errors.New("pool: task is not pending")
	// ErrShutdownTimeout is returned by ShutdownContext when its context
	// expires before the workers finished. Running tasks are then canceled
	// and queued ones are not guaranteed to complete.
	ErrShutdownTimeout = errors.New("pool: shutdown deadline exceeded")
)

// Service is the subset of *task.Service the pool needs. It is an
// interface (not a concrete type) so tests can substitute a fake and
// exercise the pool's concurrency mechanics in isolation from the domain
// logic.
type Service interface {
	Get(id string) (task.Task, error)
	ProcessContext(ctx context.Context, id string) (task.Task, error)
}

var _ Service = (*task.Service)(nil)

// Pool is a fixed-size worker pool processing tasks from a bounded queue.
//
// A task's place in the lifecycle while it sits in the queue is still
// Pending (task.Status gains no "queued" state): the pool tracks "submitted
// but not yet finished" itself, in inFlight, guarded by mu. That is also
// what prevents two workers from ever processing the same task at once -
// a task can only be in the queue/processing once, since Submit refuses a
// second submission for an ID that is already inFlight.
type Pool struct {
	svc   Service
	queue chan string

	// baseCtx is the parent of every task's context. It belongs to the pool,
	// NOT to any HTTP request, so an accepted task is never canceled just
	// because its client went away. It is canceled only when a shutdown
	// deadline expires (abortAll).
	baseCtx     context.Context
	abortAll    context.CancelFunc
	taskTimeout time.Duration // 0 = no per-task timeout

	mu       sync.Mutex // guards stopped, inFlight and sends on queue (so a send can never race a close)
	stopped  bool
	inFlight map[string]struct{}

	wg sync.WaitGroup
}

// Option configures a Pool.
type Option func(*Pool)

// WithTaskTimeout limits how long a single task may process; a task that
// exceeds it is canceled and ends up Failed. d <= 0 means no limit.
func WithTaskTimeout(d time.Duration) Option {
	return func(p *Pool) { p.taskTimeout = d }
}

// New creates a pool backed by svc, starts `workers` worker goroutines and
// returns immediately. workers and queueCapacity must be at least 1.
func New(svc Service, workers, queueCapacity int, opts ...Option) *Pool {
	if workers < 1 {
		workers = 1
	}
	if queueCapacity < 1 {
		queueCapacity = 1
	}

	p := &Pool{
		svc:      svc,
		queue:    make(chan string, queueCapacity),
		inFlight: make(map[string]struct{}),
	}
	p.baseCtx, p.abortAll = context.WithCancel(context.Background())
	for _, o := range opts {
		o(p)
	}

	p.wg.Add(workers)
	for i := 0; i < workers; i++ {
		go p.worker()
	}
	return p
}

// worker drains the queue until it is closed (by Shutdown) and empty. Range
// over a channel delivers every already-buffered item before returning, so
// a normal shutdown never drops a task that was already accepted.
func (p *Pool) worker() {
	defer p.wg.Done()
	for id := range p.queue {
		p.run(id)
	}
}

// run processes one task and then releases it from inFlight. It does not
// hold p.mu while processing: only the bookkeeping before and after is
// synchronized, so the actual (possibly slow) work never blocks Submit or
// Shutdown for unrelated tasks.
func (p *Pool) run(id string) {
	defer func() {
		p.mu.Lock()
		delete(p.inFlight, id)
		p.mu.Unlock()
	}()
	ctx := p.baseCtx
	if p.taskTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, p.taskTimeout)
		defer cancel() // releases the timer even when the task finishes early
	}
	_, _ = p.svc.ProcessContext(ctx, id) // failures are recorded on the task itself (Failed state); nothing more to do here.
}

// Submit enqueues an existing, Pending task for asynchronous processing and
// returns immediately, without waiting for a worker to pick it up or finish
// it. It fails if the pool was shut down, if id does not refer to a Pending
// task, if that task is already queued or being processed, or if the queue
// is currently full.
func (p *Pool) Submit(id string) error {
	return p.SubmitContext(context.Background(), id)
}

// SubmitContext is Submit, but gives up with ctx.Err() if ctx is already
// done. ctx only governs the act of submitting: once the task is queued, ctx
// has no influence on it (it runs under the pool's own context).
func (p *Pool) SubmitContext(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.stopped {
		return ErrStopped
	}
	if _, busy := p.inFlight[id]; busy {
		return ErrAlreadySubmitted
	}

	t, err := p.svc.Get(id)
	if err != nil {
		return err
	}
	if t.Status != task.StatusPending {
		return ErrNotPending
	}

	select {
	case p.queue <- id:
		p.inFlight[id] = struct{}{}
		return nil
	default:
		return ErrQueueFull
	}
}

// Shutdown stops accepting new submissions, lets workers finish every task
// already in the queue, and waits (without a limit) for all worker
// goroutines to exit. It is idempotent.
func (p *Pool) Shutdown() error {
	return p.ShutdownContext(context.Background())
}

// ShutdownContext is Shutdown with a deadline. It stops accepting
// submissions, then waits for the workers to drain the queue. If ctx ends
// first, every running task is canceled (so it ends Failed, never
// Completed) and ErrShutdownTimeout is returned without waiting further;
// tasks still in the queue are then canceled as soon as a worker reaches
// them. Calling it again is safe and waits again.
//
// Closing the queue and flipping `stopped` happen under the same lock that
// Submit's queue send happens under, so a Submit in flight either completes
// its send strictly before this close, or sees stopped and never sends -
// there is no window in which a send can race a close.
func (p *Pool) ShutdownContext(ctx context.Context) error {
	p.mu.Lock()
	if !p.stopped {
		p.stopped = true
		close(p.queue)
	}
	p.mu.Unlock()

	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		p.abortAll() // release the context's resources
		return nil
	case <-ctx.Done():
		p.abortAll()
		return fmt.Errorf("%w: %w", ErrShutdownTimeout, ctx.Err())
	}
}
