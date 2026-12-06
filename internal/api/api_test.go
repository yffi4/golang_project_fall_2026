package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"sis/internal/analyzer"
	"sis/internal/pool"
	"sis/internal/task"
)

const goodLog = "2026-10-13 12:00:01 INFO started\n2026-10-13 12:00:02 ERROR disk full\n2026-10-13 12:00:03 ERROR disk full"

// gateProcessor wraps the real analyzer but blocks each task until released
// (or its context ends), so tests control exactly when processing finishes.
type gateProcessor struct {
	analyzer.LogAnalyzer
	started chan struct{}
	release chan struct{}
}

func (g gateProcessor) Process(in string) (analyzer.Result, error) {
	return g.ProcessContext(context.Background(), in)
}

func (g gateProcessor) ProcessContext(ctx context.Context, in string) (analyzer.Result, error) {
	g.started <- struct{}{}
	select {
	case <-g.release:
	case <-ctx.Done():
		return analyzer.Result{}, ctx.Err()
	}
	return g.LogAnalyzer.ProcessContext(ctx, in)
}

type env struct {
	srv  *httptest.Server
	pool *pool.Pool
	svc  *task.Service
	gate gateProcessor
}

func newEnv(t *testing.T, workers, queue int, gated bool, opts ...pool.Option) *env {
	t.Helper()
	e := &env{gate: gateProcessor{started: make(chan struct{}, 64), release: make(chan struct{})}}
	var proc analyzer.Processor = analyzer.LogAnalyzer{}
	if gated {
		proc = e.gate
	}
	e.svc = task.NewService(task.NewMemoryStore(), proc)
	e.pool = pool.New(e.svc, workers, queue, opts...)
	e.srv = httptest.NewServer(New(e.svc, e.pool))
	t.Cleanup(func() {
		e.srv.Close()
		_ = e.pool.ShutdownContext(context.Background())
	})
	return e
}

func (e *env) post(t *testing.T, body string) (*http.Response, map[string]any) {
	t.Helper()
	resp, err := http.Post(e.srv.URL+"/tasks", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	return resp, decode(t, resp)
}

func (e *env) get(t *testing.T, id string) (*http.Response, map[string]any) {
	t.Helper()
	resp, err := http.Get(e.srv.URL + "/tasks/" + id)
	if err != nil {
		t.Fatal(err)
	}
	return resp, decode(t, resp)
}

func decode(t *testing.T, resp *http.Response) map[string]any {
	t.Helper()
	defer resp.Body.Close()
	var m map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&m); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	return m
}

func body(input string) string {
	b, _ := json.Marshal(map[string]string{"input": input})
	return string(b)
}

// waitStatus polls GET until the task reaches want (bounded by a deadline,
// no fixed sleeps in the success path beyond a short poll interval).
func (e *env) waitStatus(t *testing.T, id, want string) map[string]any {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		_, m := e.get(t, id)
		if m["status"] == want {
			return m
		}
		if time.Now().After(deadline) {
			t.Fatalf("task %s: status %v, want %s", id, m["status"], want)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func TestCreateTask(t *testing.T) {
	e := newEnv(t, 1, 4, true)
	resp, m := e.post(t, body(goodLog))
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q", ct)
	}
	id, _ := m["id"].(string)
	if id == "" || m["status"] != "pending" {
		t.Fatalf("body = %v, want id and status pending", m)
	}
	if loc := resp.Header.Get("Location"); loc != "/tasks/"+id {
		t.Errorf("Location = %q", loc)
	}
	close(e.gate.release)
}

func TestCreateTaskInvalidInput(t *testing.T) {
	e := newEnv(t, 1, 4, false)
	for name, b := range map[string]string{
		"blank input":      body("   "),
		"no valid entries": body("this is not a log"),
		"missing field":    `{}`,
	} {
		resp, m := e.post(t, b)
		if resp.StatusCode != http.StatusUnprocessableEntity {
			t.Errorf("%s: status = %d, want 422", name, resp.StatusCode)
		}
		if m["error"] == nil || m["error"] == "" {
			t.Errorf("%s: no error message: %v", name, m)
		}
	}
	if n := len(e.svc.List()); n != 0 {
		t.Errorf("%d tasks stored after invalid requests, want 0", n)
	}
}

func TestCreateTaskMalformedJSON(t *testing.T) {
	e := newEnv(t, 1, 4, false)
	for name, b := range map[string]string{
		"not json":      `{{{`,
		"empty body":    ``,
		"wrong type":    `{"input": 5}`,
		"unknown field": `{"input":"x","extra":1}`,
		"trailing data": body(goodLog) + `{}`,
	} {
		resp, m := e.post(t, b)
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("%s: status = %d, want 400", name, resp.StatusCode)
		}
		if m["error"] == nil {
			t.Errorf("%s: no error field", name)
		}
	}
}

func TestBodyTooLarge(t *testing.T) {
	e := newEnv(t, 1, 4, false)
	resp, _ := e.post(t, body(strings.Repeat("a", maxBodyBytes+1)))
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Errorf("status = %d, want 413", resp.StatusCode)
	}
}

func TestMethodNotAllowed(t *testing.T) {
	e := newEnv(t, 1, 4, false)
	resp, err := http.Get(e.srv.URL + "/tasks")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("GET /tasks = %d, want 405", resp.StatusCode)
	}
}

func TestGetNonexistentTask(t *testing.T) {
	e := newEnv(t, 1, 4, false)
	resp, m := e.get(t, "task-999")
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", resp.StatusCode)
	}
	if m["error"] == nil {
		t.Error("no error message")
	}
}

// End to end: the POST returns before processing finishes (the gate holds
// the worker), and GET reflects pending -> processing -> completed.
func TestAsyncProcessingThroughPool(t *testing.T) {
	e := newEnv(t, 1, 4, true)
	_, m := e.post(t, body(goodLog))
	id := m["id"].(string)

	<-e.gate.started // a worker picked it up; the POST already returned
	e.waitStatus(t, id, "processing")
	if _, g := e.get(t, id); g["result"] != nil {
		t.Errorf("result present before completion: %v", g["result"])
	}

	close(e.gate.release)
	done := e.waitStatus(t, id, "completed")
	res, ok := done["result"].(map[string]any)
	if !ok {
		t.Fatalf("no result: %v", done)
	}
	if res["total_lines"] != float64(3) || res["valid_entries"] != float64(3) {
		t.Errorf("result = %v", res)
	}
	if lc := res["level_counts"].(map[string]any); lc["ERROR"] != float64(2) {
		t.Errorf("level_counts = %v", lc)
	}
	if res["error_rate"].(float64) < 0.66 || res["error_rate"].(float64) > 0.67 {
		t.Errorf("error_rate = %v", res["error_rate"])
	}
}

func TestGetReturnsFailedTaskOnTimeout(t *testing.T) {
	e := newEnv(t, 1, 4, true, pool.WithTaskTimeout(10*time.Millisecond))
	_, m := e.post(t, body(goodLog))
	failed := e.waitStatus(t, m["id"].(string), "failed")
	if failed["result"] != nil || failed["error"] != context.DeadlineExceeded.Error() {
		t.Errorf("body = %v, want failed with deadline error and no result", failed)
	}
}

func TestQueueFull(t *testing.T) {
	e := newEnv(t, 1, 1, true)
	_, m := e.post(t, body(goodLog))
	first := m["id"].(string)
	<-e.gate.started // worker busy, queue empty
	resp, _ := e.post(t, body(goodLog))
	if resp.StatusCode != http.StatusAccepted { // fills the single slot
		t.Fatalf("second POST = %d, want 202", resp.StatusCode)
	}
	resp, m = e.post(t, body(goodLog))
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("third POST = %d, want 503", resp.StatusCode)
	}
	if resp.Header.Get("Retry-After") == "" || m["error"] == nil {
		t.Errorf("want Retry-After header and error body, got %v", m)
	}
	if n := len(e.svc.List()); n != 2 {
		t.Errorf("%d tasks stored, want 2 (rejected one must not linger)", n)
	}
	close(e.gate.release)
	e.waitStatus(t, first, "completed")
}

func TestConcurrentRequests(t *testing.T) {
	const n = 50
	e := newEnv(t, 4, n, false)
	var wg sync.WaitGroup
	ids := make(chan string, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, m := e.post(t, body(goodLog))
			if resp.StatusCode != http.StatusAccepted {
				t.Errorf("POST = %d", resp.StatusCode)
				return
			}
			ids <- m["id"].(string)
		}()
	}
	wg.Wait()
	close(ids)
	seen := map[string]bool{}
	for id := range ids {
		if seen[id] {
			t.Errorf("duplicate id %s", id)
		}
		seen[id] = true
	}
	if len(seen) != n {
		t.Fatalf("got %d ids, want %d", len(seen), n)
	}
	for id := range seen {
		e.waitStatus(t, id, "completed")
	}
}

func TestRejectsSubmissionsAfterShutdown(t *testing.T) {
	e := newEnv(t, 1, 4, false)
	if err := e.pool.ShutdownContext(context.Background()); err != nil {
		t.Fatal(err)
	}
	resp, m := e.post(t, body(goodLog))
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", resp.StatusCode)
	}
	if !strings.Contains(fmt.Sprint(m["error"]), "shutting down") {
		t.Errorf("error = %v", m["error"])
	}
	if n := len(e.svc.List()); n != 0 {
		t.Errorf("%d tasks stored, want 0", n)
	}
}

// A request whose context is already canceled must not enqueue anything.
func TestCanceledRequestIsNotSubmitted(t *testing.T) {
	e := newEnv(t, 1, 4, false)
	h := New(e.svc, e.pool)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(body(goodLog))).WithContext(ctx)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("status = %d, want 503", rec.Code)
	}
	if n := len(e.svc.List()); n != 0 {
		t.Errorf("%d tasks stored, want 0", n)
	}
}

// The client abandoning an accepted request must not cancel its task.
func TestRequestContextDoesNotCancelAcceptedTask(t *testing.T) {
	e := newEnv(t, 1, 4, true)
	h := New(e.svc, e.pool)
	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(body(goodLog))).WithContext(ctx)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d", rec.Code)
	}
	var m map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &m)
	<-e.gate.started
	cancel() // request context ends while the task is processing
	close(e.gate.release)
	e.waitStatus(t, m["id"].(string), "completed")
}
