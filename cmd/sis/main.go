// Command sis is a small demo of the SIS project: it creates log-analysis
// tasks and processes them, first synchronously (Checkpoint 1) and then
// through the concurrent worker pool (Checkpoint 2).
package main

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"

	"sis/internal/analyzer"
	"sis/internal/pool"
	"sis/internal/task"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run() error {
	svc := task.NewService(task.NewMemoryStore(), analyzer.LogAnalyzer{TopN: 3})

	webLog := strings.Join([]string{
		"2026-10-13 12:00:01 INFO server started",
		"2026-10-13 12:00:05 WARN disk usage 85%",
		"2026-10-13 12:01:10 ERROR database timeout",
		"2026-10-13 12:02:00 ERROR database timeout",
		"2026-10-13 12:03:30 ERROR cache miss storm",
		"2026-10-13 12:04:00 DEBUG ping",
	}, "\n")
	batchLog := strings.Join([]string{
		"2026-10-14 02:00:00 INFO batch job started",
		"2026-10-14 02:45:12 WARN job is slower than usual",
		"2026-10-14 03:10:00 INFO batch job finished",
	}, "\n")

	// Invalid input is rejected with a normal error.
	if _, err := svc.Create("   "); err != nil {
		fmt.Println("rejected invalid input:", err)
	}

	for _, input := range []string{webLog, batchLog} {
		t, err := svc.Create(input)
		if err != nil {
			return err
		}
		fmt.Printf("created %s (%s)\n", t.ID, t.Status)
	}

	for _, t := range svc.List() {
		done, err := svc.Process(t.ID)
		if err != nil {
			return err
		}
		fmt.Printf("\n%s -> %s\n%s", done.ID, done.Status, done.Result)
	}

	// Processing a completed task again is an invalid operation.
	if _, err := svc.Process("task-1"); errors.Is(err, task.ErrInvalidTransition) {
		fmt.Println("\nrejected invalid operation:", err)
	}

	// Unknown tasks are reported as errors, not panics.
	if _, err := svc.Get("task-999"); errors.Is(err, task.ErrNotFound) {
		fmt.Println("rejected unknown task:", err)
	}

	return runPoolDemo(svc, webLog, batchLog)
}

// runPoolDemo shows the Checkpoint 2 path: tasks are submitted to a worker
// pool and processed concurrently, instead of synchronously by the caller.
func runPoolDemo(svc *task.Service, logs ...string) error {
	fmt.Println("\n--- worker pool demo ---")

	p := pool.New(svc, 2 /* workers */, 4 /* queue capacity */)

	ids := make([]string, len(logs))
	var wg sync.WaitGroup
	for i, input := range logs {
		t, err := svc.Create(input)
		if err != nil {
			return err
		}
		ids[i] = t.ID
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			if err := p.Submit(id); err != nil {
				fmt.Println("submit failed:", err)
			}
		}(t.ID)
	}
	wg.Wait() // all Submit calls returned; this does NOT mean processing is done

	if err := p.Shutdown(); err != nil { // waits for every accepted task to finish
		return err
	}

	for _, id := range ids {
		t, err := svc.Get(id)
		if err != nil {
			return err
		}
		fmt.Printf("\n%s -> %s\n", t.ID, t.Status)
		if t.Result != nil {
			fmt.Print(t.Result)
		}
	}

	// Submitting after shutdown is rejected, not a panic.
	late, err := svc.Create("2026-10-15 00:00:00 INFO late task")
	if err != nil {
		return err
	}
	if err := p.Submit(late.ID); errors.Is(err, pool.ErrStopped) {
		fmt.Println("\nrejected submission after shutdown:", err)
	}
	return nil
}
