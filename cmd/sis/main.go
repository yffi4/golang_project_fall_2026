// Command sis runs the SIS log-analysis service: an HTTP API in front of a
// bounded worker pool, with graceful shutdown on SIGINT/SIGTERM.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"sis/internal/analyzer"
	"sis/internal/api"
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
	addr := flag.String("addr", ":8080", "HTTP listen address")
	workers := flag.Int("workers", 4, "number of pool workers")
	queue := flag.Int("queue", 16, "task queue capacity")
	taskTimeout := flag.Duration("task-timeout", 30*time.Second, "max processing time per task (0 = none)")
	shutdownTimeout := flag.Duration("shutdown-timeout", 15*time.Second, "max time to wait for graceful shutdown")
	flag.Parse()

	svc := task.NewService(task.NewMemoryStore(), analyzer.LogAnalyzer{TopN: 3})
	p := pool.New(svc, *workers, *queue, pool.WithTaskTimeout(*taskTimeout))
	srv := &http.Server{
		Addr:              *addr,
		Handler:           api.New(svc, p),
		ReadHeaderTimeout: 5 * time.Second,
	}

	// stop is canceled by the first SIGINT/SIGTERM.
	stop, cancelSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancelSignals()

	serveErr := make(chan error, 1)
	go func() {
		log.Printf("listening on %s", *addr)
		serveErr <- srv.ListenAndServe()
	}()

	select {
	case err := <-serveErr: // failed to start (e.g. port in use)
		_ = p.Shutdown()
		return err
	case <-stop.Done():
		log.Println("shutdown requested")
	}

	// One deadline covers the whole shutdown.
	ctx, cancel := context.WithTimeout(context.Background(), *shutdownTimeout)
	defer cancel()

	// 1. Stop the HTTP server: the listener closes and in-flight requests
	//    finish. A request racing the pool shutdown below gets 503 (ErrStopped).
	var errs []error
	if err := srv.Shutdown(ctx); err != nil {
		errs = append(errs, fmt.Errorf("http shutdown: %w", err))
	}
	// 2. Stop accepting tasks, let the accepted ones finish, join the workers.
	//    If the deadline expires, running tasks are canceled.
	if err := p.ShutdownContext(ctx); err != nil {
		errs = append(errs, fmt.Errorf("pool shutdown: %w", err))
	}
	if err := errors.Join(errs...); err != nil {
		return err
	}
	log.Println("shutdown complete")
	return nil
}
