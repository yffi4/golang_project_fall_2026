// Package analyzer contains the domain logic of the SIS project:
// parsing plain-text application logs and calculating statistics from them.
package analyzer

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
)

// TimeLayout is the timestamp format expected at the start of every log line.
const TimeLayout = "2006-01-02 15:04:05"

// DefaultTopN is the number of most frequent error messages reported
// when LogAnalyzer.TopN is not set.
const DefaultTopN = 3

// Expected application errors. Callers check them with errors.Is.
var (
	ErrEmptyInput     = errors.New("log input is empty")
	ErrNoValidEntries = errors.New("no valid log entries found")
	errMalformedLine  = errors.New("malformed log line")
)

// Level is the severity of a log entry.
type Level string

const (
	LevelDebug Level = "DEBUG"
	LevelInfo  Level = "INFO"
	LevelWarn  Level = "WARN"
	LevelError Level = "ERROR"
)

// levels lists all supported levels in display order.
var levels = []Level{LevelDebug, LevelInfo, LevelWarn, LevelError}

func (l Level) valid() bool {
	return slices.Contains(levels, l)
}

// Entry is a single parsed log line.
type Entry struct {
	Time    time.Time
	Level   Level
	Message string
}

// MessageCount is an error message together with how often it occurred.
type MessageCount struct {
	Message string
	Count   int
}

// Result is the output of analyzing a log.
type Result struct {
	TotalLines     int           // non-blank lines in the input
	ValidEntries   int           // lines that were parsed successfully
	MalformedLines int           // non-blank lines that could not be parsed
	LevelCounts    map[Level]int // number of entries per level (all levels present)
	FirstEntry     time.Time     // earliest timestamp
	LastEntry      time.Time     // latest timestamp
	TimeSpan       time.Duration // LastEntry - FirstEntry
	ErrorRate      float64       // ERROR entries / valid entries, in [0, 1]
	TopErrors      []MessageCount
}

// Clone returns a deep copy of r, so the copy shares no map or slice with it.
func (r Result) Clone() Result {
	c := r
	c.LevelCounts = maps.Clone(r.LevelCounts)
	c.TopErrors = slices.Clone(r.TopErrors)
	return c
}

// String renders the result as a short human-readable report.
func (r Result) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "lines: %d total, %d valid, %d malformed\n", r.TotalLines, r.ValidEntries, r.MalformedLines)
	for _, l := range levels {
		fmt.Fprintf(&b, "  %-5s %d\n", l, r.LevelCounts[l])
	}
	fmt.Fprintf(&b, "period: %s -> %s (%s)\n", r.FirstEntry.Format(TimeLayout), r.LastEntry.Format(TimeLayout), r.TimeSpan)
	fmt.Fprintf(&b, "error rate: %.1f%%\n", r.ErrorRate*100)
	if len(r.TopErrors) > 0 {
		b.WriteString("top errors:\n")
		for _, e := range r.TopErrors {
			fmt.Fprintf(&b, "  %dx %s\n", e.Count, e.Message)
		}
	}
	return b.String()
}

// Processor validates and processes task input. It is the seam between the
// task lifecycle code and the domain logic: the service depends only on this
// interface, so tests can substitute a fake implementation.
type Processor interface {
	Validate(input string) error
	Process(input string) (Result, error)
}

// ContextProcessor is an optional extension of Processor: a processor that
// can stop early when ctx is canceled or its deadline passes. The task
// service uses it when available and falls back to Process otherwise.
type ContextProcessor interface {
	Processor
	ProcessContext(ctx context.Context, input string) (Result, error)
}

// ctxCheckEvery is how many log entries are aggregated between context checks.
const ctxCheckEvery = 256

// LogAnalyzer is the Processor for log analysis. It is a small, stateless
// configuration struct, so it uses value receivers.
type LogAnalyzer struct {
	// TopN is how many of the most frequent ERROR messages to report.
	// Values <= 0 mean DefaultTopN.
	TopN int
}

var _ ContextProcessor = LogAnalyzer{}

// Validate rejects blank input and input without a single parsable log line.
func (a LogAnalyzer) Validate(input string) error {
	_, _, err := parseValid(input)
	return err
}

// Process parses the log and calculates level counts, time range,
// error rate and the most frequent error messages.
func (a LogAnalyzer) Process(input string) (Result, error) {
	return a.ProcessContext(context.Background(), input)
}

// ProcessContext is Process, but it returns ctx.Err() as soon as it notices
// that ctx is done (checked before parsing and every ctxCheckEvery entries).
func (a LogAnalyzer) ProcessContext(ctx context.Context, input string) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	entries, malformed, err := parseValid(input)
	if err != nil {
		return Result{}, err
	}

	res := Result{
		TotalLines:     len(entries) + malformed,
		ValidEntries:   len(entries),
		MalformedLines: malformed,
		LevelCounts:    make(map[Level]int, len(levels)),
		FirstEntry:     entries[0].Time,
		LastEntry:      entries[0].Time,
	}
	for _, l := range levels {
		res.LevelCounts[l] = 0
	}

	errorMessages := make(map[string]int)
	for i, e := range entries {
		if i%ctxCheckEvery == 0 {
			if err := ctx.Err(); err != nil {
				return Result{}, err
			}
		}
		res.LevelCounts[e.Level]++
		if e.Time.Before(res.FirstEntry) {
			res.FirstEntry = e.Time
		}
		if e.Time.After(res.LastEntry) {
			res.LastEntry = e.Time
		}
		if e.Level == LevelError {
			errorMessages[e.Message]++
		}
	}
	res.TimeSpan = res.LastEntry.Sub(res.FirstEntry)
	res.ErrorRate = float64(res.LevelCounts[LevelError]) / float64(res.ValidEntries)
	res.TopErrors = topMessages(errorMessages, a.topN())
	return res, nil
}

func (a LogAnalyzer) topN() int {
	if a.TopN <= 0 {
		return DefaultTopN
	}
	return a.TopN
}

// topMessages returns up to n messages sorted by count (descending),
// ties broken alphabetically so the result is deterministic.
func topMessages(counts map[string]int, n int) []MessageCount {
	top := make([]MessageCount, 0, len(counts))
	for msg, c := range counts {
		top = append(top, MessageCount{Message: msg, Count: c})
	}
	slices.SortFunc(top, func(a, b MessageCount) int {
		if a.Count != b.Count {
			return b.Count - a.Count
		}
		return strings.Compare(a.Message, b.Message)
	})
	if len(top) > n {
		top = top[:n]
	}
	return top
}

// parseValid parses the input and returns the valid entries and the number of
// malformed lines. It fails if the input is blank or has no valid entries.
func parseValid(input string) ([]Entry, int, error) {
	if strings.TrimSpace(input) == "" {
		return nil, 0, ErrEmptyInput
	}
	entries, malformed := parse(input)
	if len(entries) == 0 {
		return nil, malformed, fmt.Errorf("%w (%d malformed lines)", ErrNoValidEntries, malformed)
	}
	return entries, malformed, nil
}

// parse splits the input into lines; blank lines are ignored,
// unparsable ones are counted as malformed.
func parse(input string) (entries []Entry, malformed int) {
	for _, line := range strings.Split(input, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		e, err := parseLine(line)
		if err != nil {
			malformed++
			continue
		}
		entries = append(entries, e)
	}
	return entries, malformed
}

// parseLine parses "YYYY-MM-DD HH:MM:SS LEVEL message".
func parseLine(line string) (Entry, error) {
	parts := strings.SplitN(line, " ", 4)
	if len(parts) < 4 {
		return Entry{}, fmt.Errorf("%w: expected 4 fields, got %d", errMalformedLine, len(parts))
	}
	ts, err := time.Parse(TimeLayout, parts[0]+" "+parts[1])
	if err != nil {
		return Entry{}, fmt.Errorf("%w: bad timestamp: %v", errMalformedLine, err)
	}
	level := Level(strings.ToUpper(parts[2]))
	if !level.valid() {
		return Entry{}, fmt.Errorf("%w: unknown level %q", errMalformedLine, parts[2])
	}
	return Entry{Time: ts, Level: level, Message: strings.TrimSpace(parts[3])}, nil
}
