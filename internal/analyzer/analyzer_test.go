package analyzer

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func lines(ls ...string) string { return strings.Join(ls, "\n") }

var sampleLog = lines(
	"2026-10-13 12:00:01 INFO server started",
	"2026-10-13 12:00:05 WARN disk usage 85%",
	"2026-10-13 12:01:10 ERROR database timeout",
	"2026-10-13 12:02:00 ERROR database timeout",
	"2026-10-13 12:03:30 ERROR cache miss storm",
	"2026-10-13 12:04:00 DEBUG ping",
	"this line is garbage",
	"",
)

func TestValidate(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		wantErr error
	}{
		{"valid log", sampleLog, nil},
		{"single valid line", "2026-10-13 12:00:01 INFO ok", nil},
		{"lowercase level is accepted", "2026-10-13 12:00:01 error boom", nil},
		{"empty", "", ErrEmptyInput},
		{"whitespace only", "  \n\t \n", ErrEmptyInput},
		{"only garbage", "hello\nworld", ErrNoValidEntries},
		{"unknown level", "2026-10-13 12:00:01 FATAL boom", ErrNoValidEntries},
		{"bad timestamp", "2026-13-45 99:00:01 INFO boom", ErrNoValidEntries},
		{"missing message", "2026-10-13 12:00:01 INFO", ErrNoValidEntries},
	}
	a := LogAnalyzer{}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := a.Validate(tt.input)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Validate() error = %v, want %v", err, tt.wantErr)
			}
		})
	}
}

func TestProcess(t *testing.T) {
	res, err := LogAnalyzer{}.Process(sampleLog)
	if err != nil {
		t.Fatalf("Process() unexpected error: %v", err)
	}

	if res.TotalLines != 7 || res.ValidEntries != 6 || res.MalformedLines != 1 {
		t.Errorf("line counts = total %d valid %d malformed %d, want 7/6/1",
			res.TotalLines, res.ValidEntries, res.MalformedLines)
	}

	wantLevels := map[Level]int{LevelDebug: 1, LevelInfo: 1, LevelWarn: 1, LevelError: 3}
	for l, want := range wantLevels {
		if got := res.LevelCounts[l]; got != want {
			t.Errorf("LevelCounts[%s] = %d, want %d", l, got, want)
		}
	}

	wantFirst := time.Date(2026, 10, 13, 12, 0, 1, 0, time.UTC)
	wantLast := time.Date(2026, 10, 13, 12, 4, 0, 0, time.UTC)
	if !res.FirstEntry.Equal(wantFirst) || !res.LastEntry.Equal(wantLast) {
		t.Errorf("range = %v .. %v, want %v .. %v", res.FirstEntry, res.LastEntry, wantFirst, wantLast)
	}
	if want := 3*time.Minute + 59*time.Second; res.TimeSpan != want {
		t.Errorf("TimeSpan = %v, want %v", res.TimeSpan, want)
	}
	if res.ErrorRate != 0.5 {
		t.Errorf("ErrorRate = %v, want 0.5", res.ErrorRate)
	}

	wantTop := []MessageCount{{"database timeout", 2}, {"cache miss storm", 1}}
	if len(res.TopErrors) != len(wantTop) {
		t.Fatalf("TopErrors = %v, want %v", res.TopErrors, wantTop)
	}
	for i := range wantTop {
		if res.TopErrors[i] != wantTop[i] {
			t.Errorf("TopErrors[%d] = %v, want %v", i, res.TopErrors[i], wantTop[i])
		}
	}
}

func TestProcessUnorderedTimestamps(t *testing.T) {
	input := lines(
		"2026-10-13 12:10:00 INFO later",
		"2026-10-13 12:00:00 INFO earlier",
	)
	res, err := LogAnalyzer{}.Process(input)
	if err != nil {
		t.Fatal(err)
	}
	if res.FirstEntry.After(res.LastEntry) || res.TimeSpan != 10*time.Minute {
		t.Errorf("first=%v last=%v span=%v, want span 10m with first before last",
			res.FirstEntry, res.LastEntry, res.TimeSpan)
	}
}

func TestTopErrorsLimitAndTieBreak(t *testing.T) {
	input := lines(
		"2026-10-13 12:00:00 ERROR b",
		"2026-10-13 12:00:01 ERROR a",
		"2026-10-13 12:00:02 ERROR c",
		"2026-10-13 12:00:03 ERROR c",
		"2026-10-13 12:00:04 ERROR d",
	)
	tests := []struct {
		name string
		topN int
		want []string
	}{
		{"default limit is 3", 0, []string{"c", "a", "b"}},
		{"custom limit 2", 2, []string{"c", "a"}},
		{"limit larger than data", 10, []string{"c", "a", "b", "d"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			res, err := LogAnalyzer{TopN: tt.topN}.Process(input)
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, m := range res.TopErrors {
				got = append(got, m.Message)
			}
			if strings.Join(got, ",") != strings.Join(tt.want, ",") {
				t.Errorf("TopErrors = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestProcessInvalidInput(t *testing.T) {
	if _, err := (LogAnalyzer{}).Process("   "); !errors.Is(err, ErrEmptyInput) {
		t.Errorf("blank input: error = %v, want ErrEmptyInput", err)
	}
	if _, err := (LogAnalyzer{}).Process("garbage"); !errors.Is(err, ErrNoValidEntries) {
		t.Errorf("garbage input: error = %v, want ErrNoValidEntries", err)
	}
}

func TestResultCloneIsDeep(t *testing.T) {
	res, err := LogAnalyzer{}.Process(sampleLog)
	if err != nil {
		t.Fatal(err)
	}
	c := res.Clone()
	c.LevelCounts[LevelError] = 99
	c.TopErrors[0].Count = 99

	if res.LevelCounts[LevelError] != 3 || res.TopErrors[0].Count != 2 {
		t.Error("modifying the clone changed the original")
	}
}

func TestProcessContextCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := (LogAnalyzer{}).ProcessContext(ctx, "2026-10-13 12:00:01 INFO hi"); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if _, err := (LogAnalyzer{}).ProcessContext(context.Background(), "2026-10-13 12:00:01 INFO hi"); err != nil {
		t.Fatalf("live context: %v", err)
	}
}
