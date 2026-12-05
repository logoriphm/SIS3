package task

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestValidate(t *testing.T) {
	tests := []struct {
		name string
		text string
		want error
	}{
		{"ok", "hello", nil},
		{"empty", "", ErrEmptyText},
		{"spaces only", " \n\t ", ErrEmptyText},
		{"max length", strings.Repeat("a", MaxTextLength), nil},
		{"too long", strings.Repeat("a", MaxTextLength+1), ErrTextLong},
		{"length counted in runes", strings.Repeat("я", MaxTextLength), nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := Validate(tc.text); !errors.Is(got, tc.want) {
				t.Fatalf("Validate() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestNewCreatesUniqueQueuedTasks(t *testing.T) {
	seen := make(map[string]bool)
	for i := 0; i < 1000; i++ {
		tk, err := New("text")
		if err != nil {
			t.Fatal(err)
		}
		if tk.Status != StatusQueued {
			t.Fatalf("status = %q, want queued", tk.Status)
		}
		if seen[tk.ID] {
			t.Fatalf("duplicate id %q", tk.ID)
		}
		seen[tk.ID] = true
	}
}

func TestNewRejectsInvalidInput(t *testing.T) {
	if _, err := New("  "); !errors.Is(err, ErrEmptyText) {
		t.Fatalf("err = %v, want ErrEmptyText", err)
	}
}

func TestStatusIsFinal(t *testing.T) {
	final := []Status{StatusCompleted, StatusFailed, StatusTimedOut, StatusCanceled}
	for _, s := range final {
		if !s.IsFinal() {
			t.Errorf("%q should be final", s)
		}
	}
	for _, s := range []Status{StatusQueued, StatusProcessing} {
		if s.IsFinal() {
			t.Errorf("%q should not be final", s)
		}
	}
}

func TestAnalyze(t *testing.T) {
	res, err := Analyze(context.Background(), "Hello Go world")
	if err != nil {
		t.Fatal(err)
	}
	if res.Words != 3 || res.Characters != 14 || res.Lines != 1 || res.UniqueWords != 3 {
		t.Fatalf("unexpected result: %+v", res)
	}
}

func TestAnalyzeTopWordsAndLines(t *testing.T) {
	res, err := Analyze(context.Background(), "the cat and the dog\nThe end, and so on")
	if err != nil {
		t.Fatal(err)
	}
	if res.Lines != 2 {
		t.Errorf("lines = %d, want 2", res.Lines)
	}
	if res.Words != 10 {
		t.Errorf("words = %d, want 10", res.Words)
	}
	if len(res.TopWords) == 0 || res.TopWords[0] != (WordCount{"the", 3}) {
		t.Errorf("top word = %+v, want {the 3}", res.TopWords)
	}
	if res.TopWords[1] != (WordCount{"and", 2}) {
		t.Errorf("second word = %+v, want {and 2}", res.TopWords[1])
	}
}

func TestAnalyzeUnicode(t *testing.T) {
	res, err := Analyze(context.Background(), "Привет, мир! Привет")
	if err != nil {
		t.Fatal(err)
	}
	if res.Words != 3 || res.UniqueWords != 2 || res.Characters != 19 {
		t.Fatalf("unexpected result: %+v", res)
	}
}

func TestAnalyzeCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	res, err := Analyze(ctx, strings.Repeat("word ", 10_000))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if res.Words != 0 {
		t.Fatalf("partial result must be discarded, got %+v", res)
	}
}

func TestAnalyzeDeadlineExceeded(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 0)
	defer cancel()
	<-ctx.Done()
	if _, err := Analyze(ctx, "a b c"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want DeadlineExceeded", err)
	}
}
