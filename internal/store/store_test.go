package store

import (
	"errors"
	"fmt"
	"sync"
	"testing"

	"sis/internal/task"
)

func TestAddGet(t *testing.T) {
	s := New()
	tk := task.Task{ID: "a", Text: "x", Status: task.StatusQueued}
	if err := s.Add(tk); err != nil {
		t.Fatal(err)
	}
	got, err := s.Get("a")
	if err != nil || got.ID != "a" || got.Status != task.StatusQueued {
		t.Fatalf("Get() = %+v, %v", got, err)
	}
	if err := s.Add(tk); !errors.Is(err, ErrExists) {
		t.Fatalf("duplicate Add err = %v, want ErrExists", err)
	}
	if _, err := s.Get("missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get missing err = %v, want ErrNotFound", err)
	}
}

func TestDelete(t *testing.T) {
	s := New()
	_ = s.Add(task.Task{ID: "a"})
	s.Delete("a")
	s.Delete("a") // idempotent
	if s.Len() != 0 {
		t.Fatalf("Len = %d, want 0", s.Len())
	}
}

func TestUpdateAndFinalImmutability(t *testing.T) {
	s := New()
	_ = s.Add(task.Task{ID: "a", Status: task.StatusQueued})

	snap, applied, err := s.Update("a", func(t *task.Task) { t.Status = task.StatusCompleted })
	if err != nil || !applied || snap.Status != task.StatusCompleted {
		t.Fatalf("Update = %+v, %v, %v", snap, applied, err)
	}

	// A final task must not change any more.
	snap, applied, err = s.Update("a", func(t *task.Task) { t.Status = task.StatusFailed })
	if err != nil || applied || snap.Status != task.StatusCompleted {
		t.Fatalf("Update of final task = %+v, %v, %v", snap, applied, err)
	}

	if _, _, err := s.Update("missing", func(*task.Task) {}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("err = %v, want ErrNotFound", err)
	}
}

func TestGetReturnsIndependentCopy(t *testing.T) {
	s := New()
	_ = s.Add(task.Task{ID: "a", Status: task.StatusQueued})
	_, _, _ = s.Update("a", func(t *task.Task) {
		t.Status = task.StatusCompleted
		t.Result = &task.Result{Words: 1, TopWords: []task.WordCount{{Word: "x", Count: 1}}}
	})

	c1, _ := s.Get("a")
	c1.Result.Words = 999
	c1.Result.TopWords[0].Word = "hacked"

	c2, _ := s.Get("a")
	if c2.Result.Words != 1 || c2.Result.TopWords[0].Word != "x" {
		t.Fatalf("store state leaked through a snapshot: %+v", c2.Result)
	}
}

func TestConcurrentAccess(t *testing.T) {
	s := New()
	const n = 100
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			id := fmt.Sprintf("t%d", i)
			if err := s.Add(task.Task{ID: id, Status: task.StatusQueued}); err != nil {
				t.Error(err)
				return
			}
			_, _, _ = s.Update(id, func(t *task.Task) { t.Status = task.StatusProcessing })
			_, _ = s.Get(id)
			_ = s.Len()
		}(i)
	}
	wg.Wait()
	if s.Len() != n {
		t.Fatalf("Len = %d, want %d", s.Len(), n)
	}
}
