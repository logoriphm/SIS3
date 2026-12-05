package store

import (
	"errors"
	"sync"
	"time"

	"sis/internal/task"
)


var (
	ErrNotFound = errors.New("task not found")
	ErrExists   = errors.New("task already exists")
)


type Store struct {
	mu    sync.RWMutex
	tasks map[string]*task.Task
}

func New() *Store {
	return &Store{tasks: make(map[string]*task.Task)}
}


func (s *Store) Add(t task.Task) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.tasks[t.ID]; ok {
		return ErrExists
	}
	s.tasks[t.ID] = &t
	return nil
}


func (s *Store) Get(id string) (task.Task, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	t, ok := s.tasks[id]
	if !ok {
		return task.Task{}, ErrNotFound
	}
	return clone(t), nil
}


func (s *Store) Delete(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.tasks, id)
}


func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.tasks)
}


func (s *Store) Update(id string, fn func(t *task.Task)) (snapshot task.Task, applied bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, found := s.tasks[id]
	if !found {
		return task.Task{}, false, ErrNotFound
	}
	if t.Status.IsFinal() {
		return clone(t), false, nil
	}
	fn(t)
	t.UpdatedAt = time.Now().UTC()
	return clone(t), true, nil
}

func clone(t *task.Task) task.Task {
	c := *t
	if t.Result != nil {
		r := *t.Result
		r.TopWords = append([]task.WordCount(nil), t.Result.TopWords...)
		c.Result = &r
	}
	return c
}
