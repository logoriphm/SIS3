package task

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"
)


type Status string

const (

	StatusQueued Status = "queued"

	StatusProcessing Status = "processing"

	StatusCompleted Status = "completed"

	StatusFailed Status = "failed"

	StatusTimedOut Status = "timed_out"

	StatusCanceled Status = "canceled"
)


func (s Status) IsFinal() bool {
	switch s {
	case StatusCompleted, StatusFailed, StatusTimedOut, StatusCanceled:
		return true
	}
	return false
}


const MaxTextLength = 100_000


var (
	ErrEmptyText = errors.New("text must not be empty")
	ErrTextLong  = fmt.Errorf("text must not be longer than %d characters", MaxTextLength)
)


type WordCount struct {
	Word  string `json:"word"`
	Count int    `json:"count"`
}


type Result struct {
	Words       int         `json:"words"`
	Characters  int         `json:"characters"`
	Lines       int         `json:"lines"`
	UniqueWords int         `json:"unique_words"`
	TopWords    []WordCount `json:"top_words"`
}


type Task struct {
	ID        string
	Text      string
	Status    Status
	Result    *Result
	Error     string
	CreatedAt time.Time
	UpdatedAt time.Time
}


func Validate(text string) error {
	if strings.TrimSpace(text) == "" {
		return ErrEmptyText
	}
	if n := len([]rune(text)); n > MaxTextLength {
		return ErrTextLong
	}
	return nil
}


func New(text string) (Task, error) {
	if err := Validate(text); err != nil {
		return Task{}, err
	}
	id, err := NewID()
	if err != nil {
		return Task{}, err
	}
	now := time.Now().UTC()
	return Task{ID: id, Text: text, Status: StatusQueued, CreatedAt: now, UpdatedAt: now}, nil
}


func NewID() (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generate id: %w", err)
	}
	return "task-" + hex.EncodeToString(b[:]), nil
}
