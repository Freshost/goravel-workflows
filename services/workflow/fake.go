package workflow

import (
	"context"
	"errors"
	"sync"

	"github.com/goravel/framework/contracts/database/orm"

	"github.com/freshost/goravel-workflows/contracts"
	"github.com/freshost/goravel-workflows/models"
)

// Recorder captures admission requests without running handlers or opening a queue.
type Recorder struct {
	Engine   *Engine
	mu       sync.Mutex
	requests map[string]models.Request
}

// Fake creates an isolated producer for Start and EnqueueInTransaction tests.
func Fake() *Recorder {
	r := &Recorder{requests: make(map[string]models.Request)}
	r.Engine = &Engine{name: "default", Store: &recordingStore{recorder: r}}
	return r
}

type recordingStore struct {
	contracts.Store
	recorder *Recorder
}

func (*recordingStore) QueueName() string { return "default" }

func (f *recordingStore) Create(ctx context.Context, r models.Request) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return f.record(r)
}

func (f *recordingStore) CreateTx(_ orm.Query, r models.Request) error { return f.record(r) }

func (f *recordingStore) Read(context.Context, string, string) (string, []byte, error) {
	return "", nil, errors.New("fake workflows only record admission")
}

func (f *recordingStore) record(r models.Request) error {
	rec := f.recorder
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if previous, ok := rec.requests[r.ID]; ok && (previous.Options != r.Options || previous.Workflow != r.Workflow || string(previous.Input) != string(r.Input)) {
		return contracts.ErrConflict
	}
	rec.requests[r.ID] = r
	return nil
}

func (r *Recorder) AssertStarted(t interface {
	Helper()
	Errorf(string, ...any)
}, name, id string) {
	t.Helper()
	r.mu.Lock()
	req, ok := r.requests[id]
	r.mu.Unlock()
	if !ok || req.Workflow != name {
		t.Errorf("expected workflow %q with ID %q to have started", name, id)
	}
}
