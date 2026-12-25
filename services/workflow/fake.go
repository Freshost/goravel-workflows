package workflow

import (
	"context"
	"errors"
	"sync"
	"time"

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
	r.Engine = &Engine{name: "default", handlers: make(map[string]handler), Store: &recordingStore{recorder: r}}
	return r
}

// ErrFakeUnsupported indicates an operation that needs a real workflow engine.
var ErrFakeUnsupported = errors.New("fake workflows only record admission")

type recordingStore struct {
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
	return "", nil, ErrFakeUnsupported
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

func (*recordingStore) Migrate(context.Context) error         { return ErrFakeUnsupported }
func (*recordingStore) Due(context.Context) ([]string, error) { return nil, ErrFakeUnsupported }
func (*recordingStore) Claim(context.Context, string, int, time.Duration) (*contracts.Claim, error) {
	return nil, ErrFakeUnsupported
}
func (*recordingStore) Signal(context.Context, string, string, string, any) error {
	return ErrFakeUnsupported
}
func (*recordingStore) Cancel(context.Context, string, bool) error      { return ErrFakeUnsupported }
func (*recordingStore) Schedule(context.Context, models.Schedule) error { return ErrFakeUnsupported }
func (*recordingStore) Schedules(context.Context, string) ([]models.Schedule, error) {
	return nil, ErrFakeUnsupported
}
func (*recordingStore) Unschedule(context.Context, string) error { return ErrFakeUnsupported }

type unsupportedWorker struct{}

func (unsupportedWorker) Run() error      { return ErrFakeUnsupported }
func (unsupportedWorker) Shutdown() error { return ErrFakeUnsupported }
