package workflow

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/goravel/framework/contracts/queue"
	schedulecontracts "github.com/goravel/framework/contracts/schedule"
	"github.com/goravel/framework/log"
	"github.com/goravel/framework/schedule"

	"github.com/freshost/goravel-workflows/contracts"
)

type wake struct{ e *Engine }

func (j wake) Signature() string { return "workflows.resume." + j.e.name }

func (j wake) Handle(args ...any) error {
	if len(args) != 1 {
		return errors.New("invalid wake-up")
	}
	id, ok := args[0].(string)
	if !ok || id == "" {
		return errors.New("invalid run ID")
	}
	return j.e.Resume(j.e.base, id)
}

const maxBatchesPerCycle = 8

// Dispatch reserves a short publication window. Even a successful publish is
// retried if the worker never claims it. No transaction spans a broker call.
func (e *Engine) Dispatch(ctx context.Context) error {
	for range maxBatchesPerCycle {
		if err := ctx.Err(); err != nil {
			return err
		}
		ids, err := e.Due(ctx)
		if err != nil {
			return err
		}
		var failure error
		for _, id := range ids {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := e.queues.Job(wake{e}, []queue.Arg{{Type: "string", Value: id}}).OnConnection(e.connection).OnQueue(e.name).Dispatch(); err != nil {
				failure = err
			}
		}
		if failure != nil || len(ids) < contracts.DueBatchSize {
			return failure
		}
	}
	return nil
}

// RunDispatcher owns its Goravel scheduler so stopping a worker never stops
// unrelated application tasks or leaves callbacks behind on restart.
func (e *Engine) RunDispatcher(ctx context.Context) error {
	if e.queues == nil {
		return ErrFakeUnsupported
	}
	if e.RetentionDays < 0 || e.RetentionDays > 36500 {
		return errors.New("invalid workflow retention")
	}

	pruner, ok := e.Store.(interface {
		Prune(context.Context, time.Time) (int64, error)
	})
	if e.RetentionDays != 0 && !ok {
		return errors.New("workflow store does not support retention")
	}

	dispatch := func() {
		if err := e.Dispatch(ctx); err != nil && ctx.Err() == nil {
			slog.Error("workflow dispatch failed", "queue", e.name, "error_type", fmt.Sprintf("%T", err))
		}
	}
	dispatch()
	if err := ctx.Err(); err != nil {
		return err
	}

	logger := &log.Application{Writer: log.NewWriter(ctx, slog.Default())}
	scheduler := schedule.NewApplication(nil, nil, logger, false)
	stopped := make(chan error, 1)
	event := scheduler.Call(func() {
		if ctx.Err() != nil {
			// Shutdown waits for callbacks, including this one.
			go func() { stopped <- scheduler.Shutdown() }()
			return
		}
		dispatch()
	}).EverySecond().SkipIfStillRunning().Name("workflows.dispatch." + e.name)
	events := []schedulecontracts.Event{event}
	if e.RetentionDays != 0 {
		prune := func() {
			cutoff := time.Now().UTC().AddDate(0, 0, -e.RetentionDays)
			for range maxBatchesPerCycle {
				if ctx.Err() != nil {
					return
				}
				count, err := pruner.Prune(ctx, cutoff)
				if err != nil && ctx.Err() == nil {
					slog.Error("workflow history pruning failed", "queue", e.name, "error_type", fmt.Sprintf("%T", err))
				}
				if err != nil || count < contracts.PruneBatchSize {
					return
				}
			}
		}
		prune()
		events = append(events, scheduler.Call(prune).Hourly().SkipIfStillRunning().Name("workflows.prune."+e.name))
	}
	scheduler.Register(events)
	scheduler.Run()
	if err := <-stopped; err != nil {
		return err
	}
	return ctx.Err()
}

func (e *Engine) Resume(ctx context.Context, id string) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	claim, err := e.Claim(ctx, id, e.Limit, e.lease)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	c := &Context{Context: ctx, e: e, ID: id, lease: claim.Lease, seen: map[string]bool{},
		event: Event{ID: id, Workflow: claim.Workflow, State: "claimed"}}
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(e.lease / 3)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				heartbeat, stop := context.WithTimeout(ctx, e.lease/3)
				err := c.lease.Renew(heartbeat, e.lease)
				stop()
				if err != nil {
					cancel()
					return
				}
			}
		}
	}()
	defer func() { cancel(); <-done }()
	e.emit(c.event)
	fn := e.handlers[claim.Workflow]
	switch {
	case fn == nil:
		c.event.State = "waiting"
		c.event.FailureCode = "definition_unavailable"
		at := time.Now().Add(time.Minute)
		if waiter, ok := c.lease.(contracts.DefinitionWaiter); ok {
			err = waiter.WaitForDefinition(ctx, at)
		} else {
			err = c.lease.Suspend(ctx, at, "", 0)
		}
		if err == nil {
			slog.Warn("workflow definition unavailable", "queue", e.name, "workflow", claim.Workflow)
		}
	case json.Unmarshal(claim.Journal, &c.journal) != nil || !c.validJournal():
		err = c.fail("journal_decoding")
	default:
		err = c.execute(fn, claim.Input)
	}
	if err != nil {
		return err
	}
	e.emit(c.event)
	return nil
}

func (e *Engine) Worker() queue.Worker {
	if e.queues == nil {
		return unsupportedWorker{}
	}
	return e.queues.Worker(queue.Args{Connection: e.connection, Queue: e.name, Tries: 1})
}

// WithContext binds worker job execution to a host lifecycle before startup.
func (e *Engine) WithContext(ctx context.Context) { e.base = ctx }
