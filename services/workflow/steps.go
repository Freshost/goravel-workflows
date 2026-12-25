package workflow

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"time"

	"github.com/freshost/goravel-workflows/contracts"
)

// Context is single-threaded. Start multiple children before awaiting their results.
type Context struct {
	context.Context
	ID      string
	e       *Engine
	lease   contracts.Lease
	seen    map[string]bool
	journal map[string]record
	event   Event
}

type record struct {
	Kind     string
	Data     json.RawMessage `json:",omitempty"`
	Attempts int             `json:",omitempty"`
	Until    time.Time
	Failure  string `json:",omitempty"`
	Signal   int64  `json:",omitempty"`
}

type Retry struct {
	MaxRetries int
	Base, Max  time.Duration
	Retryable  func(error) bool
}

type pause struct {
	at    time.Time
	topic string
	child string
}

// RecheckAfter releases the worker until the next observation of durable
// external state. Return it from a handler, never from a step callback.
// Unlike Sleep it starts a fresh observation without adding journal entries.
func RecheckAfter(delay time.Duration) error {
	return recheck{delay}
}

type recheck struct{ delay time.Duration }

func (recheck) Error() string { return "workflow awaiting another observation" }

type abort struct{ err error }

func must(err error) {
	if err != nil {
		panic(abort{err})
	}
}

const defaultTransientRetries = 5

func (c *Context) fail(code string) error {
	c.event.State = "failed"
	c.event.FailureCode = code
	if store, ok := c.lease.(contracts.FailureRecorder); ok {
		return store.Fail(c, code)
	}
	return c.lease.Finish(c, nil, false)
}

func (c *Context) execute(fn handler, input []byte) (err error) {
	defer func() {
		switch v := recover().(type) {
		case nil:
		case pause:
			c.event.State = "waiting"
			if v.child != "" {
				err = c.lease.(contracts.ChildWaiter).SuspendChild(c, v.child, v.at)
				return
			}
			err = c.lease.Suspend(c, v.at, v.topic, c.cursor(v.topic))
		case terminalFailure:
			err = c.fail(string(v))
		case abort:
			err = v.err
		default:
			err = c.fail("panic")
		}
	}()
	out, runErr := fn(c, input)
	if wait, ok := runErr.(recheck); ok {
		c.event.State = "waiting"
		return c.lease.Suspend(c, time.Now().Add(wait.delay), "", 0)
	}
	if IsTransient(runErr) {
		// Empty keys are forbidden in user steps and reserved for handler retries.
		r := c.journal[""]
		if r.Attempts >= defaultTransientRetries {
			return c.fail("transient_exhausted")
		}
		r.Kind = "handler"
		r.Attempts++
		c.save("", r)
		c.event.State = "waiting"
		return c.lease.Suspend(c, time.Now().Add(5*time.Second), "", 0)
	}
	if runErr != nil {
		if errors.Is(runErr, ErrFailed) {
			return c.fail("step_failed")
		}
		if errors.Is(runErr, context.DeadlineExceeded) {
			return c.fail("timeout")
		}
		if errors.Is(runErr, ErrCancelled) {
			return c.fail("cancelled_dependency")
		}
		return c.fail("handler_error")
	}
	data, err := json.Marshal(out)
	if err != nil {
		return c.fail("result_encoding")
	}
	err = c.lease.Finish(c, data, true)
	if errors.Is(err, contracts.ErrInvalidPayload) {
		return c.fail("result_encoding")
	}
	if err == nil {
		c.event.State = "completed"
	}
	return err
}

func (c *Context) begin(key, kind string) record {
	must(c.Err())
	r := c.journal[key]
	if key == "" || c.seen[key] || (r.Kind != "" && r.Kind != kind) {
		panic("invalid workflow history")
	}
	c.seen[key] = true
	r.Kind = kind
	return r
}

func (c *Context) save(key string, r record) {
	c.journal[key] = r
	b, err := json.Marshal(c.journal)
	if err != nil {
		panic(terminalFailure("checkpoint_encoding"))
	}
	err = c.lease.Checkpoint(c, b)
	if errors.Is(err, contracts.ErrInvalidPayload) {
		panic(terminalFailure("checkpoint_encoding"))
	}
	must(err)
}

type terminalFailure string

// JSON null silently leaves scalar destinations at their zero value. A null
// approval must not become a valid rejection. Respect custom JSON decoders.
func unmarshalPayload[T any](data []byte, out *T) error {
	if bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
		switch reflect.TypeFor[T]().Kind() {
		case reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		default:
			if _, ok := any(out).(json.Unmarshaler); !ok {
				return &json.UnmarshalTypeError{Value: "null", Type: reflect.TypeFor[T]()}
			}
		}
	}
	return json.Unmarshal(data, out)
}

func decodePayload[T any](data []byte, failure terminalFailure) (out T) {
	if err := unmarshalPayload(data, &out); err != nil {
		panic(failure)
	}
	return out
}

func decode[T any](r record, failure terminalFailure) (out T, err error) {
	if r.Data != nil {
		out = decodePayload[T](r.Data, failure)
	}
	switch r.Failure {
	case "timeout":
		err = context.DeadlineExceeded
	case "cancelled":
		err = ErrCancelled
	case "failed", "transient_exhausted":
		err = ErrFailed
	}
	return
}

// Step replays a durable JSON result. Return sanitized error details in T if
// callers need them on replay. Raw error text is never persisted.
func Step[T any](c *Context, key string, p Retry, fn func(context.Context) (T, error)) (T, error) {
	r := c.begin(key, "step")
	if r.Data != nil {
		return decode[T](r, "step_decoding")
	}
	if time.Now().Before(r.Until) {
		panic(pause{at: r.Until})
	}
	// Fence the external call before executing it. External services still need
	// an idempotency key for the gap between a side effect and its checkpoint.
	must(c.lease.Renew(c, c.e.lease))
	out, err := fn(c)
	must(c.Err())
	r.Attempts++
	if IsTransient(err) && p.Retryable == nil && p.MaxRetries == 0 {
		if r.Attempts <= defaultTransientRetries {
			c.save(key, r)
			panic(pause{at: time.Now().Add(5 * time.Second)})
		}
		r.Failure = "transient_exhausted"
	}
	if err != nil && r.Attempts <= p.MaxRetries && (p.Retryable == nil || p.Retryable(err)) {
		delay, cap := p.Base, p.Max
		if delay <= 0 {
			delay = time.Second
		}
		if cap <= 0 {
			cap = time.Minute
		}
		for i := 1; i < r.Attempts && delay < cap; i++ {
			delay += min(delay, cap-delay)
		}
		r.Until = time.Now().Add(min(delay, cap))
		c.save(key, r)
		panic(pause{at: r.Until})
	}
	if err != nil && r.Failure == "" {
		r.Failure = "failed"
	}
	data, marshalErr := json.Marshal(out)
	if marshalErr != nil {
		panic(terminalFailure("checkpoint_encoding"))
	}
	r.Data = data
	c.save(key, r)
	return decode[T](r, "step_decoding")
}

func Sleep(c *Context, key string, d time.Duration) {
	r := c.begin(key, "sleep")
	if r.Until.IsZero() {
		r.Until = time.Now().Add(d)
		c.save(key, r)
	}
	if time.Now().Before(r.Until) {
		panic(pause{at: r.Until})
	}
}

// validJournal checks every checkpoint before any handler can cause side effects.
// A missing kind or result must not turn a completed step into a fresh call.
func (c *Context) validJournal() bool {
	if c.journal == nil {
		return false
	}
	for key, r := range c.journal {
		if !r.valid(key) {
			return false
		}
	}
	return true
}

func (r record) valid(key string) bool {
	if key == "" {
		return r.Kind == "handler" && r.Attempts > 0 && r.Data == nil && r.Failure == "" && r.Signal == 0 && r.Until.IsZero()
	}
	if r.Kind == "step" {
		if r.Attempts < 0 || r.Signal != 0 {
			return false
		}
		// A pending retry has attempts but no result. Legacy results may omit Attempts.
		if r.Data == nil {
			return r.Attempts > 0 && r.Failure == ""
		}
		return r.Failure == "" || r.Failure == "failed" || r.Failure == "transient_exhausted"
	}
	if r.Attempts != 0 {
		return false
	}
	if r.Kind == "sleep" {
		return !r.Until.IsZero() && r.Data == nil && r.Failure == "" && r.Signal == 0
	}
	kind, name, _ := strings.Cut(r.Kind, ":")
	if name == "" || (kind != "signal" && kind != "child") {
		return false
	}
	if r.Data != nil {
		if kind == "signal" {
			return r.Signal > 0 && r.Failure == ""
		}
		return r.Signal == 0 && r.Failure == ""
	}
	if r.Signal != 0 {
		return false
	}
	switch r.Failure {
	case "":
		return !r.Until.IsZero()
	case "timeout":
		return true
	case "failed", "cancelled":
		return kind == "child"
	default:
		return false
	}
}
