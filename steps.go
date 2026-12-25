package workflows

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

// Context is single-threaded. Start multiple children before awaiting their results.
type Context struct {
	context.Context
	ID      string
	e       *Engine
	gen     int64
	seen    map[string]bool
	journal map[string]record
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
}
type abort struct{ err error }

func must(err error) {
	if err != nil {
		panic(abort{err})
	}
}

func (c *Context) execute(fn handler, input []byte) (err error) {
	defer func() {
		switch v := recover().(type) {
		case nil:
		case pause:
			err = c.suspend(v)
		case abort:
			err = v.err
		default:
			err = c.update(c, "status='failed',lease_until=NULL")
		}
	}()
	out, runErr := fn(c, input)
	if runErr != nil {
		return c.update(c, "status='failed',lease_until=NULL")
	}
	data, err := json.Marshal(out)
	if err != nil {
		return c.update(c, "status='failed',lease_until=NULL")
	}
	return c.update(c, "status='completed',output=$3::jsonb,lease_until=NULL", string(data))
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
	must(err)
	must(c.update(c, "journal=$3::jsonb", string(b)))
}

func decode[T any](r record) (out T, err error) {
	if r.Data != nil {
		must(json.Unmarshal(r.Data, &out))
	}
	switch r.Failure {
	case "timeout":
		err = context.DeadlineExceeded
	case "cancelled":
		err = ErrCancelled
	case "failed":
		err = ErrFailed
	}
	return
}

// Step replays a durable JSON result. Return sanitized error details in T if
// callers need them on replay. Raw error text is never persisted.
func Step[T any](c *Context, key string, p Retry, fn func(context.Context) (T, error)) (T, error) {
	r := c.begin(key, "step")
	if r.Data != nil {
		return decode[T](r)
	}
	if time.Now().Before(r.Until) {
		panic(pause{at: r.Until})
	}
	// Fence the external call before executing it. External services still need
	// an idempotency key for the gap between a side effect and its checkpoint.
	must(c.update(c, "lease_until=clock_timestamp()+$3*interval '1 millisecond'", c.e.lease.Milliseconds()))
	out, err := fn(c)
	must(c.Err())
	r.Attempts++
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
	if err != nil {
		r.Failure = "failed"
	}
	data, marshalErr := json.Marshal(out)
	if marshalErr != nil {
		panic("unserializable result")
	}
	r.Data = data
	c.save(key, r)
	return decode[T](r)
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
