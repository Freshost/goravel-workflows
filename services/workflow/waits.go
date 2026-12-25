package workflow

import (
	"database/sql"
	"errors"
	"time"

	"github.com/freshost/goravel-workflows/contracts"
	"github.com/freshost/goravel-workflows/models"
)

func (c *Context) cursor(topic string) int64 {
	var seq int64
	for _, r := range c.journal {
		if r.Kind == "signal:"+topic {
			seq = max(seq, r.Signal)
		}
	}
	return seq
}

func WaitForSignal[T any](c *Context, key, topic string, timeout time.Duration) (T, error) {
	if topic == "" {
		panic("empty signal topic")
	}
	r := c.begin(key, "signal:"+topic)
	if r.Data != nil || r.Failure != "" {
		return decode[T](r, "signal_decoding")
	}
	if r.Until.IsZero() {
		r.Until = time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC)
		if timeout > 0 {
			r.Until = time.Now().Add(timeout)
		}
		c.save(key, r)
	}
	seq, data, err := c.lease.Receive(c, topic, c.cursor(topic), r.Until)
	if errors.Is(err, sql.ErrNoRows) {
		if time.Now().Before(r.Until) {
			panic(pause{at: r.Until, topic: topic})
		}
		r.Failure = "timeout"
	} else {
		must(err)
		r.Signal, r.Data = seq, data
	}
	c.save(key, r)
	return decode[T](r, "signal_decoding")
}

// Child starts once, even when the parent replays before the first join.
func (d Definition[I, O]) Child(c *Context, in I, o models.Options) (Handle[O], error) {
	a, err := models.NewRequest(d.Name, c.e.name, in, o)
	if err != nil {
		return Handle[O]{}, err
	}
	if err = c.lease.Child(c, a); errors.Is(err, contracts.ErrConflict) {
		return Handle[O]{}, err
	}
	must(err)
	return Lookup[O](c.e, o.ID), nil
}

func (h Handle[O]) Await(c *Context, key string, timeout time.Duration) (O, error) {
	r := c.begin(key, "child:"+h.ID)
	if r.Data != nil || r.Failure != "" {
		return decode[O](r, "child_decoding")
	}
	if timeout > 0 && r.Until.IsZero() {
		r.Until = time.Now().Add(timeout)
		c.save(key, r)
	}
	var state string
	var data []byte
	var finishedAt *time.Time
	var err error
	if reader, ok := c.e.Store.(contracts.TimedReader); ok {
		state, data, finishedAt, err = reader.ReadWithFinishTime(c, h.ID, c.ID)
	} else {
		state, data, err = c.e.Read(c, h.ID, c.ID)
	}
	if errors.Is(err, sql.ErrNoRows) {
		panic(terminalFailure("child_not_found"))
	}
	must(err)
	if !r.Until.IsZero() && finishedAt != nil && finishedAt.After(r.Until) {
		state = "timeout"
	}
	switch state {
	case "completed":
		r.Data = data
	case "failed", "cancelled", "timeout":
		r.Failure = state
	default:
		now := time.Now()
		if r.Until.IsZero() || now.Before(r.Until) {
			if _, ok := c.lease.(contracts.ChildWaiter); ok {
				deadline := r.Until
				if deadline.IsZero() {
					deadline = time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC)
				}
				panic(pause{at: deadline, child: h.ID})
			}
			next := now.Add(time.Second)
			if !r.Until.IsZero() && r.Until.Before(next) {
				next = r.Until
			}
			panic(pause{at: next})
		}
		r.Failure = "timeout"
	}
	c.save(key, r)
	return decode[O](r, "child_decoding")
}
