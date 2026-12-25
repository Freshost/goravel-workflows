package models

import (
	"encoding/json"
	"errors"
)

type Options struct {
	ID, Queue, Partition string
	Priority             int64
}
type Request struct {
	Options
	Workflow string
	Input    json.RawMessage
}

func NewRequest(name, defaultQueue string, in any, o Options) (Request, error) {
	if o.ID == "" || name == "" {
		return Request{}, errors.New("workflow name and ID required")
	}
	if o.Queue != "" && o.Queue != defaultQueue {
		return Request{}, errors.New("workflow queue mismatch")
	}
	if o.Queue == "" {
		o.Queue = defaultQueue
	}
	raw, err := json.Marshal(in)
	return Request{o, name, raw}, err
}
