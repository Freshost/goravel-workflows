package workflows

import "errors"

var (
	ErrNotRegistered = errors.New("register the workflows service provider first")
	ErrMissingORM    = errors.New("Goravel ORM required")
	ErrInvalidLimit  = errors.New("negative concurrency limit")

	ErrConflict  = errors.New("workflow identity reused with different parameters")
	ErrFailed    = errors.New("workflow failed")
	ErrCancelled = errors.New("workflow cancelled")
	ErrLostLease = errors.New("workflow lease lost")
)
