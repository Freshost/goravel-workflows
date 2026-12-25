package workflows

import (
	"errors"

	"github.com/freshost/goravel-workflows/contracts"
)

var (
	ErrNotRegistered = errors.New("register the workflows service provider first")
	ErrMissingORM    = errors.New("Goravel ORM required")
	ErrInvalidLimit  = errors.New("negative concurrency limit")

	ErrConflict  = contracts.ErrConflict
	ErrFailed    = errors.New("workflow failed")
	ErrCancelled = errors.New("workflow cancelled")
	ErrLostLease = contracts.ErrLostLease
)
