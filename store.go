package workflows

import (
	"database/sql"

	"github.com/freshost/goravel-workflows/contracts"
	"github.com/freshost/goravel-workflows/drivers/postgres"
)

type (
	PostgresStore = postgres.Store
	Tick[T any]   = contracts.Tick[T]
	Store         = contracts.Store
	Lease         = contracts.Lease
	Options       = contracts.Options
	Claim         = contracts.Claim
	Request       = contracts.Request
	Schedule      = contracts.Schedule
)

func NewPostgresStore(db *sql.DB, name string) *PostgresStore { return postgres.New(db, name) }
