// Package migrations applies the embedded PostgreSQL schema in version order.
package migrations

import (
	"context"
	"embed"
	"fmt"

	"github.com/goravel/framework/contracts/database/orm"
)

//go:embed *.sql
var files embed.FS

func Apply(ctx context.Context, db orm.Orm) error {
	entries, err := files.ReadDir(".")
	if err != nil {
		return err
	}
	apply := func(tx orm.Query) error {
		if _, err := tx.Exec("SELECT pg_advisory_xact_lock(hashtextextended('goravel-workflows:migrations', 142))"); err != nil {
			return err
		}
		if _, err := tx.Exec("CREATE TABLE IF NOT EXISTS gw_migrations(version text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())"); err != nil {
			return err
		}
		for _, entry := range entries {
			name := entry.Name()
			var applied bool
			if err := tx.Raw("SELECT EXISTS(SELECT FROM gw_migrations WHERE version=?)", name).Scan(&applied); err != nil {
				return err
			}
			if applied {
				continue
			}
			ddl, err := files.ReadFile(name)
			if err != nil {
				return err
			}
			if _, err = tx.Exec(string(ddl)); err != nil {
				return fmt.Errorf("migration %s: %w", name, err)
			}
			if err = tx.Table("gw_migrations").Create(map[string]any{"version": name}); err != nil {
				return err
			}
		}
		return nil
	}
	db = db.WithContext(ctx)
	// Goravel's migrator owns the transaction installed on the schema ORM.
	if tx := db.Query(); tx.InTransaction() {
		return apply(tx)
	}
	return db.Transaction(apply)
}
