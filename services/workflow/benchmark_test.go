package workflow

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/freshost/goravel-workflows/contracts"
	"github.com/freshost/goravel-workflows/drivers/postgres"
)

func BenchmarkPostgresBatches(b *testing.B) {
	const batchSize = contracts.DueBatchSize
	db, _, _ := Fixture(b)
	ctx := b.Context()
	store := postgres.New(db, "benchmark")
	require.NoError(b, store.Migrate(ctx))
	_, err := db.Query().Exec(`TRUNCATE gw_runs,gw_signals,gw_schedules;
 INSERT INTO gw_runs (id,workflow,queue,partition_key,priority,input)
 SELECT 'run-'||n,'benchmark.v1','benchmark','',0,'{}' FROM generate_series(1,10000) AS n;
 ANALYZE gw_runs`)
	require.NoError(b, err)

	for b.Loop() {
		ids, err := store.Due(ctx)
		if err != nil {
			b.Fatal(err)
		}
		if len(ids) != batchSize {
			b.Fatalf("expected %d due runs, got %d", batchSize, len(ids))
		}
		for _, id := range ids {
			claim, err := store.Claim(ctx, id, 0, time.Minute)
			if err != nil {
				b.Fatal(err)
			}
			if err := claim.Finish(ctx, []byte("true"), true); err != nil {
				b.Fatal(err)
			}
		}
	}
	b.ReportMetric(float64(b.N*batchSize)/b.Elapsed().Seconds(), "runs/s")
}
