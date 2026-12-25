package workflows

import (
	"context"
	"fmt"
	contractsdb "github.com/goravel/framework/contracts/database/db"
	"github.com/goravel/framework/contracts/log"
	dbdriver "github.com/goravel/framework/database/driver"
	"os"
	"runtime/debug"
	"testing"

	goravelnats "github.com/Freshost/goravel-nats"
	"github.com/goravel/framework/cache"
	"github.com/goravel/framework/config"
	"github.com/goravel/framework/contracts/database/driver"
	"github.com/goravel/framework/contracts/database/orm"
	q "github.com/goravel/framework/contracts/queue"
	"github.com/goravel/framework/database/db"
	frameworkorm "github.com/goravel/framework/database/orm"
	"github.com/goravel/framework/foundation/json"
	"github.com/goravel/framework/queue"
	"github.com/goravel/postgres"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
)

type testLog struct {
	log.Log
	t *testing.T
}

func (l testLog) WithContext(context.Context) log.Log { return l }
func (l testLog) Errorf(format string, args ...any)   { l.t.Logf(format, args...) }
func (l testLog) Warningf(format string, args ...any) { l.t.Logf(format, args...) }
func (l testLog) Error(args ...any)                   { l.t.Log(args...) }

type tracedDB struct{ contractsdb.DB }

func (d tracedDB) Connection(name string) contractsdb.DB { return tracedDB{d.DB.Connection(name)} }
func (d tracedDB) Transaction(fn func(contractsdb.Tx) error) error {
	return d.DB.Transaction(func(tx contractsdb.Tx) (err error) {
		defer func() {
			if v := recover(); v != nil {
				err = fmt.Errorf("%v\n%s", v, debug.Stack())
			}
		}()
		return fn(tx)
	})
}

func fixture(t *testing.T) (orm.Orm, q.Queue, *nats.Conn) {
	t.Helper()
	if os.Getenv("WORKFLOWS_INTEGRATION") != "1" {
		t.Skip("requires disposable PostgreSQL and JetStream")
	}
	t.Setenv("APP_KEY", "0123456789abcdef0123456789abcdef")
	c := config.NewApplication("")
	c.Add("database", map[string]any{"default": "pg", "connections": map[string]any{"pg": map[string]any{
		"host": "127.0.0.1", "port": "5432", "database": "postgres", "username": "postgres", "password": "fixture", "sslmode": "disable", "schema": "public",
		"via": func() (driver.Driver, error) { return postgres.NewPostgres(c, nil, nil, "pg"), nil },
	}}})
	c.Add("cache.stores.memory.driver", "memory")
	logger := testLog{t: t}
	cacheApp, err := cache.NewApplication(c, logger, "memory")
	require.NoError(t, err)
	ctx := t.Context()
	database, err := db.BuildDB(ctx, c, logger, "pg", nil)
	require.NoError(t, err)
	store, err := frameworkorm.BuildOrm(ctx, c, "pg", logger, nil, nil)
	require.NoError(t, err)
	pool, err := store.DB()
	require.NoError(t, err)
	t.Cleanup(dbdriver.CloseConnections)
	_, err = pool.Exec("CREATE TABLE IF NOT EXISTS jobs(id bigserial primary key,queue text,payload text,attempts int NOT NULL DEFAULT 0,reserved_at timestamptz,available_at timestamptz,created_at timestamptz DEFAULT now()); TRUNCATE jobs")
	require.NoError(t, err)
	nc, err := nats.Connect(nats.DefaultURL)
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	stream, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{Name: "TEST", Subjects: []string{"test.*"}})
	require.NoError(t, err)
	require.NoError(t, stream.Purge(ctx))
	_, err = stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{Durable: "tasks", FilterSubject: "test.tasks", AckPolicy: jetstream.AckExplicitPolicy})
	require.NoError(t, err)
	jobs := queue.NewJobStorer()
	c.Add("queue", map[string]any{"default": "database", "connections": map[string]any{
		"database": map[string]any{"driver": "database", "connection": "pg", "queue": "tasks"},
		"nats":     map[string]any{"driver": "custom", "via": func() (q.Driver, error) { return goravelnats.NewQueue(js, "TEST", "test", jobs), nil }},
	}})
	return store, queue.NewApplication(queue.NewConfig(c), cacheApp, tracedDB{database}, jobs, json.New(), logger), nc
}

type probe struct{}

func (probe) Signature() string   { return "probe" }
func (probe) Handle(...any) error { return nil }

func TestQueueDrivers(t *testing.T) {
	_, app, _ := fixture(t)
	app.Register([]q.Job{probe{}})
	for _, name := range []string{"database", "nats"} {
		d, err := app.Connection(name)
		require.NoError(t, err)
		require.NoError(t, app.Job(probe{}, []q.Arg{{Type: "string", Value: "wake"}}).OnConnection(name).OnQueue("tasks").Dispatch())
		j, err := d.Pop("tasks")
		require.NoError(t, err)
		require.Equal(t, "wake", j.Task().Args[0].Value)
		require.NoError(t, j.Delete())
	}
}
