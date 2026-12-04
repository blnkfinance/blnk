package api

import (
	"context"
	"database/sql"
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/blnkfinance/blnk"
	"github.com/blnkfinance/blnk/config"
	"github.com/blnkfinance/blnk/database"
	"github.com/blnkfinance/blnk/internal/cache"
	"github.com/blnkfinance/blnk/model"
	"github.com/gin-gonic/gin"
	"github.com/lib/pq"
	"github.com/redis/go-redis/v9"
	migrate "github.com/rubenv/sql-migrate"
	"github.com/stretchr/testify/require"
)

// Recovery scans the whole ledger. Give this endpoint test its own database
// instead of allowing fixtures from an earlier package/run to age into its scan.
func isolatedRecoveryRouter(t *testing.T) (*gin.Engine, *blnk.Blnk, *sql.DB) {
	t.Helper()
	admin, err := sql.Open("postgres", "postgres://postgres:@localhost:5432/postgres?sslmode=disable")
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Close() })
	name := "blnk_recovery_" + strings.ReplaceAll(model.GenerateUUIDWithSuffix("test"), "-", "")
	_, err = admin.ExecContext(context.Background(), "CREATE DATABASE "+pq.QuoteIdentifier(name))
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := admin.ExecContext(context.Background(), "DROP DATABASE "+pq.QuoteIdentifier(name)+" WITH (FORCE)")
		require.NoError(t, err)
	})
	dsn := "postgres://postgres:@localhost:5432/" + name + "?sslmode=disable"
	db, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	_, err = db.ExecContext(context.Background(), "CREATE SCHEMA blnk")
	require.NoError(t, err)
	_, err = (migrate.MigrationSet{SchemaName: "blnk"}).Exec(db, "postgres", migrate.EmbedFileSystemMigrationSource{FileSystem: blnk.SQLFiles, Root: "sql"}, migrate.Up)
	require.NoError(t, err)

	server := miniredis.RunT(t)
	redisClient := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = redisClient.Close() })
	previous := config.ConfigStore.Load()
	t.Cleanup(func() {
		if previous != nil {
			config.ConfigStore.Store(previous)
		}
	})
	config.MockConfig(&config.Configuration{
		Redis:      config.RedisConfig{Dns: server.Addr()},
		DataSource: config.DataSourceConfig{Dns: dsn},
		Queue:      config.QueueConfig{TransactionQueue: "recovery_test", NumberOfQueues: 1},
	})
	b, err := blnk.NewBlnk(&database.Datasource{Conn: db, Cache: cache.NewCacheWithClient(redisClient)})
	require.NoError(t, err)
	t.Cleanup(func() { _ = b.Close() })
	return NewAPI(b).Router(), b, db
}
