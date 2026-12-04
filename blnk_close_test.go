package blnk

import (
	"context"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/blnkfinance/blnk/config"
	"github.com/hibiken/asynq"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestCloseReleasesBothRedisClients(t *testing.T) {
	server := miniredis.RunT(t)
	primary, queue, err := initializeRedisClients(&config.Configuration{
		Redis: config.RedisConfig{Dns: server.Addr()},
	})
	require.NoError(t, err)
	b := &Blnk{redis: primary, asynqClient: queue}
	t.Cleanup(func() { _ = b.Close() })
	_, err = queue.Enqueue(asynq.NewTask("close-test", nil))
	require.NoError(t, err)
	require.NoError(t, b.Close())
	require.ErrorIs(t, primary.Ping(context.Background()).Err(), redis.ErrClosed)
	_, err = queue.Enqueue(asynq.NewTask("closed-test", nil))
	require.Error(t, err)
}

func TestCloseReleasesPrimaryWhenQueueCloseFails(t *testing.T) {
	server := miniredis.RunT(t)
	primary, queue, err := initializeRedisClients(&config.Configuration{
		Redis: config.RedisConfig{Dns: server.Addr()},
	})
	require.NoError(t, err)
	require.NoError(t, queue.Close())
	b := &Blnk{redis: primary, asynqClient: queue}
	t.Cleanup(func() { _ = primary.Close() })
	_ = b.Close()
	require.ErrorIs(t, primary.Ping(context.Background()).Err(), redis.ErrClosed)
}

func TestCloseReleasesQueueInspector(t *testing.T) {
	server := miniredis.RunT(t)
	cfg := &config.Configuration{Redis: config.RedisConfig{Dns: server.Addr()}}
	primary, client, err := initializeRedisClients(cfg)
	require.NoError(t, err)
	queue := NewQueue(cfg, client, primary)
	b := &Blnk{redis: primary, asynqClient: client, queue: queue}
	t.Cleanup(func() { _ = b.Close(); _ = queue.Inspector.Close() })
	_, err = queue.Inspector.Queues()
	require.NoError(t, err)
	require.NoError(t, b.Close())
	_, err = queue.Inspector.Queues()
	require.ErrorIs(t, err, redis.ErrClosed, "the inspector owns a separate Redis pool")
}
