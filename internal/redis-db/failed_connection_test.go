package redis_db

import (
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/require"
)

func TestFailedPingClosesConnectionPool(t *testing.T) {
	server := miniredis.RunT(t)
	server.RequireAuth("required-password")
	client, err := NewRedisClient([]string{server.Addr()}, false)
	require.Error(t, err)
	require.Nil(t, client)
	require.Eventually(t, func() bool {
		return server.CurrentConnectionCount() == 0
	}, time.Second, 10*time.Millisecond, "failed initialization must close idle connections too")
}
