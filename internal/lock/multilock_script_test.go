package redlock

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newScriptClient(t *testing.T) (*miniredis.Miniredis, *redis.Client) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	return mr, client
}

func TestMultiLocker_Lock_Success(t *testing.T) {
	mr, client := newScriptClient(t)
	m := NewMultiLocker(client, []string{"key-b", "key-a"}, "test-value")

	require.NoError(t, m.Lock(context.Background(), 5*time.Second))
	for _, k := range []string{"key-a", "key-b"} {
		v, err := mr.Get(k)
		require.NoError(t, err)
		assert.Equal(t, "test-value", v)
		assert.Equal(t, 5*time.Second, mr.TTL(k))
	}
}

func TestMultiLocker_Lock_RollbackOnPartialFailure(t *testing.T) {
	mr, client := newScriptClient(t)
	require.NoError(t, mr.Set("key-b", "someone-else"))
	m := NewMultiLocker(client, []string{"key-a", "key-b"}, "test-value")

	err := m.Lock(context.Background(), 5*time.Second)
	require.Error(t, err)
	assert.True(t, errors.Is(err, ErrLockHeld))
	assert.Contains(t, err.Error(), "key-b")
	assert.False(t, mr.Exists("key-a"), "no key is left held when one of them is taken")
	v, _ := mr.Get("key-b")
	assert.Equal(t, "someone-else", v, "the other holder's lock is untouched")
}

func TestMultiLocker_Unlock_Success(t *testing.T) {
	mr, client := newScriptClient(t)
	m := NewMultiLocker(client, []string{"key-a", "key-b"}, "test-value")
	require.NoError(t, m.Lock(context.Background(), 5*time.Second))

	require.NoError(t, m.Unlock(context.Background()))
	assert.False(t, mr.Exists("key-a"))
	assert.False(t, mr.Exists("key-b"))
}

func TestMultiLocker_Unlock_ReturnsLastError(t *testing.T) {
	mr, client := newScriptClient(t)
	m := NewMultiLocker(client, []string{"key-a", "key-b"}, "test-value")
	require.NoError(t, m.Lock(context.Background(), 5*time.Second))
	require.NoError(t, mr.Set("key-a", "new-holder"))

	err := m.Unlock(context.Background())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "key-a")
	v, _ := mr.Get("key-a")
	assert.Equal(t, "new-holder", v, "a lock taken over by someone else is not deleted")
	assert.False(t, mr.Exists("key-b"), "keys still held by us are released")
}

func TestMultiLocker_WaitLock_Success(t *testing.T) {
	mr, client := newScriptClient(t)
	require.NoError(t, mr.Set("key-a", "someone-else"))
	m := NewMultiLocker(client, []string{"key-a", "key-b"}, "test-value")
	go func() {
		time.Sleep(30 * time.Millisecond)
		mr.Del("key-a")
	}()

	require.NoError(t, m.WaitLock(context.Background(), 5*time.Second, 2*time.Second))
	v, _ := mr.Get("key-a")
	assert.Equal(t, "test-value", v)
}

func TestMultiLocker_SingleKeyKeepsSetNX(t *testing.T) {
	mr, client := newScriptClient(t)
	m := NewMultiLocker(client, []string{"key-a", "key-a"}, "test-value")
	assert.False(t, m.singleRoundTrip())
	require.NoError(t, m.Lock(context.Background(), time.Second))
	assert.True(t, mr.Exists("key-a"))
	require.NoError(t, m.Unlock(context.Background()))
	assert.False(t, mr.Exists("key-a"))
}

func TestMultiLocker_ClusterClientKeepsPerKeyPath(t *testing.T) {
	client := redis.NewClusterClient(&redis.ClusterOptions{Addrs: []string{"127.0.0.1:1"}})
	defer func() { _ = client.Close() }()
	assert.False(t, NewMultiLocker(client, []string{"a", "b"}, "v").singleRoundTrip())
}
