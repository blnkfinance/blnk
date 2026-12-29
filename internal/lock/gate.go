/*
Copyright 2024 Blnk Finance Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

	http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package redlock

import (
	"context"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

type localHold struct {
	owner     string
	expiresAt time.Time // zero means no TTL
}

type localWaiter struct {
	keys    []string
	owner   string
	ttl     time.Duration
	ready   chan struct{}
	granted bool
}

// localGate coordinates lock acquisition among goroutines in the same process
// sharing a Redis client. It grants overlapping key sets in strict FIFO order
// while letting disjoint key sets proceed in parallel, eliminating both
// exponential-backoff starvation and idle-lock gaps between unlock and wakeup.
//
// Because every waiter acquires its entire sorted key set atomically (never
// holding a subset while waiting for the rest), local deadlocks are impossible.
type localGate struct {
	mu      sync.Mutex
	held    map[string]localHold
	waiters []*localWaiter
	inUse   int // guarded by gateRegistryMu
}

var (
	gateRegistryMu sync.Mutex
	gateRegistry   = make(map[redis.UniversalClient]*localGate)
)

func checkoutLocalGate(client redis.UniversalClient) *localGate {
	if client == nil {
		return nil
	}
	gateRegistryMu.Lock()
	defer gateRegistryMu.Unlock()
	g, ok := gateRegistry[client]
	if !ok {
		g = &localGate{held: make(map[string]localHold)}
		gateRegistry[client] = g
	}
	g.inUse++
	return g
}

func checkinLocalGate(client redis.UniversalClient, g *localGate) {
	if client == nil || g == nil {
		return
	}
	gateRegistryMu.Lock()
	defer gateRegistryMu.Unlock()
	g.inUse--
	if g.inUse <= 0 && gateRegistry[client] == g {
		delete(gateRegistry, client)
	}
}

func peekLocalGate(client redis.UniversalClient) *localGate {
	if client == nil {
		return nil
	}
	gateRegistryMu.Lock()
	defer gateRegistryMu.Unlock()
	return gateRegistry[client]
}

func (g *localGate) purgeExpiredLocked(keys []string, now time.Time) {
	for _, k := range keys {
		if h, ok := g.held[k]; ok && !h.expiresAt.IsZero() && !now.Before(h.expiresAt) {
			delete(g.held, k)
		}
	}
}

func (g *localGate) canAcquireLocked(keys []string, blocked map[string]struct{}) (string, bool) {
	for _, k := range keys {
		if _, ok := g.held[k]; ok {
			return k, false
		}
		if blocked != nil {
			if _, ok := blocked[k]; ok {
				return k, false
			}
		}
	}
	return "", true
}

func (g *localGate) grantLocked(keys []string, owner string, ttl time.Duration, now time.Time) {
	var exp time.Time
	if ttl > 0 {
		exp = now.Add(ttl)
	}
	h := localHold{owner: owner, expiresAt: exp}
	for _, k := range keys {
		g.held[k] = h
	}
}

// tryAcquireLocal attempts an immediate non-blocking acquisition of all keys.
// On success it returns (gate, "", true) and the caller must later call
// releaseLocal(client, gate, keys, owner).
func tryAcquireLocal(client redis.UniversalClient, keys []string, owner string, ttl time.Duration) (*localGate, string, bool) {
	if client == nil || len(keys) == 0 {
		return nil, "", true
	}
	g := checkoutLocalGate(client)
	now := time.Now()
	g.mu.Lock()
	g.purgeExpiredLocked(keys, now)
	var blocked map[string]struct{}
	if len(g.waiters) > 0 {
		blocked = make(map[string]struct{})
		for _, w := range g.waiters {
			for _, k := range w.keys {
				blocked[k] = struct{}{}
			}
		}
	}
	if conflict, ok := g.canAcquireLocked(keys, blocked); !ok {
		g.mu.Unlock()
		checkinLocalGate(client, g)
		return nil, conflict, false
	}
	g.grantLocked(keys, owner, ttl, now)
	g.mu.Unlock()
	return g, "", true
}

// waitAcquireLocal acquires all keys in strict FIFO order before deadline or
// ctx cancellation. On success the caller must later call releaseLocal.
func waitAcquireLocal(ctx context.Context, client redis.UniversalClient, keys []string, owner string, ttl time.Duration, deadline time.Time) (*localGate, error) {
	if client == nil || len(keys) == 0 {
		return nil, nil
	}
	g := checkoutLocalGate(client)
	now := time.Now()
	g.mu.Lock()
	g.purgeExpiredLocked(keys, now)

	var blocked map[string]struct{}
	if len(g.waiters) > 0 {
		blocked = make(map[string]struct{})
		for _, w := range g.waiters {
			for _, k := range w.keys {
				blocked[k] = struct{}{}
			}
		}
	}
	if _, ok := g.canAcquireLocked(keys, blocked); ok {
		g.grantLocked(keys, owner, ttl, now)
		g.mu.Unlock()
		return g, nil
	}

	w := &localWaiter{
		keys:  keys,
		owner: owner,
		ttl:   ttl,
		ready: make(chan struct{}),
	}
	g.waiters = append(g.waiters, w)
	g.mu.Unlock()

	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			g.cancelWaiter(w)
			checkinLocalGate(client, g)
			return nil, ErrLockWaitTimeout
		}
		waitFor := remaining
		if exp := g.earliestExpiry(keys); !exp.IsZero() {
			if d := time.Until(exp); d > 0 && d < waitFor {
				waitFor = d
			} else if d <= 0 {
				g.mu.Lock()
				g.dispatchLocked(time.Now())
				g.mu.Unlock()
				select {
				case <-w.ready:
					return g, nil
				default:
				}
			}
		}

		timer := time.NewTimer(waitFor)
		select {
		case <-w.ready:
			timer.Stop()
			return g, nil
		case <-ctx.Done():
			timer.Stop()
			g.cancelWaiter(w)
			checkinLocalGate(client, g)
			return nil, ctx.Err()
		case <-timer.C:
			if !time.Now().Before(deadline) {
				g.cancelWaiter(w)
				checkinLocalGate(client, g)
				return nil, ErrLockWaitTimeout
			}
			g.mu.Lock()
			g.dispatchLocked(time.Now())
			g.mu.Unlock()
			select {
			case <-w.ready:
				return g, nil
			default:
			}
		}
	}
}

func (g *localGate) earliestExpiry(keys []string) time.Time {
	g.mu.Lock()
	defer g.mu.Unlock()
	var earliest time.Time
	for _, k := range keys {
		if h, ok := g.held[k]; ok && !h.expiresAt.IsZero() {
			if earliest.IsZero() || h.expiresAt.Before(earliest) {
				earliest = h.expiresAt
			}
		}
	}
	return earliest
}

func (g *localGate) cancelWaiter(w *localWaiter) {
	g.mu.Lock()
	if w.granted {
		for _, k := range w.keys {
			if h, ok := g.held[k]; ok && h.owner == w.owner {
				delete(g.held, k)
			}
		}
		g.dispatchLocked(time.Now())
		g.mu.Unlock()
		return
	}
	for i, cur := range g.waiters {
		if cur == w {
			copy(g.waiters[i:], g.waiters[i+1:])
			g.waiters[len(g.waiters)-1] = nil
			g.waiters = g.waiters[:len(g.waiters)-1]
			break
		}
	}
	g.dispatchLocked(time.Now())
	g.mu.Unlock()
}

func extendLocal(client redis.UniversalClient, keys []string, owner string, extension time.Duration) {
	if client == nil || len(keys) == 0 || extension <= 0 {
		return
	}
	g := peekLocalGate(client)
	if g == nil {
		return
	}
	exp := time.Now().Add(extension)
	g.mu.Lock()
	for _, k := range keys {
		if h, ok := g.held[k]; ok && h.owner == owner {
			h.expiresAt = exp
			g.held[k] = h
		}
	}
	g.mu.Unlock()
}

func releaseLocal(client redis.UniversalClient, g *localGate, keys []string, owner string) {
	if g == nil || len(keys) == 0 {
		return
	}
	now := time.Now()
	g.mu.Lock()
	for _, k := range keys {
		if h, ok := g.held[k]; ok && h.owner == owner {
			delete(g.held, k)
		}
	}
	g.dispatchLocked(now)
	g.mu.Unlock()
	checkinLocalGate(client, g)
}

// dispatchLocked walks waiters in FIFO order, granting any waiter whose keys
// are all free and not claimed by an earlier ungrantable waiter.
func (g *localGate) dispatchLocked(now time.Time) {
	if len(g.waiters) == 0 {
		return
	}
	var blocked map[string]struct{}
	remaining := g.waiters[:0]
	for _, w := range g.waiters {
		g.purgeExpiredLocked(w.keys, now)
		if _, ok := g.canAcquireLocked(w.keys, blocked); ok {
			g.grantLocked(w.keys, w.owner, w.ttl, now)
			w.granted = true
			close(w.ready)
			continue
		}
		if blocked == nil {
			blocked = make(map[string]struct{}, len(w.keys))
		}
		for _, k := range w.keys {
			blocked[k] = struct{}{}
		}
		remaining = append(remaining, w)
	}
	for i := len(remaining); i < len(g.waiters); i++ {
		g.waiters[i] = nil
	}
	g.waiters = remaining
}
