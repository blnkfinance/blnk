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

package blnk

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"

	"github.com/hibiken/asynq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const inflightTestQueue = "new:inflight-commit"

func TestEnqueueInflightActionReplacesAnArchivedTask(t *testing.T) {
	_, q, inspector, _ := realQueueFixture(t)
	q.config.Queue.InflightCommitQueue = inflightTestQueue
	ctx := context.Background()
	commit := InflightActionPayload{TransactionID: "txn_hold", Action: InflightActionCommit, PreciseAmount: "0", ActionID: "act_1"}
	void := InflightActionPayload{TransactionID: "txn_hold", Action: InflightActionVoid, PreciseAmount: "0", ActionID: "act_2"}

	// While the commit can still run, a second action is refused.
	require.NoError(t, q.EnqueueInflightAction(ctx, commit))
	require.ErrorIs(t, q.EnqueueInflightAction(ctx, void), ErrInflightActionQueued)

	// Once it is archived it never runs again, so the next action takes its place.
	require.NoError(t, inspector.ArchiveTask(inflightTestQueue, "inflight-action:txn_hold"))
	require.NoError(t, q.EnqueueInflightAction(ctx, void))
	info, err := inspector.GetTaskInfo(inflightTestQueue, "inflight-action:txn_hold")
	require.NoError(t, err)
	assert.Equal(t, asynq.TaskStatePending, info.State)
	assert.Equal(t, 3, info.MaxRetry)
	var got InflightActionPayload
	require.NoError(t, json.Unmarshal(info.Payload, &got))
	assert.Equal(t, void, got)

	// The replacement is protected like any other queued action.
	require.ErrorIs(t, q.EnqueueInflightAction(ctx, commit), ErrInflightActionQueued)
}

func TestEnqueueInflightActionKeepsATaskThatCanStillRun(t *testing.T) {
	_, q, inspector, rdb := realQueueFixture(t)
	q.config.Queue.InflightCommitQueue = inflightTestQueue
	ctx := context.Background()
	first := InflightActionPayload{TransactionID: "txn_hold", Action: InflightActionCommit, ActionID: "act_1"}
	require.NoError(t, q.EnqueueInflightAction(ctx, first))
	markActive(t, rdb, inflightTestQueue, "inflight-action:txn_hold")

	second := InflightActionPayload{TransactionID: "txn_hold", Action: InflightActionVoid, ActionID: "act_2"}
	require.ErrorIs(t, q.EnqueueInflightAction(ctx, second), ErrInflightActionQueued)
	info, err := inspector.GetTaskInfo(inflightTestQueue, "inflight-action:txn_hold")
	require.NoError(t, err)
	assert.Equal(t, asynq.TaskStateActive, info.State)
}

// Every caller that is told its action is queued must find that action in the queue.
func TestEnqueueInflightActionAcceptsOneReplacementAtATime(t *testing.T) {
	_, q, inspector, _ := realQueueFixture(t)
	q.config.Queue.InflightCommitQueue = inflightTestQueue
	ctx := context.Background()
	for round := range 20 {
		id := "txn_" + string(rune('a'+round))
		require.NoError(t, q.EnqueueInflightAction(ctx, InflightActionPayload{TransactionID: id, Action: InflightActionCommit, ActionID: "dead"}))
		require.NoError(t, inspector.ArchiveTask(inflightTestQueue, "inflight-action:"+id))

		var wg sync.WaitGroup
		var mu sync.Mutex
		var accepted []string
		start := make(chan struct{})
		for i := range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				actionID := "act_" + string(rune('0'+i))
				err := q.EnqueueInflightAction(ctx, InflightActionPayload{TransactionID: id, Action: InflightActionCommit, ActionID: actionID})
				if err != nil {
					if !errors.Is(err, ErrInflightActionQueued) {
						t.Errorf("unexpected error: %v", err)
					}
					return
				}
				mu.Lock()
				accepted = append(accepted, actionID)
				mu.Unlock()
			}()
		}
		close(start)
		wg.Wait()

		info, err := inspector.GetTaskInfo(inflightTestQueue, "inflight-action:"+id)
		require.NoError(t, err)
		var got InflightActionPayload
		require.NoError(t, json.Unmarshal(info.Payload, &got))
		require.Equal(t, []string{got.ActionID}, accepted)
	}
}
