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

package config

import "testing"

// One transaction queue is the default: the worker's dequeue loop probes every registered
// queue in turn, so empty queues cost Redis round trips on every task. Per-balance ordering
// does not depend on the queue count; the balance locks serialise work per balance.
func TestDefaultNumberOfQueuesIsOne(t *testing.T) {
	if defaultQueue.NumberOfQueues != 1 {
		t.Fatalf("default NumberOfQueues = %d, want 1", defaultQueue.NumberOfQueues)
	}
}
