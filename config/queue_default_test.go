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

import (
	"os"
	"path/filepath"
	"testing"
)

// Twenty transaction queues is the default so upgrades from v0.15.10 keep
// processing SCHEDULED work already sitting on new:transaction_2.._20.
func TestDefaultNumberOfQueuesIsTwenty(t *testing.T) {
	if defaultQueue.NumberOfQueues != 20 {
		t.Fatalf("default NumberOfQueues = %d, want 20", defaultQueue.NumberOfQueues)
	}
}

func TestValidateAndAddDefaultsFillsNumberOfQueues(t *testing.T) {
	cnf := Configuration{
		ProjectName: "Test Project",
		DataSource:  DataSourceConfig{Dns: "some-dns"},
		Redis:       RedisConfig{Dns: "localhost:6379"},
	}
	withTestAuth(&cnf)
	if err := cnf.validateAndAddDefaults(); err != nil {
		t.Fatalf("validateAndAddDefaults: %v", err)
	}
	if cnf.Queue.NumberOfQueues != 20 {
		t.Fatalf("unset NumberOfQueues = %d, want default 20", cnf.Queue.NumberOfQueues)
	}

	cnf.Queue.NumberOfQueues = 1
	if err := cnf.validateAndAddDefaults(); err != nil {
		t.Fatalf("validateAndAddDefaults: %v", err)
	}
	if cnf.Queue.NumberOfQueues != 1 {
		t.Fatalf("explicit NumberOfQueues = %d, want 1", cnf.Queue.NumberOfQueues)
	}
}

func loadQueueConfig(t *testing.T, queueJSON string, env map[string]string) QueueConfig {
	t.Helper()
	t.Setenv("BLNK_DATA_SOURCE_DNS", "postgres://localhost:5432/blnk")
	t.Setenv("BLNK_REDIS_DNS", "localhost:6379")
	t.Setenv("BLNK_SERVER_SECURE", "true")
	t.Setenv("BLNK_SERVER_SECRET_KEY", "test-secret")
	t.Setenv("BLNK_QUEUE_NUMBER_OF_QUEUES", "")
	_ = os.Unsetenv("BLNK_QUEUE_NUMBER_OF_QUEUES")
	for k, v := range env {
		t.Setenv(k, v)
	}

	path := filepath.Join(t.TempDir(), "blnk.json")
	body := "{}"
	if queueJSON != "" {
		body = "{\"queue\": " + queueJSON + "}"
	}
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	if err := loadConfigFromFile(path); err != nil {
		t.Fatalf("loadConfigFromFile: %v", err)
	}
	cfg, err := Fetch()
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	return cfg.Queue
}

func TestNumberOfQueues_TwentyByDefault(t *testing.T) {
	q := loadQueueConfig(t, "", nil)
	if q.NumberOfQueues != 20 {
		t.Fatalf("NumberOfQueues = %d, want 20 when neither the file nor the environment sets it", q.NumberOfQueues)
	}
}

func TestNumberOfQueues_ExplicitOneInEnvironment(t *testing.T) {
	q := loadQueueConfig(t, "", map[string]string{"BLNK_QUEUE_NUMBER_OF_QUEUES": "1"})
	if q.NumberOfQueues != 1 {
		t.Fatalf("BLNK_QUEUE_NUMBER_OF_QUEUES=1 must set NumberOfQueues to 1, got %d", q.NumberOfQueues)
	}
}

func TestNumberOfQueues_ExplicitOneInFile(t *testing.T) {
	q := loadQueueConfig(t, `{"number_of_queues": 1}`, nil)
	if q.NumberOfQueues != 1 {
		t.Fatalf("\"number_of_queues\": 1 in the file must set NumberOfQueues to 1, got %d", q.NumberOfQueues)
	}
}

func TestNumberOfQueues_EnvironmentOverridesFile(t *testing.T) {
	q := loadQueueConfig(t, `{"number_of_queues": 20}`, map[string]string{"BLNK_QUEUE_NUMBER_OF_QUEUES": "1"})
	if q.NumberOfQueues != 1 {
		t.Fatalf("environment 1 must win over a file that says 20, got %d", q.NumberOfQueues)
	}
}
