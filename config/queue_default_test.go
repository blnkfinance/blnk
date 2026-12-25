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
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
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

func preserveConfigStore(t *testing.T) {
	t.Helper()
	if previous := ConfigStore.Load(); previous != nil {
		t.Cleanup(func() { ConfigStore.Store(previous) })
	}
}

func isolateQueueEnv(t *testing.T, env map[string]string) {
	t.Helper()
	t.Setenv("BLNK_DATA_SOURCE_DNS", "postgres://localhost:5432/blnk")
	t.Setenv("BLNK_REDIS_DNS", "localhost:6379")
	t.Setenv("BLNK_SERVER_SECURE", "true")
	t.Setenv("BLNK_SERVER_SECRET_KEY", "test-secret")
	for _, k := range []string{
		"BLNK_QUEUE_NUMBER_OF_QUEUES",
		"BLNK_QUEUE_ENABLE_BACKPRESSURE",
		"BLNK_QUEUE_HOT_PAIR_TTL",
		"BLNK_QUEUE_BLNK_QUEUE_NUMBER_OF_QUEUES",
		"BLNK_QUEUE_BLNK_QUEUE_ENABLE_BACKPRESSURE",
		"BLNK_QUEUE_BLNK_QUEUE_HOT_PAIR_TTL",
	} {
		t.Setenv(k, "unset-me")
		_ = os.Unsetenv(k)
	}
	for k, v := range env {
		t.Setenv(k, v)
	}
}

func loadQueueConfigErr(t *testing.T, queueJSON string, env map[string]string) (QueueConfig, error) {
	t.Helper()
	preserveConfigStore(t)
	isolateQueueEnv(t, env)

	path := filepath.Join(t.TempDir(), "blnk.json")
	body := "{}"
	if queueJSON != "" {
		body = "{\"queue\": " + queueJSON + "}"
	}
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	if err := loadConfigFromFile(path); err != nil {
		return QueueConfig{}, err
	}
	cfg, err := Fetch()
	if err != nil {
		return QueueConfig{}, err
	}
	return cfg.Queue, nil
}

func loadQueueConfig(t *testing.T, queueJSON string, env map[string]string) QueueConfig {
	t.Helper()
	q, err := loadQueueConfigErr(t, queueJSON, env)
	if err != nil {
		t.Fatalf("loadQueueConfig: %v", err)
	}
	return q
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

func TestEnableBackpressure_OnByDefault(t *testing.T) {
	q := loadQueueConfig(t, "", nil)
	if !q.EnableBackpressure {
		t.Fatal("queue backpressure must be on when neither the file nor the environment sets it")
	}
	if q.BackpressureMemoryPercent != defaultQueue.BackpressureMemoryPercent {
		t.Fatalf("BackpressureMemoryPercent = %v, want %v", q.BackpressureMemoryPercent, defaultQueue.BackpressureMemoryPercent)
	}
	if q.BackpressureCheckInterval != defaultQueue.BackpressureCheckInterval {
		t.Fatalf("BackpressureCheckInterval = %v, want %v", q.BackpressureCheckInterval, defaultQueue.BackpressureCheckInterval)
	}
}

func TestEnableBackpressure_OnWhenOtherQueueSettingsOrNullSet(t *testing.T) {
	if q := loadQueueConfig(t, `{"webhook_concurrency": 10}`, nil); !q.EnableBackpressure {
		t.Fatal("an unrelated queue setting must not switch backpressure off")
	}
	if q := loadQueueConfig(t, `null`, nil); !q.EnableBackpressure {
		t.Fatal(`"queue": null must preserve the seeded backpressure default`)
	}
}

func TestEnableBackpressure_ExplicitInFile(t *testing.T) {
	if q := loadQueueConfig(t, `{"enable_backpressure": false}`, nil); q.EnableBackpressure {
		t.Fatal(`"enable_backpressure": false in the file must turn backpressure off`)
	}
	if q := loadQueueConfig(t, `{"enable_backpressure": true}`, nil); !q.EnableBackpressure {
		t.Fatal(`"enable_backpressure": true in the file must keep backpressure on`)
	}
}

func TestEnableBackpressure_ExplicitInEnvironment(t *testing.T) {
	if q := loadQueueConfig(t, "", map[string]string{"BLNK_QUEUE_ENABLE_BACKPRESSURE": "false"}); q.EnableBackpressure {
		t.Fatal("BLNK_QUEUE_ENABLE_BACKPRESSURE=false must turn backpressure off")
	}
	if q := loadQueueConfig(t, "", map[string]string{"BLNK_QUEUE_ENABLE_BACKPRESSURE": "true"}); !q.EnableBackpressure {
		t.Fatal("BLNK_QUEUE_ENABLE_BACKPRESSURE=true must keep backpressure on")
	}
}

func TestEnableBackpressure_EnvironmentOverridesFile(t *testing.T) {
	if q := loadQueueConfig(t, `{"enable_backpressure": false}`, map[string]string{"BLNK_QUEUE_ENABLE_BACKPRESSURE": "true"}); !q.EnableBackpressure {
		t.Fatal("environment true must win over a file that says false")
	}
	if q := loadQueueConfig(t, `{"enable_backpressure": true}`, map[string]string{"BLNK_QUEUE_ENABLE_BACKPRESSURE": "false"}); q.EnableBackpressure {
		t.Fatal("environment false must win over a file that says true")
	}
}

func TestEnableBackpressure_MissingConfigFileUsesDefault(t *testing.T) {
	preserveConfigStore(t)
	isolateQueueEnv(t, nil)

	if err := loadConfigFromFile(filepath.Join(t.TempDir(), "does-not-exist.json")); err != nil {
		t.Fatalf("loadConfigFromFile: %v", err)
	}
	cfg, err := Fetch()
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if !cfg.Queue.EnableBackpressure {
		t.Fatal("queue backpressure must be on when running from environment variables alone")
	}
}

func TestEnableBackpressure_MockConfigDoesNotForceDefaultTrue(t *testing.T) {
	preserveConfigStore(t)
	isolateQueueEnv(t, nil)

	mock := &Configuration{
		ProjectName: "Mock Project",
		DataSource:  DataSourceConfig{Dns: "postgres://localhost:5432/blnk"},
		Redis:       RedisConfig{Dns: "localhost:6379"},
		Queue:       QueueConfig{EnableBackpressure: false},
	}
	withTestAuth(mock)
	MockConfig(mock)

	loaded, err := Fetch()
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if loaded.Queue.EnableBackpressure {
		t.Fatal("MockConfig must not turn EnableBackpressure back on; newConfigurationWithDefaults seeds it")
	}
}

func TestHotPairTTL_UnsetZeroAndNegativeDefaultToFiveMinutes(t *testing.T) {
	cases := []struct {
		name      string
		queueJSON string
		env       map[string]string
	}{
		{name: "unset queue section", queueJSON: ""},
		{name: "omitted hot_pair_ttl", queueJSON: `{"webhook_concurrency": 8}`},
		{name: "null hot_pair_ttl", queueJSON: `{"hot_pair_ttl": null}`},
		{name: "json zero integer", queueJSON: `{"hot_pair_ttl": 0}`},
		{name: "json zero duration string", queueJSON: `{"hot_pair_ttl": "0s"}`},
		{name: "json negative integer", queueJSON: `{"hot_pair_ttl": -10}`},
		{name: "json negative duration string", queueJSON: `{"hot_pair_ttl": "-5s"}`},
		{name: "env zero duration", env: map[string]string{"BLNK_QUEUE_HOT_PAIR_TTL": "0s"}},
		{name: "env negative duration", env: map[string]string{"BLNK_QUEUE_HOT_PAIR_TTL": "-5s"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			q := loadQueueConfig(t, tc.queueJSON, tc.env)
			if q.HotPairTTL != 5*time.Minute {
				t.Fatalf("HotPairTTL = %v, want %v", q.HotPairTTL, 5*time.Minute)
			}
		})
	}
}

func TestHotPairTTL_JSONIntegerSecondsAndDurationStrings(t *testing.T) {
	cases := []struct {
		name      string
		queueJSON string
		want      time.Duration
	}{
		{name: "integer 300 seconds", queueJSON: `{"hot_pair_ttl": 300}`, want: 5 * time.Minute},
		{name: "integer 1000000 seconds", queueJSON: `{"hot_pair_ttl": 1000000}`, want: 1_000_000 * time.Second},
		{name: "integer max seconds boundary", queueJSON: fmt.Sprintf(`{"hot_pair_ttl": %d}`, maxHotPairTTLSeconds), want: time.Duration(maxHotPairTTLSeconds) * time.Second},
		{name: "string 500ms", queueJSON: `{"hot_pair_ttl": "500ms"}`, want: 500 * time.Millisecond},
		{name: "string 2s", queueJSON: `{"hot_pair_ttl": "2s"}`, want: 2 * time.Second},
		{name: "string 1m", queueJSON: `{"hot_pair_ttl": "1m"}`, want: time.Minute},
		{name: "string 5m", queueJSON: `{"hot_pair_ttl": "5m"}`, want: 5 * time.Minute},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			q := loadQueueConfig(t, tc.queueJSON, nil)
			if q.HotPairTTL != tc.want {
				t.Fatalf("%s -> HotPairTTL = %v, want %v", tc.queueJSON, q.HotPairTTL, tc.want)
			}
		})
	}
}

func TestHotPairTTL_EnvironmentDurationsDoNotOverflow(t *testing.T) {
	cases := []struct {
		raw  string
		want time.Duration
	}{
		{raw: "100us", want: 100 * time.Microsecond},
		{raw: "500ms", want: 500 * time.Millisecond},
		{raw: "2s", want: 2 * time.Second},
		{raw: "10s", want: 10 * time.Second},
		{raw: "1m", want: time.Minute},
		{raw: "5m", want: 5 * time.Minute},
	}
	for _, tc := range cases {
		t.Run(tc.raw, func(t *testing.T) {
			q := loadQueueConfig(t, "", map[string]string{"BLNK_QUEUE_HOT_PAIR_TTL": tc.raw})
			if q.HotPairTTL != tc.want {
				t.Fatalf("BLNK_QUEUE_HOT_PAIR_TTL=%s -> HotPairTTL = %v, want %v", tc.raw, q.HotPairTTL, tc.want)
			}
		})
	}
}

func TestHotPairTTL_EnvironmentOverridesJSON(t *testing.T) {
	if q := loadQueueConfig(t, `{"hot_pair_ttl": 300}`, map[string]string{"BLNK_QUEUE_HOT_PAIR_TTL": "30s"}); q.HotPairTTL != 30*time.Second {
		t.Fatalf("env 30s over JSON 300 -> HotPairTTL = %v, want 30s", q.HotPairTTL)
	}
	if q := loadQueueConfig(t, `{"hot_pair_ttl": 300}`, map[string]string{"BLNK_QUEUE_HOT_PAIR_TTL": "500ms"}); q.HotPairTTL != 500*time.Millisecond {
		t.Fatalf("env 500ms over JSON 300 -> HotPairTTL = %v, want 500ms", q.HotPairTTL)
	}
	if q := loadQueueConfig(t, `{"hot_pair_ttl": "2m"}`, map[string]string{"BLNK_QUEUE_HOT_PAIR_TTL": "10s"}); q.HotPairTTL != 10*time.Second {
		t.Fatalf(`env 10s over JSON "2m" -> HotPairTTL = %v, want 10s`, q.HotPairTTL)
	}
}

func TestHotPairTTL_ProgrammaticValuesPreserved(t *testing.T) {
	preserveConfigStore(t)
	isolateQueueEnv(t, nil)

	cases := []struct {
		name string
		in   time.Duration
		want time.Duration
	}{
		{name: "programmatic 100us", in: 100 * time.Microsecond, want: 100 * time.Microsecond},
		{name: "programmatic 500us", in: 500 * time.Microsecond, want: 500 * time.Microsecond},
		{name: "programmatic 500ms", in: 500 * time.Millisecond, want: 500 * time.Millisecond},
		{name: "programmatic 2m", in: 2 * time.Minute, want: 2 * time.Minute},
		{name: "programmatic zero defaults to 5m", in: 0, want: 5 * time.Minute},
		{name: "programmatic negative defaults to 5m", in: -5 * time.Second, want: 5 * time.Minute},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cnf := Configuration{
				ProjectName: "Test Project",
				DataSource:  DataSourceConfig{Dns: "some-dns"},
				Redis:       RedisConfig{Dns: "localhost:6379"},
				Queue:       QueueConfig{HotPairTTL: tc.in},
			}
			withTestAuth(&cnf)
			MockConfig(&cnf)

			loaded, err := Fetch()
			if err != nil {
				t.Fatalf("Fetch: %v", err)
			}
			if loaded.Queue.HotPairTTL != tc.want {
				t.Fatalf("HotPairTTL = %v, want %v", loaded.Queue.HotPairTTL, tc.want)
			}
		})
	}
}

func TestHotPairTTL_JSONMarshalRoundTrip(t *testing.T) {
	cases := []struct {
		name string
		ttl  time.Duration
		want time.Duration
	}{
		{name: "zero defaults to 5m on reload", ttl: 0, want: 5 * time.Minute},
		{name: "whole seconds 2s", ttl: 2 * time.Second, want: 2 * time.Second},
		{name: "whole minutes 5m", ttl: 5 * time.Minute, want: 5 * time.Minute},
		{name: "sub-millisecond 100us", ttl: 100 * time.Microsecond, want: 100 * time.Microsecond},
		{name: "sub-second 500ms", ttl: 500 * time.Millisecond, want: 500 * time.Millisecond},
		{name: "mixed 1500ms", ttl: 1500 * time.Millisecond, want: 1500 * time.Millisecond},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			preserveConfigStore(t)
			isolateQueueEnv(t, nil)

			sample := Configuration{
				ProjectName: "RoundTrip Project",
				DataSource:  DataSourceConfig{Dns: "postgres://localhost:5432/blnk"},
				Redis:       RedisConfig{Dns: "localhost:6379"},
				Server:      ServerConfig{Secure: true, SecretKey: "test-secret"},
				Queue: QueueConfig{
					TransactionQueue:          "custom:txn",
					WebhookQueue:              "custom:webhook",
					IndexQueue:                "custom:index",
					NumberOfQueues:            4,
					EnableHotLane:             true,
					HotQueueName:              "custom:hot",
					HotQueueConcurrency:       2,
					HotPairTTL:                tc.ttl,
					EnableBackpressure:        false,
					BackpressureMemoryPercent: 90,
					BackpressureCheckInterval: 250 * time.Millisecond,
				},
			}
			raw, err := json.Marshal(sample)
			if err != nil {
				t.Fatalf("json.Marshal: %v", err)
			}
			path := filepath.Join(t.TempDir(), "blnk.json")
			if err := os.WriteFile(path, raw, 0o600); err != nil {
				t.Fatalf("write config: %v", err)
			}
			if err := loadConfigFromFile(path); err != nil {
				t.Fatalf("loadConfigFromFile: %v", err)
			}
			loaded, err := Fetch()
			if err != nil {
				t.Fatalf("Fetch: %v", err)
			}
			if loaded.Queue.HotPairTTL != tc.want {
				t.Fatalf("HotPairTTL = %v, want %v (json=%s)", loaded.Queue.HotPairTTL, tc.want, string(raw))
			}
			if loaded.Queue.EnableBackpressure {
				t.Fatal("marshaled EnableBackpressure=false must survive round-trip")
			}
			if loaded.Queue.TransactionQueue != "custom:txn" ||
				loaded.Queue.WebhookQueue != "custom:webhook" ||
				loaded.Queue.IndexQueue != "custom:index" ||
				loaded.Queue.NumberOfQueues != 4 ||
				!loaded.Queue.EnableHotLane ||
				loaded.Queue.HotQueueName != "custom:hot" ||
				loaded.Queue.HotQueueConcurrency != 2 ||
				loaded.Queue.BackpressureMemoryPercent != 90 ||
				loaded.Queue.BackpressureCheckInterval != 250*time.Millisecond {
				t.Fatalf("unrelated QueueConfig fields altered across round-trip: %+v", loaded.Queue)
			}
		})
	}
}

func TestHotPairTTL_OverflowAndMalformedJSONRejected(t *testing.T) {
	cases := []struct {
		name      string
		queueJSON string
		wantErr   string
	}{
		{
			name:      "positive seconds overflow time.Duration",
			queueJSON: fmt.Sprintf(`{"hot_pair_ttl": %d}`, maxHotPairTTLSeconds+1),
			wantErr:   "overflows time.Duration",
		},
		{
			name:      "nanosecond-scale integer overflows seconds contract",
			queueJSON: `{"hot_pair_ttl": 60000000000}`,
			wantErr:   "overflows time.Duration",
		},
		{
			name:      "negative seconds overflow time.Duration",
			queueJSON: fmt.Sprintf(`{"hot_pair_ttl": %d}`, minHotPairTTLSeconds-1),
			wantErr:   "overflows time.Duration",
		},
		{
			name:      "integer exceeding int64",
			queueJSON: `{"hot_pair_ttl": 99999999999999999999}`,
			wantErr:   "invalid queue.hot_pair_ttl",
		},
		{
			name:      "fractional number rejected",
			queueJSON: `{"hot_pair_ttl": 1.5}`,
			wantErr:   "invalid queue.hot_pair_ttl",
		},
		{
			name:      "empty duration string",
			queueJSON: `{"hot_pair_ttl": ""}`,
			wantErr:   "invalid queue.hot_pair_ttl",
		},
		{
			name:      "malformed duration string",
			queueJSON: `{"hot_pair_ttl": "not-a-duration"}`,
			wantErr:   "invalid queue.hot_pair_ttl",
		},
		{
			name:      "unitless numeric string",
			queueJSON: `{"hot_pair_ttl": "300"}`,
			wantErr:   "missing unit in duration",
		},
		{
			name:      "duration string overflow",
			queueJSON: `{"hot_pair_ttl": "9999999999h"}`,
			wantErr:   "invalid queue.hot_pair_ttl",
		},
		{
			name:      "boolean rejected",
			queueJSON: `{"hot_pair_ttl": true}`,
			wantErr:   "invalid queue.hot_pair_ttl",
		},
		{
			name:      "object rejected",
			queueJSON: `{"hot_pair_ttl": {}}`,
			wantErr:   "invalid queue.hot_pair_ttl",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := loadQueueConfigErr(t, tc.queueJSON, nil)
			if err == nil {
				t.Fatalf("expected error for %s, got nil", tc.queueJSON)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error = %v, want substring %q", err, tc.wantErr)
			}
		})
	}
}

func TestLoadConfigFromFile_ClosesFileOnSuccessAndDecodeError(t *testing.T) {
	preserveConfigStore(t)
	isolateQueueEnv(t, nil)

	dir := t.TempDir()
	validPath := filepath.Join(dir, "valid.json")
	if err := os.WriteFile(validPath, []byte(`{"project_name":"closed-ok"}`), 0o600); err != nil {
		t.Fatalf("write valid config: %v", err)
	}
	if err := loadConfigFromFile(validPath); err != nil {
		t.Fatalf("loadConfigFromFile(valid): %v", err)
	}
	if err := os.Remove(validPath); err != nil {
		t.Fatalf("remove valid config after load (file still open?): %v", err)
	}

	invalidSyntaxPath := filepath.Join(dir, "invalid-syntax.json")
	if err := os.WriteFile(invalidSyntaxPath, []byte(`{invalid-json`), 0o600); err != nil {
		t.Fatalf("write invalid config: %v", err)
	}
	if err := loadConfigFromFile(invalidSyntaxPath); err == nil {
		t.Fatal("expected JSON decode error for malformed config file")
	}
	if err := os.Remove(invalidSyntaxPath); err != nil {
		t.Fatalf("remove invalid config after failed load (file still open?): %v", err)
	}

	invalidTTLPath := filepath.Join(dir, "invalid-ttl.json")
	if err := os.WriteFile(invalidTTLPath, []byte(`{"queue":{"hot_pair_ttl":"bad"}}`), 0o600); err != nil {
		t.Fatalf("write invalid ttl config: %v", err)
	}
	if err := loadConfigFromFile(invalidTTLPath); err == nil {
		t.Fatal("expected error for invalid queue.hot_pair_ttl")
	}
	if err := os.Remove(invalidTTLPath); err != nil {
		t.Fatalf("remove invalid ttl config after failed load (file still open?): %v", err)
	}
}
