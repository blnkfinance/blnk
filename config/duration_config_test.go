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
	"time"
)

var durationEnvVars = []string{
	"BLNK_DATA_SOURCE_DNS",
	"BLNK_REDIS_DNS",
	"BLNK_SERVER_SECURE",
	"BLNK_SERVER_SECRET_KEY",
	"BLNK_DATABASE_CONN_MAX_LIFETIME",
	"BLNK_DATABASE_CONN_MAX_IDLE_TIME",
	"BLNK_TRANSACTION_HASHCHAIN_POLL_INTERVAL",
	"BLNK_TRANSACTION_HASHCHAIN_TRAILING_DELAY",
	"BLNK_TRANSACTION_LOCK_DURATION",
	"BLNK_TRANSACTION_LOCK_WAIT_TIMEOUT",
	"BLNK_TRANSACTION_ATOMIC_ROLLBACK_TIMEOUT",
}

func loadDurationConfig(t *testing.T, body string, env map[string]string) *Configuration {
	t.Helper()
	preserveConfigStore(t)
	for _, k := range durationEnvVars {
		t.Setenv(k, "")
		_ = os.Unsetenv(k)
	}
	t.Setenv("BLNK_DATA_SOURCE_DNS", "postgres://localhost:5432/blnk")
	t.Setenv("BLNK_REDIS_DNS", "localhost:6379")
	t.Setenv("BLNK_SERVER_SECURE", "true")
	t.Setenv("BLNK_SERVER_SECRET_KEY", "test-secret")
	for k, v := range env {
		t.Setenv(k, v)
	}

	path := filepath.Join(t.TempDir(), "blnk.json")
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
	return cfg
}

func assertDurationConfig(t *testing.T, cfg *Configuration, lifetime, idle, poll, trailing time.Duration) {
	t.Helper()
	if got := cfg.DataSource.ConnMaxLifetime; got != lifetime {
		t.Errorf("data_source.conn_max_lifetime = %v, want %v", got, lifetime)
	}
	if got := cfg.DataSource.ConnMaxIdleTime; got != idle {
		t.Errorf("data_source.conn_max_idle_time = %v, want %v", got, idle)
	}
	if got := cfg.Transaction.HashChain.PollInterval; got != poll {
		t.Errorf("transaction.hash_chain.poll_interval = %v, want %v", got, poll)
	}
	if got := cfg.Transaction.HashChain.TrailingDelay; got != trailing {
		t.Errorf("transaction.hash_chain.trailing_delay = %v, want %v", got, trailing)
	}
}

// TestDurationConfig_JSONIntegerSeconds verifies that the documented integer
// seconds in blnk.json are interpreted as seconds rather than nanoseconds.
func TestDurationConfig_JSONIntegerSeconds(t *testing.T) {
	cfg := loadDurationConfig(t, `{
		"data_source": {
			"conn_max_lifetime": 1800,
			"conn_max_idle_time": 300
		},
		"transaction": {
			"hash_chain": {
				"poll_interval": 5,
				"trailing_delay": 30
			}
		}
	}`, nil)

	assertDurationConfig(t, cfg, 30*time.Minute, 5*time.Minute, 5*time.Second, 30*time.Second)
}

// TestDurationConfig_Defaults checks the existing defaults still apply when the
// duration fields are omitted from the file.
func TestDurationConfig_Defaults(t *testing.T) {
	cfg := loadDurationConfig(t, `{}`, nil)
	assertDurationConfig(t, cfg, 30*time.Minute, 5*time.Minute, 5*time.Second, 30*time.Second)
}

// TestDurationConfig_ExplicitNanosecondsPreserved verifies that explicit
// nanosecond durations of at least one second are not multiplied again.
func TestDurationConfig_ExplicitNanosecondsPreserved(t *testing.T) {
	cfg := loadDurationConfig(t, `{
		"data_source": {
			"conn_max_lifetime": 1800000000000,
			"conn_max_idle_time": 60000000000
		},
		"transaction": {
			"hash_chain": {
				"poll_interval": 2000000000,
				"trailing_delay": 45000000000
			}
		}
	}`, nil)

	assertDurationConfig(t, cfg, 30*time.Minute, 1*time.Minute, 2*time.Second, 45*time.Second)
}

// TestDurationConfig_EnvironmentOverridesFile verifies environment duration
// strings still override the JSON values.
func TestDurationConfig_EnvironmentOverridesFile(t *testing.T) {
	cfg := loadDurationConfig(t, `{
		"data_source": {
			"conn_max_lifetime": 1800,
			"conn_max_idle_time": 300
		},
		"transaction": {
			"hash_chain": {
				"poll_interval": 5,
				"trailing_delay": 30
			}
		}
	}`, map[string]string{
		"BLNK_DATABASE_CONN_MAX_LIFETIME":           "15m",
		"BLNK_DATABASE_CONN_MAX_IDLE_TIME":          "2m",
		"BLNK_TRANSACTION_HASHCHAIN_POLL_INTERVAL":  "7s",
		"BLNK_TRANSACTION_HASHCHAIN_TRAILING_DELAY": "12s",
	})

	assertDurationConfig(t, cfg, 15*time.Minute, 2*time.Minute, 7*time.Second, 12*time.Second)
}

func TestDurationConfig_EnvSubSecondPreserved(t *testing.T) {
	cfg := loadDurationConfig(t, `{
		"transaction": {
			"hash_chain": {
				"poll_interval": 5
			}
		}
	}`, map[string]string{
		"BLNK_DATABASE_CONN_MAX_LIFETIME":           "700ms",
		"BLNK_DATABASE_CONN_MAX_IDLE_TIME":          "600ms",
		"BLNK_TRANSACTION_HASHCHAIN_POLL_INTERVAL":  "500ms",
		"BLNK_TRANSACTION_HASHCHAIN_TRAILING_DELAY": "400ms",
		"BLNK_TRANSACTION_LOCK_DURATION":            "300ms",
		"BLNK_TRANSACTION_LOCK_WAIT_TIMEOUT":        "200ms",
		"BLNK_TRANSACTION_ATOMIC_ROLLBACK_TIMEOUT":  "100ms",
	})

	assertDurationConfig(t, cfg, 700*time.Millisecond, 600*time.Millisecond, 500*time.Millisecond, 400*time.Millisecond)
	txn := cfg.Transaction
	if txn.LockDuration != 300*time.Millisecond || txn.LockWaitTimeout != 200*time.Millisecond || txn.AtomicRollbackTimeout != 100*time.Millisecond {
		t.Fatalf("transaction durations changed after environment override: %+v", txn)
	}
}

func TestDurationConfig_ProgrammaticSubSecondPreserved(t *testing.T) {
	preserveConfigStore(t)
	cfg := Configuration{
		DataSource:  DataSourceConfig{Dns: "some-dns", ConnMaxLifetime: 900 * time.Millisecond, ConnMaxIdleTime: 800 * time.Millisecond},
		Redis:       RedisConfig{Dns: "localhost:6379"},
		Transaction: TransactionConfig{HashChain: HashChainConfig{PollInterval: 500 * time.Millisecond, TrailingDelay: 100 * time.Millisecond}},
	}
	withTestAuth(&cfg)
	MockConfig(&cfg)
	got, err := Fetch()
	if err != nil {
		t.Fatal(err)
	}
	assertDurationConfig(t, got, 900*time.Millisecond, 800*time.Millisecond, 500*time.Millisecond, 100*time.Millisecond)
}
