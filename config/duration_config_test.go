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
	"strings"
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
	"BLNK_RECONCILIATION_RETRY_DELAY",
	"BLNK_TRANSACTION_LOCK_DURATION",
	"BLNK_TRANSACTION_LOCK_WAIT_TIMEOUT",
}

func loadDurationConfigErr(t *testing.T, body string, env map[string]string) (*Configuration, error) {
	t.Helper()
	preserveConfigStore(t)
	for _, k := range durationEnvVars {
		t.Setenv(k, "unset-me")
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
		return nil, err
	}
	return Fetch()
}

func loadDurationConfig(t *testing.T, body string, env map[string]string) *Configuration {
	t.Helper()
	cfg, err := loadDurationConfigErr(t, body, env)
	if err != nil {
		t.Fatalf("loadDurationConfig: %v", err)
	}
	return cfg
}

func assertDocumentedDurations(t *testing.T, cfg *Configuration, lifetime, idle, poll, trailing, retry time.Duration) {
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
	if got := cfg.Reconciliation.RetryDelay; got != retry {
		t.Errorf("reconciliation.retry_delay = %v, want %v", got, retry)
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
			},
			"lock_duration": 60,
			"lock_wait_timeout": 3
		},
		"reconciliation": {
			"retry_delay": 5
		}
	}`, nil)

	assertDocumentedDurations(t, cfg, 30*time.Minute, 5*time.Minute, 5*time.Second, 30*time.Second, 5*time.Second)
	if cfg.Transaction.LockDuration != 60*time.Second {
		t.Errorf("transaction.lock_duration = %v, want 60s", cfg.Transaction.LockDuration)
	}
	if cfg.Transaction.LockWaitTimeout != 3*time.Second {
		t.Errorf("transaction.lock_wait_timeout = %v, want 3s", cfg.Transaction.LockWaitTimeout)
	}
}

// TestDurationConfig_RetryDelayJSONIntegerSeconds covers the field #532 missed:
// a JSON 5 must load as 5s, not 5ns.
func TestDurationConfig_RetryDelayJSONIntegerSeconds(t *testing.T) {
	cfg := loadDurationConfig(t, `{"reconciliation": {"retry_delay": 5}}`, nil)
	if cfg.Reconciliation.RetryDelay != 5*time.Second {
		t.Fatalf("reconciliation.retry_delay = %v, want 5s", cfg.Reconciliation.RetryDelay)
	}
}

// TestDurationConfig_Defaults checks the existing defaults still apply when the
// duration fields are omitted from the file, and that the documented JSON
// integers load as those same default durations.
func TestDurationConfig_Defaults(t *testing.T) {
	cfg := loadDurationConfig(t, `{}`, nil)
	assertDocumentedDurations(t, cfg, 30*time.Minute, 5*time.Minute, 5*time.Second, 30*time.Second, 5*time.Second)
	if cfg.Transaction.LockDuration != 5*time.Minute {
		t.Errorf("default transaction.lock_duration = %v, want 5m", cfg.Transaction.LockDuration)
	}
	if cfg.Transaction.LockWaitTimeout != 3*time.Second {
		t.Errorf("default transaction.lock_wait_timeout = %v, want 3s", cfg.Transaction.LockWaitTimeout)
	}

	documented := loadDurationConfig(t, `{
		"data_source": {
			"conn_max_lifetime": 1800,
			"conn_max_idle_time": 300
		},
		"transaction": {
			"hash_chain": {
				"poll_interval": 5,
				"trailing_delay": 30
			}
		},
		"reconciliation": {
			"retry_delay": 5
		}
	}`, nil)
	assertDocumentedDurations(t, documented, 30*time.Minute, 5*time.Minute, 5*time.Second, 30*time.Second, 5*time.Second)
}

// TestDurationConfig_JSONDurationStrings accepts Go duration strings in JSON,
// including sub-second values that a bare integer cannot express.
func TestDurationConfig_JSONDurationStrings(t *testing.T) {
	cfg := loadDurationConfig(t, `{
		"data_source": {
			"conn_max_lifetime": "30m",
			"conn_max_idle_time": "5m"
		},
		"transaction": {
			"hash_chain": {
				"poll_interval": "500ms",
				"trailing_delay": "30s"
			},
			"lock_duration": "1m",
			"lock_wait_timeout": "3s"
		},
		"reconciliation": {
			"retry_delay": "5s"
		}
	}`, nil)

	assertDocumentedDurations(t, cfg, 30*time.Minute, 5*time.Minute, 500*time.Millisecond, 30*time.Second, 5*time.Second)
	if cfg.Transaction.LockDuration != time.Minute {
		t.Errorf("transaction.lock_duration = %v, want 1m", cfg.Transaction.LockDuration)
	}
	if cfg.Transaction.LockWaitTimeout != 3*time.Second {
		t.Errorf("transaction.lock_wait_timeout = %v, want 3s", cfg.Transaction.LockWaitTimeout)
	}
}

// TestDurationConfig_SubSecondNanosecondIntegerIsSeconds closes the #532 edge
// case: 500000000 must not be treated as 0.5s and then multiplied into
// 500,000,000 seconds. Bare JSON integers are seconds, so this value is
// 500000000s.
func TestDurationConfig_SubSecondNanosecondIntegerIsSeconds(t *testing.T) {
	cfg := loadDurationConfig(t, `{
		"data_source": {
			"conn_max_lifetime": 500000000,
			"conn_max_idle_time": 500000000
		},
		"transaction": {
			"hash_chain": {
				"poll_interval": 500000000,
				"trailing_delay": 500000000
			}
		},
		"reconciliation": {
			"retry_delay": 500000000
		}
	}`, nil)

	want := 500000000 * time.Second
	assertDocumentedDurations(t, cfg, want, want, want, want, want)
}

// TestDurationConfig_NanosecondScaleIntegerRejected refuses JSON integers that
// cannot be represented as seconds of time.Duration, instead of silently
// keeping a nanosecond-scale number or overflowing into an absurd duration.
func TestDurationConfig_NanosecondScaleIntegerRejected(t *testing.T) {
	_, err := loadDurationConfigErr(t, `{
		"data_source": {
			"conn_max_lifetime": 1800000000000
		}
	}`, nil)
	if err == nil {
		t.Fatal("expected overflow error for nanosecond-scale conn_max_lifetime, got nil")
	}
	if !strings.Contains(err.Error(), "overflows time.Duration") {
		t.Fatalf("error = %v, want overflow of time.Duration", err)
	}
}

// TestDurationConfig_EnvironmentOverridesFile verifies environment duration
// strings still override the JSON values.
func TestDurationConfig_EnvironmentOverridesFile(t *testing.T) {
	cfg := loadDurationConfig(t, `{
		"data_source": {
			"conn_max_lifetime": "30m",
			"conn_max_idle_time": "5m"
		},
		"transaction": {
			"hash_chain": {
				"poll_interval": "5s",
				"trailing_delay": "30s"
			}
		},
		"reconciliation": {
			"retry_delay": "5s"
		}
	}`, map[string]string{
		"BLNK_DATABASE_CONN_MAX_LIFETIME":           "15m",
		"BLNK_DATABASE_CONN_MAX_IDLE_TIME":          "2m",
		"BLNK_TRANSACTION_HASHCHAIN_POLL_INTERVAL":  "7s",
		"BLNK_TRANSACTION_HASHCHAIN_TRAILING_DELAY": "12s",
		"BLNK_RECONCILIATION_RETRY_DELAY":           "9s",
	})

	assertDocumentedDurations(t, cfg, 15*time.Minute, 2*time.Minute, 7*time.Second, 12*time.Second, 9*time.Second)
}

// TestDurationConfig_EnvSubSecondPreserved verifies that a sub-second env
// duration such as "500ms" is kept as-is. Environment values already use Go
// duration syntax and must not be re-read as integer seconds.
func TestDurationConfig_EnvSubSecondPreserved(t *testing.T) {
	cfg := loadDurationConfig(t, `{
		"transaction": {
			"hash_chain": {
				"poll_interval": 5
			}
		}
	}`, map[string]string{
		"BLNK_TRANSACTION_HASHCHAIN_POLL_INTERVAL": "500ms",
		"BLNK_RECONCILIATION_RETRY_DELAY":          "250ms",
		"BLNK_TRANSACTION_LOCK_WAIT_TIMEOUT":       "500ms",
	})

	assertDocumentedDurations(t, cfg, 30*time.Minute, 5*time.Minute, 500*time.Millisecond, 30*time.Second, 250*time.Millisecond)
	if cfg.Transaction.LockWaitTimeout != 500*time.Millisecond {
		t.Errorf("transaction.lock_wait_timeout = %v, want 500ms", cfg.Transaction.LockWaitTimeout)
	}
}
