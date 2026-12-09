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

// loadHashChainConfig loads a config file with the given "transaction" JSON
// object (or no "transaction" key when empty) and returns the hash-chain
// settings that came out. DNS and auth settings come from the environment so
// each case only describes what it is testing.
func loadHashChainConfig(t *testing.T, transactionJSON string, env map[string]string) HashChainConfig {
	t.Helper()
	t.Setenv("BLNK_DATA_SOURCE_DNS", "postgres://localhost:5432/blnk")
	t.Setenv("BLNK_REDIS_DNS", "localhost:6379")
	t.Setenv("BLNK_SERVER_SECURE", "true")
	t.Setenv("BLNK_SERVER_SECRET_KEY", "test-secret")
	t.Setenv("BLNK_TRANSACTION_HASHCHAIN_ENABLED", "")
	_ = os.Unsetenv("BLNK_TRANSACTION_HASHCHAIN_ENABLED")
	for k, v := range env {
		t.Setenv(k, v)
	}

	path := filepath.Join(t.TempDir(), "blnk.json")
	body := "{}"
	if transactionJSON != "" {
		body = "{\"transaction\": " + transactionJSON + "}"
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
	return cfg.Transaction.HashChain
}

func TestHashChain_OnByDefault(t *testing.T) {
	hc := loadHashChainConfig(t, "", nil)
	if !hc.Enabled {
		t.Fatal("hash chain must be enabled when nothing is configured")
	}
	if hc.PollInterval != 5*time.Second || hc.BatchSize != 1000 || hc.TrailingDelay != 30*time.Second {
		t.Fatalf("unexpected tuning defaults: %+v", hc)
	}
}

func TestHashChain_OnWhenOnlyTuningIsSet(t *testing.T) {
	hc := loadHashChainConfig(t, `{"hash_chain": {"batch_size": 250, "poll_interval": 2000000000}}`, nil)
	if !hc.Enabled {
		t.Fatal("setting tuning values without \"enabled\" must not switch the chain off")
	}
	if hc.BatchSize != 250 || hc.PollInterval != 2*time.Second {
		t.Fatalf("tuning values from the file were not kept: %+v", hc)
	}
}

func TestHashChain_OnWhenTransactionSectionHasOtherSettings(t *testing.T) {
	hc := loadHashChainConfig(t, `{"batch_size": 50}`, nil)
	if !hc.Enabled {
		t.Fatal("an unrelated transaction setting must not switch the chain off")
	}
}

func TestHashChain_ExplicitOffInFile(t *testing.T) {
	hc := loadHashChainConfig(t, `{"hash_chain": {"enabled": false}}`, nil)
	if hc.Enabled {
		t.Fatal("\"enabled\": false in the file must turn the chain off")
	}
	if hc.BatchSize != 1000 {
		t.Fatalf("tuning defaults should still be filled in when off: %+v", hc)
	}
}

func TestHashChain_ExplicitOffInEnvironment(t *testing.T) {
	hc := loadHashChainConfig(t, "", map[string]string{"BLNK_TRANSACTION_HASHCHAIN_ENABLED": "false"})
	if hc.Enabled {
		t.Fatal("BLNK_TRANSACTION_HASHCHAIN_ENABLED=false must turn the chain off")
	}
}

func TestHashChain_EnvironmentOverridesFile(t *testing.T) {
	off := `{"hash_chain": {"enabled": false}}`
	if hc := loadHashChainConfig(t, off, map[string]string{"BLNK_TRANSACTION_HASHCHAIN_ENABLED": "true"}); !hc.Enabled {
		t.Fatal("environment true must win over a file that says false")
	}
	on := `{"hash_chain": {"enabled": true}}`
	if hc := loadHashChainConfig(t, on, map[string]string{"BLNK_TRANSACTION_HASHCHAIN_ENABLED": "false"}); hc.Enabled {
		t.Fatal("environment false must win over a file that says true")
	}
}

func TestHashChain_MissingConfigFileUsesDefaults(t *testing.T) {
	t.Setenv("BLNK_DATA_SOURCE_DNS", "postgres://localhost:5432/blnk")
	t.Setenv("BLNK_REDIS_DNS", "localhost:6379")
	t.Setenv("BLNK_SERVER_SECURE", "true")
	t.Setenv("BLNK_SERVER_SECRET_KEY", "test-secret")
	_ = os.Unsetenv("BLNK_TRANSACTION_HASHCHAIN_ENABLED")

	if err := loadConfigFromFile(filepath.Join(t.TempDir(), "does-not-exist.json")); err != nil {
		t.Fatalf("loadConfigFromFile: %v", err)
	}
	cfg, err := Fetch()
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if !cfg.Transaction.HashChain.Enabled {
		t.Fatal("hash chain must be on when running from environment variables alone")
	}
}
