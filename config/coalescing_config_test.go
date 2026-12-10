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

	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
)

// loadTransactionConfig loads a config file with the given "transaction" JSON
// object (or no "transaction" key when empty) plus the given environment and
// returns the transaction settings that came out.
func loadTransactionConfig(t *testing.T, transactionJSON string, env map[string]string) TransactionConfig {
	t.Helper()
	t.Setenv("BLNK_DATA_SOURCE_DNS", "postgres://localhost:5432/blnk")
	t.Setenv("BLNK_REDIS_DNS", "localhost:6379")
	t.Setenv("BLNK_SERVER_SECURE", "true")
	t.Setenv("BLNK_SERVER_SECRET_KEY", "test-secret")
	for _, k := range []string{"BLNK_TRANSACTION_ENABLE_COALESCING", "BLNK_TRANSACTION_BATCH_SIZE"} {
		t.Setenv(k, "")
		_ = os.Unsetenv(k)
	}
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
	return cfg.Transaction
}

func TestCoalescing_OnByDefault(t *testing.T) {
	tc := loadTransactionConfig(t, "", nil)
	if !tc.EnableCoalescing {
		t.Fatal("coalescing must be on when neither the file nor the environment sets it")
	}
	if tc.BatchSize != defaultTransaction.BatchSize {
		t.Fatalf("batch size should default to %d, got %d", defaultTransaction.BatchSize, tc.BatchSize)
	}
}

func TestCoalescing_ExplicitOffInEnvironment(t *testing.T) {
	tc := loadTransactionConfig(t, "", map[string]string{"BLNK_TRANSACTION_ENABLE_COALESCING": "false"})
	if tc.EnableCoalescing {
		t.Fatal("BLNK_TRANSACTION_ENABLE_COALESCING=false must turn coalescing off")
	}
}

func TestCoalescing_ExplicitOffInFile(t *testing.T) {
	tc := loadTransactionConfig(t, `{"enable_coalescing": false}`, nil)
	if tc.EnableCoalescing {
		t.Fatal("\"enable_coalescing\": false in the file must turn coalescing off")
	}
}

func TestCoalescing_EnvironmentOverridesFile(t *testing.T) {
	if tc := loadTransactionConfig(t, `{"enable_coalescing": false}`, map[string]string{"BLNK_TRANSACTION_ENABLE_COALESCING": "true"}); !tc.EnableCoalescing {
		t.Fatal("environment true must win over a file that says false")
	}
	if tc := loadTransactionConfig(t, `{"enable_coalescing": true}`, map[string]string{"BLNK_TRANSACTION_ENABLE_COALESCING": "false"}); tc.EnableCoalescing {
		t.Fatal("environment false must win over a file that says true")
	}
}

func coalescingWarnings(hook *test.Hook) int {
	n := 0
	for _, e := range hook.AllEntries() {
		if e.Level == logrus.WarnLevel && strings.Contains(e.Message, "coalescing is enabled but batch_size is below 2") {
			n++
		}
	}
	return n
}

func TestCoalescing_WarnsWhenBatchSizeTurnsItOff(t *testing.T) {
	hook := test.NewGlobal()
	defer hook.Reset()

	tc := loadTransactionConfig(t, "", map[string]string{"BLNK_TRANSACTION_BATCH_SIZE": "1"})
	if !tc.EnableCoalescing || tc.BatchSize != 1 {
		t.Fatalf("unexpected config: enable=%v batch=%d", tc.EnableCoalescing, tc.BatchSize)
	}
	if got := coalescingWarnings(hook); got != 1 {
		t.Fatalf("expected one startup warning about batch_size < 2, got %d", got)
	}
}

func TestCoalescing_NoWarningWhenOffOrBatchingWorks(t *testing.T) {
	hook := test.NewGlobal()
	defer hook.Reset()

	loadTransactionConfig(t, "", map[string]string{"BLNK_TRANSACTION_BATCH_SIZE": "1", "BLNK_TRANSACTION_ENABLE_COALESCING": "false"})
	loadTransactionConfig(t, "", nil)
	if got := coalescingWarnings(hook); got != 0 {
		t.Fatalf("expected no batch_size warning, got %d", got)
	}
}
