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
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/kelseyhightower/envconfig"
	"github.com/sirupsen/logrus"
)

// Default constants
const (
	DEFAULT_PORT               = "5001"
	DEFAULT_CLEANUP_SEC        = 10800 // 3 hours in seconds
	DEFAULT_TYPESENSE_KEY      = "blnk-api-key"
	DEFAULT_MONITORING_PORT    = "5004"
	DEFAULT_MAX_UPLOAD_SIZE_MB = 256 // caps reconciliation file uploads
	// DEFAULT_MAX_REQUEST_BODY_SIZE_MB caps non-upload request bodies so a large
	// POST can't exhaust memory before a handler (or the auth middleware) reads it.
	DEFAULT_MAX_REQUEST_BODY_SIZE_MB = 5
	// DEFAULT_UPLOAD_URL_TIMEOUT_SEC caps how long a URL-based reconciliation
	// upload may spend fetching the remote body, preventing a slow or stalled
	// upstream from hanging the handler.
	DEFAULT_UPLOAD_URL_TIMEOUT_SEC = 30
)

// Default values for different configurations
var (
	defaultTransaction = TransactionConfig{
		BatchSize:                  1000,
		MaxQueueSize:               1000,
		MaxWorkers:                 10,
		LockDuration:               5 * time.Minute,
		LockWaitTimeout:            3 * time.Second,
		IndexQueuePrefix:           "transactions",
		EnableCoalescing:           true,
		EnableQueuedChecks:         false,
		DisableBatchReferenceCheck: false,
	}

	defaultReconciliation = ReconciliationConfig{
		DefaultStrategy:  "one_to_one",
		ProgressInterval: 100,
		MaxRetries:       3,
		RetryDelay:       5 * time.Second,
	}

	defaultTypeSense = TypeSenseConfig{
		BackpressureRetryInterval: 5 * time.Second,
	}

	defaultQueue = QueueConfig{
		TransactionQueue:                "new:transaction",
		WebhookQueue:                    "new:webhook",
		IndexQueue:                      "new:index",
		InflightExpiryQueue:             "new:inflight-expiry",
		InflightCommitQueue:             "new:inflight-commit",
		NumberOfQueues:                  20,
		EnableHotLane:                   false,
		HotQueueName:                    "hot_transactions",
		HotQueueConcurrency:             1,
		HotPairTTL:                      5 * time.Minute,
		HotPairLockContentionThreshold:  3,
		RejectLockContentionImmediately: false,
		MaxRetryAttempts:                5,
		MonitoringPort:                  DEFAULT_MONITORING_PORT,
		WebhookConcurrency:              20,
		TransactionWorkerConcurrency:    4,
		EnableBackpressure:              true,
		BackpressureMemoryPercent:       85,
		BackpressureCheckInterval:       500 * time.Millisecond,
	}

	defaultRedis = RedisConfig{
		PoolSize:        100,
		MinIdleConns:    20,
		ConnMaxIdleTime: 2 * time.Minute,
	}

	defaultDatabase = DataSourceConfig{
		MaxOpenConns:    50,
		MaxIdleConns:    25,
		ConnMaxLifetime: 30 * time.Minute,
		ConnMaxIdleTime: 5 * time.Minute,
	}
)

var ConfigStore atomic.Value

type ServerConfig struct {
	SSL                  bool   `json:"ssl"                      envconfig:"BLNK_SERVER_SSL"`
	CertStoragePath      string `json:"cert_storage_path"        envconfig:"BLNK_CERT_STORAGE_PATH"`
	Secure               bool   `json:"secure"                   envconfig:"BLNK_SERVER_SECURE"`
	SecretKey            string `json:"secret_key"               envconfig:"BLNK_SERVER_SECRET_KEY"`
	Domain               string `json:"domain"                   envconfig:"BLNK_SERVER_SSL_DOMAIN"`
	Email                string `json:"ssl_email"                envconfig:"BLNK_SERVER_SSL_EMAIL"`
	Port                 string `json:"port"                     envconfig:"BLNK_SERVER_PORT"`
	MetricsBearerToken   string `json:"metrics_bearer_token"     envconfig:"BLNK_METRICS_BEARER_TOKEN"`
	MaxUploadSizeMB      int64  `json:"max_upload_size_mb"       envconfig:"BLNK_SERVER_MAX_UPLOAD_SIZE_MB"`
	MaxRequestBodySizeMB int64  `json:"max_request_body_size_mb" envconfig:"BLNK_SERVER_MAX_REQUEST_BODY_SIZE_MB"`

	// UploadWhitelist is a comma-separated list of exact hostnames permitted as
	// targets for URL-based reconciliation uploads (BLNK_UPLOAD_DOMAIN_WHITELIST).
	// Empty/unset means deny-by-default: every URL upload is rejected. Listing a
	// bare IP literal or "localhost" is unsafe and defeats the SSRF guard.
	UploadDomainWhitelist string `json:"upload_whitelist"       envconfig:"BLNK_UPLOAD_DOMAIN_WHITELIST"`
	// UploadURLTimeoutSec caps the HTTP GET issued for a URL-based upload
	// (BLNK_UPLOAD_URL_TIMEOUT_SEC). Defaults to DEFAULT_UPLOAD_URL_TIMEOUT_SEC.
	UploadURLTimeoutSec int `json:"upload_url_timeout_sec" envconfig:"BLNK_UPLOAD_URL_TIMEOUT_SEC"`
}

type DataSourceConfig struct {
	Dns          string `json:"dns"                envconfig:"BLNK_DATA_SOURCE_DNS"`
	MaxOpenConns int    `json:"max_open_conns"     envconfig:"BLNK_DATABASE_MAX_OPEN_CONNS"`
	MaxIdleConns int    `json:"max_idle_conns"     envconfig:"BLNK_DATABASE_MAX_IDLE_CONNS"`
	// ConnMaxLifetime and ConnMaxIdleTime follow the JSON seconds contract
	// documented for blnk.json: bare integers are seconds, and strings are Go
	// durations. See parseJSONSecondsDuration.
	ConnMaxLifetime time.Duration `json:"conn_max_lifetime"  envconfig:"BLNK_DATABASE_CONN_MAX_LIFETIME"`
	ConnMaxIdleTime time.Duration `json:"conn_max_idle_time" envconfig:"BLNK_DATABASE_CONN_MAX_IDLE_TIME"`
}

// MarshalJSON encodes data-source durations with the same contract UnmarshalJSON
// accepts: whole seconds as integers, otherwise a Go duration string.
func (d DataSourceConfig) MarshalJSON() ([]byte, error) {
	type dataSourceConfigAlias DataSourceConfig
	return json.Marshal(&struct {
		dataSourceConfigAlias
		ConnMaxLifetime any `json:"conn_max_lifetime"`
		ConnMaxIdleTime any `json:"conn_max_idle_time"`
	}{
		dataSourceConfigAlias: dataSourceConfigAlias(d),
		ConnMaxLifetime:       marshalJSONSecondsDuration(d.ConnMaxLifetime),
		ConnMaxIdleTime:       marshalJSONSecondsDuration(d.ConnMaxIdleTime),
	})
}

// UnmarshalJSON decodes DataSourceConfig while reading conn_max_lifetime and
// conn_max_idle_time by JSON representation rather than as nanoseconds.
func (d *DataSourceConfig) UnmarshalJSON(data []byte) error {
	if d == nil {
		return errors.New("DataSourceConfig: UnmarshalJSON on nil pointer")
	}
	trimmed := bytes.TrimSpace(data)
	if bytes.Equal(trimmed, []byte("null")) {
		return nil
	}

	type dataSourceConfigAlias DataSourceConfig
	aux := struct {
		*dataSourceConfigAlias
		ConnMaxLifetime json.RawMessage `json:"conn_max_lifetime"`
		ConnMaxIdleTime json.RawMessage `json:"conn_max_idle_time"`
	}{
		dataSourceConfigAlias: (*dataSourceConfigAlias)(d),
	}
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}
	if err := applyJSONSecondsDuration(&d.ConnMaxLifetime, "data_source.conn_max_lifetime", aux.ConnMaxLifetime); err != nil {
		return err
	}
	return applyJSONSecondsDuration(&d.ConnMaxIdleTime, "data_source.conn_max_idle_time", aux.ConnMaxIdleTime)
}

type RedisConfig struct {
	Dns           string `json:"dns"             envconfig:"BLNK_REDIS_DNS"`
	SkipTLSVerify bool   `json:"skip_tls_verify" envconfig:"BLNK_REDIS_SKIP_TLS_VERIFY"`
	PoolSize      int    `json:"pool_size"       envconfig:"BLNK_REDIS_POOL_SIZE"`
	MinIdleConns  int    `json:"min_idle_conns"  envconfig:"BLNK_REDIS_MIN_IDLE_CONNS"`
	// ConnMaxIdleTime must stay below any server or proxy idle timeout
	// (managed Redis/Valkey services commonly use 300s) so pooled connections
	// are recycled before the remote end closes them ("write: broken pipe").
	ConnMaxIdleTime time.Duration `json:"conn_max_idle_time" envconfig:"BLNK_REDIS_CONN_MAX_IDLE_TIME"`
}

type TypeSenseConfig struct {
	Dns                       string        `json:"dns"                             envconfig:"BLNK_TYPESENSE_DNS"`
	BackpressureRetryInterval time.Duration `json:"backpressure_retry_interval"     envconfig:"BLNK_TYPESENSE_BACKPRESSURE_RETRY_INTERVAL"`
}

type AccountGenerationHttpService struct {
	Url     string `json:"url"`
	Timeout int    `json:"timeout"`
	Headers struct {
		Authorization string `json:"Authorization"`
	} `json:"headers"`
}
type AccountNumberGenerationConfig struct {
	EnableAutoGeneration bool                         `json:"enable_auto_generation"`
	HttpService          AccountGenerationHttpService `json:"http_service"`
}

type RateLimitConfig struct {
	RequestsPerSecond  *float64 `json:"requests_per_second"  envconfig:"BLNK_RATE_LIMIT_RPS"`
	Burst              *int     `json:"burst"                envconfig:"BLNK_RATE_LIMIT_BURST"`
	CleanupIntervalSec *int     `json:"cleanup_interval_sec" envconfig:"BLNK_RATE_LIMIT_CLEANUP_INTERVAL_SEC"`
}

type SlackWebhook struct {
	WebhookUrl string `json:"webhook_url" envconfig:"BLNK_SLACK_WEBHOOK_URL"`
}

type WebhookConfig struct {
	Url     string            `json:"url"     envconfig:"BLNK_WEBHOOK_URL"`
	Headers map[string]string `json:"headers" envconfig:"BLNK_WEBHOOK_HEADERS"`
}

type Notification struct {
	Slack   SlackWebhook  `json:"slack"`
	Webhook WebhookConfig `json:"webhook"`
}

type TransactionConfig struct {
	BatchSize    int `json:"batch_size"                    envconfig:"BLNK_TRANSACTION_BATCH_SIZE"`
	MaxQueueSize int `json:"max_queue_size"                envconfig:"BLNK_TRANSACTION_MAX_QUEUE_SIZE"`
	MaxWorkers   int `json:"max_workers"                   envconfig:"BLNK_TRANSACTION_MAX_WORKERS"`
	// LockDuration and LockWaitTimeout use the same JSON seconds contract as
	// the other documented integer-second fields. See parseJSONSecondsDuration.
	LockDuration               time.Duration `json:"lock_duration"                 envconfig:"BLNK_TRANSACTION_LOCK_DURATION"`
	LockWaitTimeout            time.Duration `json:"lock_wait_timeout"             envconfig:"BLNK_TRANSACTION_LOCK_WAIT_TIMEOUT"`
	IndexQueuePrefix           string        `json:"index_queue_prefix"            envconfig:"BLNK_TRANSACTION_INDEX_QUEUE_PREFIX"`
	EnableCoalescing           bool          `json:"enable_coalescing"             envconfig:"BLNK_TRANSACTION_ENABLE_COALESCING"`
	EnableQueuedChecks         bool          `json:"enable_queued_checks"          envconfig:"BLNK_TRANSACTION_ENABLE_QUEUED_CHECKS"`
	DisableBatchReferenceCheck bool          `json:"disable_batch_reference_check" envconfig:"BLNK_TRANSACTION_DISABLE_BATCH_REFERENCE_CHECK"`
	// DisableIdempotentReplay restores the old answer to a create that repeats
	// a recorded reference: a duplicate-reference error, even when the payload
	// is the same. By default such a retry gets the recorded transaction back.
	DisableIdempotentReplay bool            `json:"disable_idempotent_replay" envconfig:"BLNK_TRANSACTION_DISABLE_IDEMPOTENT_REPLAY"`
	HashChain               HashChainConfig `json:"hash_chain"`

	// QueuedSaveConcurrency caps how many queued transactions are being saved
	// at once before the API answers. Zero means 100.
	QueuedSaveConcurrency int `json:"queued_save_concurrency" envconfig:"BLNK_TRANSACTION_QUEUED_SAVE_CONCURRENCY"`
	// QueuedSaveBatchSize caps how many queued transactions are saved with
	// one INSERT. Zero means 200; 1 saves each on its own.
	QueuedSaveBatchSize int `json:"queued_save_batch_size" envconfig:"BLNK_TRANSACTION_QUEUED_SAVE_BATCH_SIZE"`
	// QueuedSaveFlushers caps how many of those INSERTs run at once. Zero
	// means 4.
	QueuedSaveFlushers int `json:"queued_save_flushers" envconfig:"BLNK_TRANSACTION_QUEUED_SAVE_FLUSHERS"`
}

// MarshalJSON encodes lock durations with the JSON seconds contract.
func (t TransactionConfig) MarshalJSON() ([]byte, error) {
	type transactionConfigAlias TransactionConfig
	return json.Marshal(&struct {
		transactionConfigAlias
		LockDuration    any `json:"lock_duration"`
		LockWaitTimeout any `json:"lock_wait_timeout"`
	}{
		transactionConfigAlias: transactionConfigAlias(t),
		LockDuration:           marshalJSONSecondsDuration(t.LockDuration),
		LockWaitTimeout:        marshalJSONSecondsDuration(t.LockWaitTimeout),
	})
}

// UnmarshalJSON decodes TransactionConfig while reading lock_duration and
// lock_wait_timeout by JSON representation. Nested hash_chain durations are
// decoded by HashChainConfig.UnmarshalJSON. Fields pre-seeded before decoding
// (such as EnableCoalescing) stay intact when omitted from the JSON input.
func (t *TransactionConfig) UnmarshalJSON(data []byte) error {
	if t == nil {
		return errors.New("TransactionConfig: UnmarshalJSON on nil pointer")
	}
	trimmed := bytes.TrimSpace(data)
	if bytes.Equal(trimmed, []byte("null")) {
		return nil
	}

	type transactionConfigAlias TransactionConfig
	aux := struct {
		*transactionConfigAlias
		LockDuration    json.RawMessage `json:"lock_duration"`
		LockWaitTimeout json.RawMessage `json:"lock_wait_timeout"`
	}{
		transactionConfigAlias: (*transactionConfigAlias)(t),
	}
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}
	if err := applyJSONSecondsDuration(&t.LockDuration, "transaction.lock_duration", aux.LockDuration); err != nil {
		return err
	}
	return applyJSONSecondsDuration(&t.LockWaitTimeout, "transaction.lock_wait_timeout", aux.LockWaitTimeout)
}

type ReconciliationConfig struct {
	DefaultStrategy  string `json:"default_strategy"  envconfig:"BLNK_RECONCILIATION_DEFAULT_STRATEGY"`
	ProgressInterval int    `json:"progress_interval" envconfig:"BLNK_RECONCILIATION_PROGRESS_INTERVAL"`
	MaxRetries       int    `json:"max_retries"       envconfig:"BLNK_RECONCILIATION_MAX_RETRIES"`
	// RetryDelay is documented as integer seconds in blnk.json. See
	// parseJSONSecondsDuration.
	RetryDelay time.Duration `json:"retry_delay" envconfig:"BLNK_RECONCILIATION_RETRY_DELAY"`
}

// MarshalJSON encodes retry_delay with the JSON seconds contract.
func (r ReconciliationConfig) MarshalJSON() ([]byte, error) {
	type reconciliationConfigAlias ReconciliationConfig
	return json.Marshal(&struct {
		reconciliationConfigAlias
		RetryDelay any `json:"retry_delay"`
	}{
		reconciliationConfigAlias: reconciliationConfigAlias(r),
		RetryDelay:                marshalJSONSecondsDuration(r.RetryDelay),
	})
}

// UnmarshalJSON decodes ReconciliationConfig while reading retry_delay by JSON
// representation rather than as nanoseconds.
func (r *ReconciliationConfig) UnmarshalJSON(data []byte) error {
	if r == nil {
		return errors.New("ReconciliationConfig: UnmarshalJSON on nil pointer")
	}
	trimmed := bytes.TrimSpace(data)
	if bytes.Equal(trimmed, []byte("null")) {
		return nil
	}

	type reconciliationConfigAlias ReconciliationConfig
	aux := struct {
		*reconciliationConfigAlias
		RetryDelay json.RawMessage `json:"retry_delay"`
	}{
		reconciliationConfigAlias: (*reconciliationConfigAlias)(r),
	}
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}
	return applyJSONSecondsDuration(&r.RetryDelay, "reconciliation.retry_delay", aux.RetryDelay)
}

type QueueConfig struct {
	TransactionQueue    string `json:"transaction_queue"                  envconfig:"BLNK_QUEUE_TRANSACTION"`
	WebhookQueue        string `json:"webhook_queue"                      envconfig:"BLNK_QUEUE_WEBHOOK"`
	IndexQueue          string `json:"index_queue"                        envconfig:"BLNK_QUEUE_INDEX"`
	InflightExpiryQueue string `json:"inflight_expiry_queue"              envconfig:"BLNK_QUEUE_INFLIGHT_EXPIRY"`
	InflightCommitQueue string `json:"inflight_commit_queue"              envconfig:"BLNK_QUEUE_INFLIGHT_COMMIT"`
	NumberOfQueues      int    `json:"number_of_queues"                   envconfig:"BLNK_QUEUE_NUMBER_OF_QUEUES"`
	EnableHotLane       bool   `json:"enable_hot_lane"                    envconfig:"BLNK_QUEUE_ENABLE_HOT_LANE"`
	HotQueueName        string `json:"hot_queue_name"                     envconfig:"BLNK_QUEUE_HOT_QUEUE_NAME"`
	HotQueueConcurrency int    `json:"hot_queue_concurrency"              envconfig:"BLNK_QUEUE_HOT_QUEUE_CONCURRENCY"`
	// HotPairTTL sets how long a contended balance pair stays routed to the hot
	// lane.
	//
	// JSON contract:
	//   - Integer numbers are interpreted strictly as seconds (e.g. 300 -> 5m,
	//     matching historical blnk.json behavior where 300 was multiplied by
	//     time.Second). Raw nanosecond integers in JSON are not supported and
	//     values exceeding math.MaxInt64/time.Second return an overflow error.
	//   - Strings use Go duration syntax via time.ParseDuration (e.g. "500ms",
	//     "2s", "5m").
	//
	// Environment overrides (BLNK_QUEUE_HOT_PAIR_TTL) use Go duration syntax,
	// and programmatic Go time.Duration values are used verbatim.
	HotPairTTL                      time.Duration `json:"hot_pair_ttl"                       envconfig:"BLNK_QUEUE_HOT_PAIR_TTL"`
	HotPairLockContentionThreshold  int           `json:"hot_pair_lock_contention_threshold" envconfig:"BLNK_QUEUE_HOT_PAIR_LOCK_CONTENTION_THRESHOLD"`
	RejectLockContentionImmediately bool          `json:"reject_lock_contention_immediately" envconfig:"BLNK_QUEUE_REJECT_LOCK_CONTENTION_IMMEDIATELY"`
	InsufficientFundRetries         bool          `json:"insufficient_fund_retries"          envconfig:"BLNK_QUEUE_INSUFFICIENT_FUND_RETRIES"`
	MaxRetryAttempts                int           `json:"max_retry_attempts"                 envconfig:"BLNK_QUEUE_MAX_RETRY_ATTEMPTS"`
	MonitoringPort                  string        `json:"monitoring_port"                    envconfig:"BLNK_QUEUE_MONITORING_PORT"`
	WebhookConcurrency              int           `json:"webhook_concurrency"                envconfig:"BLNK_QUEUE_WEBHOOK_CONCURRENCY"`
	TransactionWorkerConcurrency    int           `json:"transaction_worker_concurrency"     envconfig:"BLNK_QUEUE_TRANSACTION_WORKER_CONCURRENCY"`
	EnableBackpressure              bool          `json:"enable_backpressure"                envconfig:"BLNK_QUEUE_ENABLE_BACKPRESSURE"`
	BackpressureMemoryPercent       float64       `json:"backpressure_memory_percent"        envconfig:"BLNK_QUEUE_BACKPRESSURE_MEMORY_PERCENT"`
	BackpressureMaxPendingTasks     int           `json:"backpressure_max_pending_tasks"     envconfig:"BLNK_QUEUE_BACKPRESSURE_MAX_PENDING_TASKS"`
	BackpressureCheckInterval       time.Duration `json:"backpressure_check_interval"        envconfig:"BLNK_QUEUE_BACKPRESSURE_CHECK_INTERVAL"`
}

const (
	maxJSONDurationSeconds = int64(math.MaxInt64 / time.Second)
	minJSONDurationSeconds = int64(math.MinInt64 / time.Second)
	maxHotPairTTLSeconds   = maxJSONDurationSeconds
	minHotPairTTLSeconds   = minJSONDurationSeconds
)

// parseJSONSecondsDuration decodes one JSON duration field by representation.
// Bare integers are seconds, matching the documented blnk.json contract already
// used for transaction.lock_duration, lock_wait_timeout, and queue.hot_pair_ttl.
// Strings use Go duration syntax via time.ParseDuration, so values such as
// "30m" and "500ms" are accepted. Nanosecond integers are not a JSON form: a
// count of seconds that cannot fit in time.Duration is rejected at startup
// instead of being silently rescaled. Environment overrides keep Go duration
// syntax through envconfig, and programmatic time.Duration values are used
// verbatim. omitted and null leave the field unchanged.
func parseJSONSecondsDuration(field string, raw json.RawMessage) (time.Duration, bool, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return 0, false, nil
	}

	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return 0, false, fmt.Errorf("invalid %s: %w", field, err)
		}
		d, err := time.ParseDuration(s)
		if err != nil {
			return 0, false, fmt.Errorf("invalid %s %q: %w", field, s, err)
		}
		return d, true, nil
	}

	var seconds int64
	if err := json.Unmarshal(trimmed, &seconds); err != nil {
		return 0, false, fmt.Errorf("invalid %s %s: %w", field, string(trimmed), err)
	}
	if seconds > maxJSONDurationSeconds || seconds < minJSONDurationSeconds {
		return 0, false, fmt.Errorf("%s %d seconds overflows time.Duration", field, seconds)
	}
	return time.Duration(seconds) * time.Second, true, nil
}

func applyJSONSecondsDuration(dst *time.Duration, field string, raw json.RawMessage) error {
	d, ok, err := parseJSONSecondsDuration(field, raw)
	if err != nil {
		return err
	}
	if ok {
		*dst = d
	}
	return nil
}

// marshalJSONSecondsDuration encodes a duration with the same JSON contract
// parseJSONSecondsDuration accepts: whole seconds as integers, otherwise a Go
// duration string.
func marshalJSONSecondsDuration(d time.Duration) any {
	if d%time.Second != 0 {
		return d.String()
	}
	return int64(d / time.Second)
}

// MarshalJSON encodes QueueConfig using the same hot_pair_ttl contract accepted
// by UnmarshalJSON: zero and whole-second values encode as integer seconds, and
// sub-second values encode as Go duration strings.
func (q QueueConfig) MarshalJSON() ([]byte, error) {
	type queueConfigAlias QueueConfig
	return json.Marshal(&struct {
		queueConfigAlias
		HotPairTTL any `json:"hot_pair_ttl"`
	}{
		queueConfigAlias: queueConfigAlias(q),
		HotPairTTL:       marshalJSONSecondsDuration(q.HotPairTTL),
	})
}

// UnmarshalJSON decodes QueueConfig while interpreting hot_pair_ttl according
// to its JSON representation: integers are seconds and strings are Go
// durations (time.ParseDuration). Fields pre-seeded on q before decoding (such
// as EnableBackpressure) remain intact when omitted from the JSON input.
func (q *QueueConfig) UnmarshalJSON(data []byte) error {
	if q == nil {
		return errors.New("QueueConfig: UnmarshalJSON on nil pointer")
	}
	trimmed := bytes.TrimSpace(data)
	if bytes.Equal(trimmed, []byte("null")) {
		return nil
	}

	type queueConfigAlias QueueConfig
	aux := struct {
		*queueConfigAlias
		HotPairTTL json.RawMessage `json:"hot_pair_ttl"`
	}{
		queueConfigAlias: (*queueConfigAlias)(q),
	}
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}

	return applyJSONSecondsDuration(&q.HotPairTTL, "queue.hot_pair_ttl", aux.HotPairTTL)
}

type Configuration struct {
	ProjectName             string                        `json:"project_name"              envconfig:"BLNK_PROJECT_NAME"`
	BackupDir               string                        `json:"backup_dir"                envconfig:"BLNK_BACKUP_DIR"`
	AwsAccessKeyId          string                        `json:"aws_access_key_id"         envconfig:"BLNK_AWS_ACCESS_KEY_ID"`
	S3Endpoint              string                        `json:"s3_endpoint"               envconfig:"BLNK_S3_ENDPOINT"`
	AwsSecretAccessKey      string                        `json:"aws_secret_access_key"     envconfig:"BLNK_AWS_SECRET_ACCESS_KEY"`
	S3BucketName            string                        `json:"s3_bucket_name"            envconfig:"BLNK_S3_BUCKET_NAME"`
	S3Region                string                        `json:"s3_region"                 envconfig:"BLNK_S3_REGION"`
	Server                  ServerConfig                  `json:"server"`
	DataSource              DataSourceConfig              `json:"data_source"`
	Redis                   RedisConfig                   `json:"redis"`
	TypeSense               TypeSenseConfig               `json:"typesense"`
	TypeSenseKey            string                        `json:"type_sense_key"            envconfig:"BLNK_TYPESENSE_KEY"`
	TokenizationSecret      string                        `json:"tokenization_secret"       envconfig:"BLNK_TOKENIZATION_SECRET"`
	AccountNumberGeneration AccountNumberGenerationConfig `json:"account_number_generation"`
	Notification            Notification                  `json:"notification"`
	RateLimit               RateLimitConfig               `json:"rate_limit"`
	EnableTelemetry         bool                          `json:"enable_telemetry"          envconfig:"BLNK_ENABLE_TELEMETRY"`
	EnableObservability     bool                          `json:"enable_observability"      envconfig:"BLNK_ENABLE_OBSERVABILITY"`
	MonitoringDSN           string                        `json:"monitoring_dsn"            envconfig:"BLNK_MONITORING_DSN"`
	Transaction             TransactionConfig             `json:"transaction"`
	Reconciliation          ReconciliationConfig          `json:"reconciliation"`
	Queue                   QueueConfig                   `json:"queue"`
}

// HashChainConfig controls the background hash-chainer that seals transaction
// history into a tamper-evident chain. It lives under transaction config and is
// enabled by default; set enabled to false (or BLNK_TRANSACTION_HASHCHAIN_ENABLED=false)
// to turn it off. Chaining is safe to run on every instance: instances take
// turns on a database lock, so a transaction is sealed exactly once.
type HashChainConfig struct {
	Enabled bool `json:"enabled"        envconfig:"BLNK_TRANSACTION_HASHCHAIN_ENABLED"`
	// PollInterval and TrailingDelay are documented as integer seconds in
	// blnk.json. See parseJSONSecondsDuration.
	PollInterval  time.Duration `json:"poll_interval"  envconfig:"BLNK_TRANSACTION_HASHCHAIN_POLL_INTERVAL"`
	BatchSize     int           `json:"batch_size"     envconfig:"BLNK_TRANSACTION_HASHCHAIN_BATCH_SIZE"`
	TrailingDelay time.Duration `json:"trailing_delay" envconfig:"BLNK_TRANSACTION_HASHCHAIN_TRAILING_DELAY"`
}

// MarshalJSON encodes hash-chain durations with the JSON seconds contract.
func (h HashChainConfig) MarshalJSON() ([]byte, error) {
	type hashChainConfigAlias HashChainConfig
	return json.Marshal(&struct {
		hashChainConfigAlias
		PollInterval  any `json:"poll_interval"`
		TrailingDelay any `json:"trailing_delay"`
	}{
		hashChainConfigAlias: hashChainConfigAlias(h),
		PollInterval:         marshalJSONSecondsDuration(h.PollInterval),
		TrailingDelay:        marshalJSONSecondsDuration(h.TrailingDelay),
	})
}

// UnmarshalJSON decodes HashChainConfig while reading poll_interval and
// trailing_delay by JSON representation. Enabled stays intact when omitted so
// the loader can seed the default-on value before the file is read.
func (h *HashChainConfig) UnmarshalJSON(data []byte) error {
	if h == nil {
		return errors.New("HashChainConfig: UnmarshalJSON on nil pointer")
	}
	trimmed := bytes.TrimSpace(data)
	if bytes.Equal(trimmed, []byte("null")) {
		return nil
	}

	type hashChainConfigAlias HashChainConfig
	aux := struct {
		*hashChainConfigAlias
		PollInterval  json.RawMessage `json:"poll_interval"`
		TrailingDelay json.RawMessage `json:"trailing_delay"`
	}{
		hashChainConfigAlias: (*hashChainConfigAlias)(h),
	}
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}
	if err := applyJSONSecondsDuration(&h.PollInterval, "transaction.hash_chain.poll_interval", aux.PollInterval); err != nil {
		return err
	}
	return applyJSONSecondsDuration(&h.TrailingDelay, "transaction.hash_chain.trailing_delay", aux.TrailingDelay)
}

func (cnf *Configuration) RemoteMonitoringDSN() string {
	if strings.TrimSpace(cnf.MonitoringDSN) != "" {
		return cnf.MonitoringDSN
	}
	return ""
}

// newConfigurationWithDefaults returns the empty configuration that the JSON
// file and the environment are layered on top of. Settings that are on unless
// switched off are seeded here, because a plain bool cannot tell "not set" from
// "set to false" once the file has been read.
func newConfigurationWithDefaults() Configuration {
	var cnf Configuration
	cnf.Transaction.HashChain.Enabled = true
	// Coalescing is on by default. It is seeded here, before the file and the
	// environment are read, so an explicit false from either is honoured.
	cnf.Transaction.EnableCoalescing = defaultTransaction.EnableCoalescing
	// Queue backpressure is on by default and seeded here so an explicit false
	// from either the file or the environment is honoured.
	cnf.Queue.EnableBackpressure = defaultQueue.EnableBackpressure
	return cnf
}

func loadConfigFromFile(file string) error {
	cnf := newConfigurationWithDefaults()
	_, err := os.Stat(file)
	if err == nil {
		f, err := os.Open(file)
		if err != nil {
			return err
		}
		defer func() { _ = f.Close() }()

		err = json.NewDecoder(f).Decode(&cnf)
		if err != nil {
			return err
		}

	} else if errors.Is(err, os.ErrNotExist) {
		logrus.Info("config json not passed, will use env variables")
	}

	// override config from environment variables
	err = envconfig.Process("blnk", &cnf)
	if err != nil {
		return err
	}

	err = cnf.validateAndAddDefaults()
	if err != nil {
		return err
	}

	ConfigStore.Store(&cnf)
	return err
}

func InitConfig(configFile string) error {
	logger()
	return loadConfigFromFile(configFile)
}

func Fetch() (*Configuration, error) {
	config := ConfigStore.Load()
	c, ok := config.(*Configuration)
	if !ok {
		return nil, errors.New("config not loaded from file. Create a json file called blnk.json with your config ")
	}
	return c, nil
}

func (cnf *Configuration) validateAndAddDefaults() error {
	if err := cnf.validateRequiredFields(); err != nil {
		return err
	}

	cnf.setDefaultValues()
	cnf.trimWhitespace()
	cnf.setupRateLimiting()

	// Loading config must stay possible for migrate and other commands that
	// do not serve the ledger API. blnk start calls RequireAPIAuthentication.
	if !cnf.Server.Secure {
		logrus.Warn(
			"SECURITY: server.secure is false — API authentication is DISABLED. Do not use this configuration in production.",
		)
	}

	// Validate tokenization secret length (AES-256 requires 32 bytes)
	if len(cnf.TokenizationSecret) > 0 && len(cnf.TokenizationSecret) != 32 {
		logrus.Warn("tokenization secret should be 32 bytes for AES-256 encryption")
	}

	return nil
}

// RequireAPIAuthentication refuses to listen when authentication is disabled,
// unless BLNK_ALLOW_INSECURE is set, and when secure mode has no master key.
// Commands that only load config, such as migrate, do not call this.
func (cnf *Configuration) RequireAPIAuthentication() error {
	cnf.Server.SecretKey = strings.TrimSpace(cnf.Server.SecretKey)
	if cnf.Server.Secure {
		if cnf.Server.SecretKey == "" {
			return errors.New("server.secret_key is required when server.secure is true")
		}
		return nil
	}

	if insecureModeAllowed() {
		return nil
	}

	return errors.New("server.secure is false — API authentication is DISABLED. Set server.secure to true and server.secret_key, or set BLNK_ALLOW_INSECURE=true for a private development instance")
}

func insecureModeAllowed() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("BLNK_ALLOW_INSECURE"))) {
	case "1", "true", "yes":
		return true
	default:
		return false
	}
}

func (cnf *Configuration) validateRequiredFields() error {
	if cnf.DataSource.Dns == "" {
		return errors.New("data source DNS is required")
	}

	if cnf.Redis.Dns == "" {
		return errors.New("redis DNS is required")
	}

	return nil
}

func (cnf *Configuration) setDefaultValues() {
	// Project defaults
	if cnf.ProjectName == "" {
		cnf.ProjectName = "Blnk Server"
		logrus.Warn("project name is empty, setting default name")
	}

	// Server defaults
	if cnf.Server.Port == "" {
		cnf.Server.Port = DEFAULT_PORT
		logrus.WithField("port", DEFAULT_PORT).Warn("port not specified in config, setting default")
	}

	if cnf.Server.MaxUploadSizeMB <= 0 {
		cnf.Server.MaxUploadSizeMB = DEFAULT_MAX_UPLOAD_SIZE_MB
	}

	if cnf.Server.MaxRequestBodySizeMB <= 0 {
		cnf.Server.MaxRequestBodySizeMB = DEFAULT_MAX_REQUEST_BODY_SIZE_MB
	}

	if cnf.Server.UploadURLTimeoutSec <= 0 {
		cnf.Server.UploadURLTimeoutSec = DEFAULT_UPLOAD_URL_TIMEOUT_SEC
	}

	if cnf.TypeSenseKey == "" {
		cnf.TypeSenseKey = DEFAULT_TYPESENSE_KEY
	}

	// Set module defaults
	cnf.setRedisDefaults()
	cnf.setDatabaseDefaults()
	cnf.setTransactionDefaults()
	cnf.setReconciliationDefaults()
	cnf.setTypeSenseDefaults()
	cnf.setQueueDefaults()
	cnf.setHashChainDefaults()

	if cnf.EnableTelemetry {
		logrus.Info("telemetry enabled")
	} else {
		logrus.Info("telemetry disabled")
	}

	if cnf.EnableObservability {
		logrus.Info("observability enabled")
	} else {
		logrus.Info("observability disabled")
	}
}

func (cnf *Configuration) setHashChainDefaults() {
	// Enabled is seeded to true before the file and environment are read (see
	// newConfigurationWithDefaults), so only the tuning values need defaults here.
	if cnf.Transaction.HashChain.PollInterval <= 0 {
		cnf.Transaction.HashChain.PollInterval = 5 * time.Second
	}
	if cnf.Transaction.HashChain.BatchSize <= 0 {
		cnf.Transaction.HashChain.BatchSize = 1000
	}
	if cnf.Transaction.HashChain.TrailingDelay <= 0 {
		cnf.Transaction.HashChain.TrailingDelay = 30 * time.Second
	}
}

func (cnf *Configuration) setTransactionDefaults() {
	if cnf.Transaction.BatchSize == 0 {
		cnf.Transaction.BatchSize = defaultTransaction.BatchSize
	}
	if cnf.Transaction.MaxQueueSize == 0 {
		cnf.Transaction.MaxQueueSize = defaultTransaction.MaxQueueSize
	}
	if cnf.Transaction.MaxWorkers == 0 {
		cnf.Transaction.MaxWorkers = defaultTransaction.MaxWorkers
	}
	if cnf.Transaction.LockDuration <= 0 {
		cnf.Transaction.LockDuration = defaultTransaction.LockDuration
	}
	if cnf.Transaction.LockWaitTimeout <= 0 {
		cnf.Transaction.LockWaitTimeout = defaultTransaction.LockWaitTimeout
	}
	if cnf.Transaction.IndexQueuePrefix == "" {
		cnf.Transaction.IndexQueuePrefix = defaultTransaction.IndexQueuePrefix
	}
	if cnf.Transaction.EnableCoalescing && cnf.Transaction.BatchSize < 2 {
		logrus.WithField("batch_size", cnf.Transaction.BatchSize).Warn(
			"transaction coalescing is enabled but batch_size is below 2, so queued transactions will not be coalesced; " +
				"set BLNK_TRANSACTION_BATCH_SIZE to 2 or more, or set BLNK_TRANSACTION_ENABLE_COALESCING=false to turn it off explicitly")
	}
}

func (cnf *Configuration) setReconciliationDefaults() {
	if cnf.Reconciliation.DefaultStrategy == "" {
		cnf.Reconciliation.DefaultStrategy = defaultReconciliation.DefaultStrategy
	}
	if cnf.Reconciliation.ProgressInterval == 0 {
		cnf.Reconciliation.ProgressInterval = defaultReconciliation.ProgressInterval
	}
	if cnf.Reconciliation.MaxRetries == 0 {
		cnf.Reconciliation.MaxRetries = defaultReconciliation.MaxRetries
	}
	if cnf.Reconciliation.RetryDelay == 0 {
		cnf.Reconciliation.RetryDelay = defaultReconciliation.RetryDelay
	}
}

func (cnf *Configuration) setTypeSenseDefaults() {
	if cnf.TypeSense.BackpressureRetryInterval <= 0 {
		cnf.TypeSense.BackpressureRetryInterval = defaultTypeSense.BackpressureRetryInterval
	}
}

func (cnf *Configuration) setQueueDefaults() {
	if cnf.Queue.TransactionQueue == "" {
		cnf.Queue.TransactionQueue = defaultQueue.TransactionQueue
	}
	if cnf.Queue.WebhookQueue == "" {
		cnf.Queue.WebhookQueue = defaultQueue.WebhookQueue
	}
	if cnf.Queue.IndexQueue == "" {
		cnf.Queue.IndexQueue = defaultQueue.IndexQueue
	}
	if cnf.Queue.InflightExpiryQueue == "" {
		cnf.Queue.InflightExpiryQueue = defaultQueue.InflightExpiryQueue
	}
	if cnf.Queue.InflightCommitQueue == "" {
		cnf.Queue.InflightCommitQueue = defaultQueue.InflightCommitQueue
	}
	if cnf.Queue.NumberOfQueues == 0 {
		cnf.Queue.NumberOfQueues = defaultQueue.NumberOfQueues
	}
	if cnf.Queue.HotQueueName == "" {
		cnf.Queue.HotQueueName = defaultQueue.HotQueueName
	}
	if cnf.Queue.HotQueueConcurrency == 0 {
		cnf.Queue.HotQueueConcurrency = defaultQueue.HotQueueConcurrency
	}
	if cnf.Queue.HotPairTTL <= 0 {
		cnf.Queue.HotPairTTL = defaultQueue.HotPairTTL
	}
	if cnf.Queue.HotPairLockContentionThreshold == 0 {
		cnf.Queue.HotPairLockContentionThreshold = defaultQueue.HotPairLockContentionThreshold
	}
	if cnf.Queue.MaxRetryAttempts == 0 {
		cnf.Queue.MaxRetryAttempts = defaultQueue.MaxRetryAttempts
	}
	if cnf.Queue.MonitoringPort == "" {
		cnf.Queue.MonitoringPort = defaultQueue.MonitoringPort
	}
	if cnf.Queue.WebhookConcurrency == 0 {
		cnf.Queue.WebhookConcurrency = defaultQueue.WebhookConcurrency
	}
	if cnf.Queue.TransactionWorkerConcurrency == 0 {
		cnf.Queue.TransactionWorkerConcurrency = defaultQueue.TransactionWorkerConcurrency
	}
	if cnf.Queue.BackpressureMemoryPercent == 0 {
		cnf.Queue.BackpressureMemoryPercent = defaultQueue.BackpressureMemoryPercent
	}
	if cnf.Queue.BackpressureCheckInterval == 0 {
		cnf.Queue.BackpressureCheckInterval = defaultQueue.BackpressureCheckInterval
	}
}

func (cnf *Configuration) setRedisDefaults() {
	if cnf.Redis.PoolSize == 0 {
		cnf.Redis.PoolSize = defaultRedis.PoolSize
	}
	if cnf.Redis.MinIdleConns == 0 {
		cnf.Redis.MinIdleConns = defaultRedis.MinIdleConns
	}
	if cnf.Redis.ConnMaxIdleTime == 0 {
		cnf.Redis.ConnMaxIdleTime = defaultRedis.ConnMaxIdleTime
	}
}

func (cnf *Configuration) setDatabaseDefaults() {
	if cnf.DataSource.MaxOpenConns == 0 {
		cnf.DataSource.MaxOpenConns = defaultDatabase.MaxOpenConns
	}
	if cnf.DataSource.MaxIdleConns == 0 {
		cnf.DataSource.MaxIdleConns = defaultDatabase.MaxIdleConns
	}
	if cnf.DataSource.ConnMaxLifetime == 0 {
		cnf.DataSource.ConnMaxLifetime = defaultDatabase.ConnMaxLifetime
	}
	if cnf.DataSource.ConnMaxIdleTime == 0 {
		cnf.DataSource.ConnMaxIdleTime = defaultDatabase.ConnMaxIdleTime
	}
}

func (cnf *Configuration) trimWhitespace() {
	cnf.ProjectName = strings.TrimSpace(cnf.ProjectName)
	cnf.Server.Port = strings.TrimSpace(cnf.Server.Port)
	cnf.Server.SecretKey = strings.TrimSpace(cnf.Server.SecretKey)
	cnf.DataSource.Dns = strings.TrimSpace(cnf.DataSource.Dns)
	cnf.Redis.Dns = strings.TrimSpace(cnf.Redis.Dns)
}

// UploadDomainWhitelistHosts returns the parsed, trimmed, de-duplicated, lowercase
// list of exact hostnames permitted as targets for URL-based reconciliation
// uploads. Entries may be supplied as bare hostnames ("example.com") or full
// URLs ("https://example.com/path"); the hostname is extracted either way.
// An empty/unset whitelist yields an empty slice, which the upload handler
// treats as deny-by-default.
func (cnf *Configuration) UploadDomainWhitelistHosts() []string {
	raw := strings.TrimSpace(cnf.Server.UploadDomainWhitelist)
	if raw == "" {
		return nil
	}

	seen := make(map[string]struct{})
	hosts := make([]string, 0, 4)
	for _, entry := range strings.Split(raw, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		// Tolerate entries supplied as full URLs by extracting the hostname.
		var host string
		if strings.Contains(entry, "://") {
			if u, err := url.Parse(entry); err == nil {
				host = u.Hostname()
			}
		} else {
			host = entry
		}
		host = strings.ToLower(strings.TrimSpace(host))
		if host == "" {
			continue
		}
		if _, ok := seen[host]; ok {
			continue
		}
		seen[host] = struct{}{}
		hosts = append(hosts, host)
	}
	return hosts
}

func (cnf *Configuration) setupRateLimiting() {

	if cnf.RateLimit.RequestsPerSecond == nil && cnf.RateLimit.Burst == nil {
		defaultRPS := 5000000.0
		defaultBurst := 10000000

		cnf.RateLimit.RequestsPerSecond = &defaultRPS
		cnf.RateLimit.Burst = &defaultBurst

		logrus.WithFields(logrus.Fields{
			"rps":   defaultRPS,
			"burst": defaultBurst,
		}).Info("rate limiting not configured, using defaults")
	}

	if cnf.RateLimit.RequestsPerSecond != nil && cnf.RateLimit.Burst == nil {
		defaultBurst := 2 * int(*cnf.RateLimit.RequestsPerSecond)
		cnf.RateLimit.Burst = &defaultBurst
		logrus.WithField("burst", defaultBurst).Warn("rate limit burst not specified, setting default")
	}
	if cnf.RateLimit.RequestsPerSecond == nil && cnf.RateLimit.Burst != nil {
		defaultRPS := float64(*cnf.RateLimit.Burst) / 2
		cnf.RateLimit.RequestsPerSecond = &defaultRPS
		logrus.WithField("rps", defaultRPS).Warn("rate limit RPS not specified, setting default")
	}
	if cnf.RateLimit.CleanupIntervalSec == nil {
		defaultCleanup := DEFAULT_CLEANUP_SEC
		cnf.RateLimit.CleanupIntervalSec = &defaultCleanup
		logrus.WithField("cleanup_interval_sec", defaultCleanup).
			Warn("rate limit cleanup interval not specified, setting default")
	}
}

// MockConfig sets a mock configuration for testing purposes.
func MockConfig(mockConfig *Configuration) {
	err := mockConfig.validateAndAddDefaults()
	if err != nil {
		logrus.WithError(err).Error("error setting mock config")
		return
	}
	ConfigStore.Store(mockConfig)
}

func logger() {
	// Configure logrus defaults
	logrus.SetFormatter(&logrus.TextFormatter{
		FullTimestamp: true,
	})
}
