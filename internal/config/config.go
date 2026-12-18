package config

import (
	"errors"
	"fmt"
	"math"
	"net/url"
	"path"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/rislanov/vllm-priority-gateway/internal/coordination"
)

type LookupFunc func(string) (string, bool)

type HeaderPolicy struct {
	Timeout                        time.Duration
	Retries                        int
	InheritTimeout, InheritRetries bool
}

type Config struct {
	Streaming, NonStreaming           HeaderPolicy
	EmergencyTokenization             coordination.TokenizationPolicy
	AdmissionEstimateTimeout          time.Duration
	AdmissionEstimateMaxResponseBytes int64
	Tokenization                      coordination.TokenizationPolicy
	postgresSettingsExplicit          bool
	ListenAddress                     string
	DatabaseDriver                    string
	DatabasePath                      string
	DatabaseURL                       string
	DatabaseMigrationURL              string
	DatabaseListenURL                 string
	VerifySchema                      bool
	PostgresConfigMaxConns            int
	PostgresAnalyticsMaxConns         int
	PostgresCoordinationMaxConns      int
	ConfigPollInterval                time.Duration
	CoordinationTimeout               time.Duration
	CoordinationResetOnStart          bool
	CoordinationStartupWaitTimeout    time.Duration
	LeaseTTL                          time.Duration
	LeaseRenewInterval                time.Duration
	CoordinationCompletionBacklog     int
	EmergencyCriticalMaxInflight      int
	EmergencyHighMaxInflight          int
	AdminBasePath                     string
	AdminUsername                     string
	AdminPassword                     string
	APIKeyHMACSecret                  []byte
	HealthInterval                    time.Duration
	HealthTimeout                     time.Duration
	MetricsInterval                   time.Duration
	MetricsTimeout                    time.Duration
	MetricsStaleAfter                 time.Duration
	UnhealthyAfter                    int
	RecoveryAfter                     int
	CircuitFailureThreshold           int
	CircuitFailureWindow              time.Duration
	CircuitOpenCooldown               time.Duration
	CircuitHalfOpenMaxProbes          int
	QueueSoftLimit                    float64
	KVSoftLimit                       float64
	KVHardLimit                       float64
	EWMAWindow                        time.Duration
	BusyThreshold                     float64
	SaturatedThreshold                float64
	EmergencyThreshold                float64
	BusyRecoveryThreshold             float64
	SaturatedRecoveryThreshold        float64
	EmergencyRecoveryThreshold        float64
	OverloadEnterWindow               time.Duration
	OverloadRecoveryWindow            time.Duration
	RequestBodyLimit                  int64
	RetryAfter                        time.Duration
	RoutingPressureEpsilon            float64
	SessionAffinityMaxPressure        float64
	DialTimeout                       time.Duration
	TLSHandshakeTimeout               time.Duration
	ResponseHeaderTimeout             time.Duration
	ResponseHeaderTimeoutRetries      int
	ShutdownGracePeriod               time.Duration
	AnalyticsRetention                time.Duration
}

// LoadMigrationURL deliberately does not load server credentials or fall back
// to the runtime pool, which may use transaction pooling.
func LoadMigrationURL(lookup LookupFunc) (string, error) {
	if driver := stringValue(lookup, "LLMGW_DATABASE_DRIVER", "postgres"); !strings.EqualFold(strings.TrimSpace(driver), "postgres") {
		return "", errors.New("migrate requires PostgreSQL")
	}
	raw := stringValue(lookup, "LLMGW_DATABASE_MIGRATION_URL", "")
	if !validPostgresURL(raw) {
		return "", errors.New("migrate requires a valid LLMGW_DATABASE_MIGRATION_URL")
	}
	return raw, nil
}

func validPostgresURL(raw string) bool {
	parsed, err := url.Parse(raw)
	return err == nil && (parsed.Scheme == "postgres" || parsed.Scheme == "postgresql") && parsed.Host != ""
}

func Load(lookup LookupFunc) (Config, error) {
	cfg := defaultConfig()
	if err := cfg.loadTokenization(lookup); err != nil {
		return Config{}, err
	}

	if err := cfg.loadRequestSize(lookup); err != nil {
		return Config{}, err
	}

	cfg.ListenAddress = stringValue(lookup, "LLMGW_LISTEN_ADDRESS", cfg.ListenAddress)
	cfg.DatabasePath = stringValue(lookup, "LLMGW_DATABASE_PATH", cfg.DatabasePath)
	cfg.AdminBasePath = stringValue(lookup, "LLMGW_ADMIN_BASE_PATH", "/admin")
	cfg.AdminUsername = stringValue(lookup, "LLMGW_ADMIN_USERNAME", "")
	cfg.AdminPassword = stringValue(lookup, "LLMGW_ADMIN_PASSWORD", "")
	cfg.APIKeyHMACSecret = []byte(stringValue(lookup, "LLMGW_API_KEY_HMAC_SECRET", ""))

	if err := cfg.loadCoordination(lookup); err != nil {
		return Config{}, err
	}
	if cfg.DatabaseDriver == "postgres" {
		cfg.AnalyticsRetention = 720 * time.Hour
	}
	if err := cfg.loadHealth(lookup); err != nil {
		return Config{}, err
	}
	if err := cfg.loadCircuit(lookup); err != nil {
		return Config{}, err
	}
	if err := cfg.loadPressure(lookup); err != nil {
		return Config{}, err
	}
	if err := cfg.loadRequestPolicy(lookup); err != nil {
		return Config{}, err
	}
	if err := cfg.loadTransport(lookup); err != nil {
		return Config{}, err
	}

	if err := cfg.validate(); err != nil {
		return Config{}, err
	}
	if cfg.DatabaseDriver == "postgres" && cfg.DatabaseMigrationURL == "" {
		cfg.DatabaseMigrationURL = cfg.DatabaseURL
	}
	return cfg, nil
}

func defaultConfig() Config {
	return Config{
		AdmissionEstimateTimeout:          2 * time.Second,
		AdmissionEstimateMaxResponseBytes: 8 << 20,
		Tokenization:                      coordination.DefaultTokenizationPolicy(),
		ListenAddress:                     ":8080",
		DatabaseDriver:                    "sqlite",
		DatabasePath:                      "./data/llmgw.db",
		PostgresConfigMaxConns:            4,
		PostgresAnalyticsMaxConns:         4,
		PostgresCoordinationMaxConns:      16,
		ConfigPollInterval:                5 * time.Second,
		CoordinationTimeout:               500 * time.Millisecond,
		CoordinationStartupWaitTimeout:    3 * time.Minute,
		LeaseTTL:                          90 * time.Second,
		LeaseRenewInterval:                30 * time.Second,
		CoordinationCompletionBacklog:     4096,
		EmergencyCriticalMaxInflight:      4,
		EmergencyHighMaxInflight:          2,
		HealthInterval:                    2 * time.Second,
		HealthTimeout:                     time.Second,
		MetricsInterval:                   time.Second,
		MetricsTimeout:                    time.Second,
		MetricsStaleAfter:                 5 * time.Second,
		UnhealthyAfter:                    3,
		RecoveryAfter:                     2,
		CircuitFailureThreshold:           5,
		CircuitFailureWindow:              30 * time.Second,
		CircuitOpenCooldown:               15 * time.Second,
		CircuitHalfOpenMaxProbes:          1,
		QueueSoftLimit:                    2,
		KVSoftLimit:                       .80,
		KVHardLimit:                       .95,
		EWMAWindow:                        4 * time.Second,
		BusyThreshold:                     .70,
		SaturatedThreshold:                1.00,
		EmergencyThreshold:                1.40,
		BusyRecoveryThreshold:             .55,
		SaturatedRecoveryThreshold:        .85,
		EmergencyRecoveryThreshold:        1.20,
		OverloadEnterWindow:               3 * time.Second,
		OverloadRecoveryWindow:            10 * time.Second,
		RequestBodyLimit:                  16 << 20,
		RetryAfter:                        2 * time.Second,
		RoutingPressureEpsilon:            .02,
		SessionAffinityMaxPressure:        1.00,
		DialTimeout:                       3 * time.Second,
		TLSHandshakeTimeout:               3 * time.Second,
		ResponseHeaderTimeout:             30 * time.Second,
		ResponseHeaderTimeoutRetries:      1,
		ShutdownGracePeriod:               30 * time.Second,
		AnalyticsRetention:                2160 * time.Hour,
	}
}

func (c *Config) loadHealth(lookup LookupFunc) error {
	var err error
	if c.HealthInterval, err = durationValue(lookup, "LLMGW_HEALTH_INTERVAL", c.HealthInterval); err != nil {
		return err
	}
	if c.HealthTimeout, err = durationValue(lookup, "LLMGW_HEALTH_TIMEOUT", c.HealthTimeout); err != nil {
		return err
	}
	if c.MetricsInterval, err = durationValue(lookup, "LLMGW_METRICS_INTERVAL", c.MetricsInterval); err != nil {
		return err
	}
	if c.MetricsTimeout, err = durationValue(lookup, "LLMGW_METRICS_TIMEOUT", c.MetricsTimeout); err != nil {
		return err
	}
	if c.MetricsStaleAfter, err = durationValue(lookup, "LLMGW_METRICS_STALE_AFTER", c.MetricsStaleAfter); err != nil {
		return err
	}
	if c.UnhealthyAfter, err = intValue(lookup, "LLMGW_UNHEALTHY_AFTER", c.UnhealthyAfter); err != nil {
		return err
	}
	if c.RecoveryAfter, err = intValue(lookup, "LLMGW_RECOVERY_AFTER", c.RecoveryAfter); err != nil {
		return err
	}
	return nil
}

func (c *Config) loadCircuit(lookup LookupFunc) error {
	var err error
	if c.CircuitFailureThreshold, err = intValue(lookup, "LLMGW_CIRCUIT_FAILURE_THRESHOLD", c.CircuitFailureThreshold); err != nil {
		return err
	}
	if c.CircuitFailureWindow, err = durationValue(lookup, "LLMGW_CIRCUIT_FAILURE_WINDOW", c.CircuitFailureWindow); err != nil {
		return err
	}
	if c.CircuitOpenCooldown, err = durationValue(lookup, "LLMGW_CIRCUIT_OPEN_COOLDOWN", c.CircuitOpenCooldown); err != nil {
		return err
	}
	if c.CircuitHalfOpenMaxProbes, err = intValue(lookup, "LLMGW_CIRCUIT_HALF_OPEN_MAX_PROBES", c.CircuitHalfOpenMaxProbes); err != nil {
		return err
	}
	return nil
}

func (c *Config) loadPressure(lookup LookupFunc) error {
	var err error
	if c.QueueSoftLimit, err = floatValue(lookup, "LLMGW_QUEUE_SOFT_LIMIT", c.QueueSoftLimit); err != nil {
		return err
	}
	if c.KVSoftLimit, err = floatValue(lookup, "LLMGW_KV_SOFT_LIMIT", c.KVSoftLimit); err != nil {
		return err
	}
	if c.KVHardLimit, err = floatValue(lookup, "LLMGW_KV_HARD_LIMIT", c.KVHardLimit); err != nil {
		return err
	}
	if c.EWMAWindow, err = durationValue(lookup, "LLMGW_EWMA_WINDOW", c.EWMAWindow); err != nil {
		return err
	}
	if c.BusyThreshold, err = floatValue(lookup, "LLMGW_BUSY_THRESHOLD", c.BusyThreshold); err != nil {
		return err
	}
	if c.SaturatedThreshold, err = floatValue(lookup, "LLMGW_SATURATED_THRESHOLD", c.SaturatedThreshold); err != nil {
		return err
	}
	if c.EmergencyThreshold, err = floatValue(lookup, "LLMGW_EMERGENCY_THRESHOLD", c.EmergencyThreshold); err != nil {
		return err
	}
	if c.BusyRecoveryThreshold, err = floatValue(lookup, "LLMGW_BUSY_RECOVERY_THRESHOLD", c.BusyRecoveryThreshold); err != nil {
		return err
	}
	if c.SaturatedRecoveryThreshold, err = floatValue(lookup, "LLMGW_SATURATED_RECOVERY_THRESHOLD", c.SaturatedRecoveryThreshold); err != nil {
		return err
	}
	if c.EmergencyRecoveryThreshold, err = floatValue(lookup, "LLMGW_EMERGENCY_RECOVERY_THRESHOLD", c.EmergencyRecoveryThreshold); err != nil {
		return err
	}
	if c.OverloadEnterWindow, err = durationValue(lookup, "LLMGW_OVERLOAD_ENTER_WINDOW", c.OverloadEnterWindow); err != nil {
		return err
	}
	if c.OverloadRecoveryWindow, err = durationValue(lookup, "LLMGW_OVERLOAD_RECOVERY_WINDOW", c.OverloadRecoveryWindow); err != nil {
		return err
	}
	return nil
}

func (c *Config) loadRequestPolicy(lookup LookupFunc) error {
	var err error
	if c.RequestBodyLimit, err = int64Value(lookup, "LLMGW_REQUEST_BODY_LIMIT", c.RequestBodyLimit); err != nil {
		return err
	}
	if c.RetryAfter, err = durationValue(lookup, "LLMGW_RETRY_AFTER", c.RetryAfter); err != nil {
		return err
	}
	if c.RoutingPressureEpsilon, err = floatValue(lookup, "LLMGW_ROUTING_PRESSURE_EPSILON", c.RoutingPressureEpsilon); err != nil {
		return err
	}
	if c.SessionAffinityMaxPressure, err = floatValue(lookup, "LLMGW_SESSION_AFFINITY_MAX_PRESSURE", c.SessionAffinityMaxPressure); err != nil {
		return err
	}
	return nil
}

func (c *Config) loadTransport(lookup LookupFunc) error {
	var err error
	if c.DialTimeout, err = durationValue(lookup, "LLMGW_DIAL_TIMEOUT", c.DialTimeout); err != nil {
		return err
	}
	if c.TLSHandshakeTimeout, err = durationValue(lookup, "LLMGW_TLS_HANDSHAKE_TIMEOUT", c.TLSHandshakeTimeout); err != nil {
		return err
	}
	if c.ResponseHeaderTimeout, err = durationValue(lookup, "LLMGW_RESPONSE_HEADER_TIMEOUT", c.ResponseHeaderTimeout); err != nil {
		return err
	}
	if c.ResponseHeaderTimeoutRetries, err = intValue(lookup, "LLMGW_RESPONSE_HEADER_TIMEOUT_RETRIES", c.ResponseHeaderTimeoutRetries); err != nil {
		return err
	}
	if c.ResponseHeaderTimeoutRetries < 0 || c.ResponseHeaderTimeoutRetries > 8 {
		return errors.New("LLMGW_RESPONSE_HEADER_TIMEOUT_RETRIES must be between 0 and 8")
	}
	if c.Streaming, err = c.headerPolicy(lookup, "STREAMING", 30*time.Second, 1); err != nil {
		return err
	}
	if c.NonStreaming, err = c.headerPolicy(lookup, "NON_STREAMING", 5*time.Minute, 0); err != nil {
		return err
	}
	if c.ShutdownGracePeriod, err = durationValue(lookup, "LLMGW_SHUTDOWN_GRACE_PERIOD", c.ShutdownGracePeriod); err != nil {
		return err
	}
	if c.AnalyticsRetention, err = durationValue(lookup, "LLMGW_ANALYTICS_RETENTION", c.AnalyticsRetention); err != nil {
		return err
	}
	return nil
}

// Use the same canonical, unescaped path for browser URLs and the CSRF cookie.
var adminBasePathPattern = regexp.MustCompile(`^(/[A-Za-z0-9._~-]+)*/admin$`)

func (c Config) validate() error {
	if !adminBasePathPattern.MatchString(c.AdminBasePath) || path.Clean(c.AdminBasePath) != c.AdminBasePath {
		return errors.New("LLMGW_ADMIN_BASE_PATH must be a canonical absolute path ending in /admin with only unreserved URL characters in each segment")
	}
	if strings.TrimSpace(c.AdminUsername) == "" {
		return errors.New("LLMGW_ADMIN_USERNAME is required")
	}
	if len(c.AdminPassword) < 16 {
		return errors.New("LLMGW_ADMIN_PASSWORD must contain at least 16 bytes")
	}
	if len(c.APIKeyHMACSecret) < 32 {
		return errors.New("LLMGW_API_KEY_HMAC_SECRET must contain at least 32 bytes")
	}
	if strings.TrimSpace(c.ListenAddress) == "" {
		return errors.New("listen address is required")
	}
	if err := c.validateDatabaseProfile(); err != nil {
		return err
	}
	for name, value := range map[string]time.Duration{
		"health interval": c.HealthInterval, "health timeout": c.HealthTimeout,
		"metrics interval": c.MetricsInterval, "metrics timeout": c.MetricsTimeout,
		"metrics stale after": c.MetricsStaleAfter, "EWMA window": c.EWMAWindow,
		"circuit failure window": c.CircuitFailureWindow, "circuit open cooldown": c.CircuitOpenCooldown,
		"overload enter window": c.OverloadEnterWindow, "overload recovery window": c.OverloadRecoveryWindow,
		"retry after": c.RetryAfter, "dial timeout": c.DialTimeout,
		"TLS handshake timeout": c.TLSHandshakeTimeout, "response header timeout": c.ResponseHeaderTimeout,
		"shutdown grace period": c.ShutdownGracePeriod,
		"config poll interval":  c.ConfigPollInterval, "coordination timeout": c.CoordinationTimeout,
		"lease TTL": c.LeaseTTL, "lease renewal interval": c.LeaseRenewInterval,
	} {
		if value <= 0 {
			return fmt.Errorf("%s must be positive", name)
		}
	}
	if c.CoordinationStartupWaitTimeout < 0 {
		return errors.New("LLMGW_COORDINATION_STARTUP_WAIT_TIMEOUT must be non-negative")
	}
	if c.UnhealthyAfter <= 0 || c.RecoveryAfter <= 0 {
		return errors.New("health transition counts must be positive")
	}
	if c.AnalyticsRetention < 0 {
		return errors.New("analytics retention must be non-negative")
	}
	if c.CircuitFailureThreshold <= 0 || c.CircuitHalfOpenMaxProbes <= 0 {
		return errors.New("circuit breaker counts must be positive")
	}
	if c.CircuitFailureWindow > 24*time.Hour-5*time.Minute {
		return errors.New("circuit failure window must not exceed 23h55m")
	}
	if c.LeaseRenewInterval > c.LeaseTTL/3 {
		return errors.New("lease renewal interval must not exceed one third of lease TTL")
	}
	if c.PostgresConfigMaxConns <= 0 || c.PostgresAnalyticsMaxConns <= 0 || c.PostgresCoordinationMaxConns <= 0 {
		return errors.New("PostgreSQL pool limits must be positive")
	}
	if c.CoordinationCompletionBacklog <= 0 || c.EmergencyCriticalMaxInflight < 0 || c.EmergencyHighMaxInflight < 0 {
		return errors.New("coordination backlog must be positive and emergency limits non-negative")
	}
	if !finitePositive(c.QueueSoftLimit) {
		return errors.New("queue soft limit must be positive")
	}
	if math.IsNaN(c.KVSoftLimit) || math.IsInf(c.KVSoftLimit, 0) ||
		math.IsNaN(c.KVHardLimit) || math.IsInf(c.KVHardLimit, 0) ||
		c.KVSoftLimit < 0 || c.KVHardLimit > 1 || c.KVSoftLimit >= c.KVHardLimit {
		return errors.New("KV limits must satisfy 0 <= soft < hard <= 1")
	}
	for _, threshold := range []float64{
		c.BusyRecoveryThreshold,
		c.BusyThreshold,
		c.SaturatedRecoveryThreshold,
		c.SaturatedThreshold,
		c.EmergencyRecoveryThreshold,
		c.EmergencyThreshold,
	} {
		if !finitePositive(threshold) {
			return errors.New("pool thresholds and recovery thresholds must be finite and positive")
		}
	}
	if !(c.BusyRecoveryThreshold < c.BusyThreshold && c.BusyThreshold < c.SaturatedRecoveryThreshold && c.SaturatedRecoveryThreshold < c.SaturatedThreshold && c.SaturatedThreshold < c.EmergencyRecoveryThreshold && c.EmergencyRecoveryThreshold < c.EmergencyThreshold) {
		return errors.New("pool thresholds and recovery thresholds are out of order")
	}
	if c.RequestBodyLimit < 1024 {
		return errors.New("request body limit must be at least 1024 bytes")
	}
	if c.RoutingPressureEpsilon < 0 || math.IsNaN(c.RoutingPressureEpsilon) || math.IsInf(c.RoutingPressureEpsilon, 0) {
		return errors.New("routing pressure epsilon must be finite and non-negative")
	}
	if !finitePositive(c.SessionAffinityMaxPressure) {
		return errors.New("session affinity max pressure must be finite and positive")
	}
	return nil
}

func stringValue(lookup LookupFunc, key, fallback string) string {
	if value, ok := lookup(key); ok {
		return value
	}
	return fallback
}

func durationValue(lookup LookupFunc, key string, fallback time.Duration) (time.Duration, error) {
	value, ok := lookup(key)
	if !ok {
		return fallback, nil
	}
	parsed, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("parse %s: %w", key, err)
	}
	return parsed, nil
}

func intValue(lookup LookupFunc, key string, fallback int) (int, error) {
	value, ok := lookup(key)
	if !ok {
		return fallback, nil
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		return 0, fmt.Errorf("parse %s: %w", key, err)
	}
	return parsed, nil
}

func int64Value(lookup LookupFunc, key string, fallback int64) (int64, error) {
	value, ok := lookup(key)
	if !ok {
		return fallback, nil
	}
	parsed, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse %s: %w", key, err)
	}
	return parsed, nil
}

func floatValue(lookup LookupFunc, key string, fallback float64) (float64, error) {
	value, ok := lookup(key)
	if !ok {
		return fallback, nil
	}
	parsed, err := strconv.ParseFloat(value, 64)
	if err != nil {
		return 0, fmt.Errorf("parse %s: %w", key, err)
	}
	return parsed, nil
}

func finitePositive(value float64) bool {
	return value > 0 && !math.IsNaN(value) && !math.IsInf(value, 0)
}

func (c *Config) loadCoordination(lookup LookupFunc) error {
	if raw, exists := lookup("LLMGW_COORDINATION_RESET_ON_START"); exists {
		var err error
		c.CoordinationResetOnStart, err = strconv.ParseBool(strings.TrimSpace(raw))
		if err != nil {
			return fmt.Errorf("parse LLMGW_COORDINATION_RESET_ON_START: %w", err)
		}
	}
	for _, key := range []string{"LLMGW_DATABASE_URL", "LLMGW_DATABASE_MIGRATION_URL", "LLMGW_DATABASE_LISTEN_URL", "LLMGW_POSTGRES_CONFIG_MAX_CONNS", "LLMGW_POSTGRES_ANALYTICS_MAX_CONNS", "LLMGW_POSTGRES_COORDINATION_MAX_CONNS", "LLMGW_CONFIG_POLL_INTERVAL", "LLMGW_COORDINATION_TIMEOUT"} {
		if _, exists := lookup(key); exists {
			c.postgresSettingsExplicit = true
		}
	}
	c.DatabaseDriver = strings.ToLower(strings.TrimSpace(stringValue(lookup, "LLMGW_DATABASE_DRIVER", c.DatabaseDriver)))
	c.DatabaseURL = stringValue(lookup, "LLMGW_DATABASE_URL", "")
	c.DatabaseMigrationURL = stringValue(lookup, "LLMGW_DATABASE_MIGRATION_URL", "")
	c.DatabaseListenURL = stringValue(lookup, "LLMGW_DATABASE_LISTEN_URL", "")

	var err error
	if c.PostgresConfigMaxConns, err = intValue(lookup, "LLMGW_POSTGRES_CONFIG_MAX_CONNS", c.PostgresConfigMaxConns); err != nil {
		return err
	}
	if c.PostgresAnalyticsMaxConns, err = intValue(lookup, "LLMGW_POSTGRES_ANALYTICS_MAX_CONNS", c.PostgresAnalyticsMaxConns); err != nil {
		return err
	}
	if c.PostgresCoordinationMaxConns, err = intValue(lookup, "LLMGW_POSTGRES_COORDINATION_MAX_CONNS", c.PostgresCoordinationMaxConns); err != nil {
		return err
	}
	if c.ConfigPollInterval, err = durationValue(lookup, "LLMGW_CONFIG_POLL_INTERVAL", c.ConfigPollInterval); err != nil {
		return err
	}
	if c.CoordinationTimeout, err = durationValue(lookup, "LLMGW_COORDINATION_TIMEOUT", c.CoordinationTimeout); err != nil {
		return err
	}
	if c.CoordinationStartupWaitTimeout, err = durationValue(lookup, "LLMGW_COORDINATION_STARTUP_WAIT_TIMEOUT", c.CoordinationStartupWaitTimeout); err != nil {
		return err
	}
	if c.LeaseTTL, err = durationValue(lookup, "LLMGW_LEASE_TTL", c.LeaseTTL); err != nil {
		return err
	}
	if c.LeaseRenewInterval, err = durationValue(lookup, "LLMGW_LEASE_RENEW_INTERVAL", c.LeaseRenewInterval); err != nil {
		return err
	}
	if c.CoordinationCompletionBacklog, err = intValue(lookup, "LLMGW_COORDINATION_COMPLETION_BACKLOG", c.CoordinationCompletionBacklog); err != nil {
		return err
	}
	if c.EmergencyCriticalMaxInflight, err = intValue(lookup, "LLMGW_COORDINATION_EMERGENCY_CRITICAL_MAX_INFLIGHT", c.EmergencyCriticalMaxInflight); err != nil {
		return err
	}
	if c.EmergencyHighMaxInflight, err = intValue(lookup, "LLMGW_COORDINATION_EMERGENCY_HIGH_MAX_INFLIGHT", c.EmergencyHighMaxInflight); err != nil {
		return err
	}
	return nil
}
func (c Config) validateDatabaseProfile() error {
	switch c.DatabaseDriver {
	case "sqlite":
		if c.CoordinationResetOnStart {
			return errors.New("LLMGW_COORDINATION_RESET_ON_START requires LLMGW_DATABASE_DRIVER=postgres")
		}
		if strings.TrimSpace(c.DatabasePath) == "" {
			return errors.New("LLMGW_DATABASE_PATH is required for sqlite")
		}
		if c.postgresSettingsExplicit {
			return errors.New("PostgreSQL-only settings require LLMGW_DATABASE_DRIVER=postgres")
		}
		for _, key := range []string{"LLMGW_DATABASE_URL", "LLMGW_DATABASE_MIGRATION_URL"} {
			value := map[string]string{"LLMGW_DATABASE_URL": c.DatabaseURL, "LLMGW_DATABASE_MIGRATION_URL": c.DatabaseMigrationURL}[key]
			if strings.TrimSpace(value) != "" {
				return fmt.Errorf("%s is valid only for postgres", key)
			}
		}
	case "postgres":
		if strings.TrimSpace(c.DatabaseURL) == "" {
			return errors.New("LLMGW_DATABASE_URL is required for postgres")
		}
		for _, raw := range []string{c.DatabaseURL, c.DatabaseMigrationURL, c.DatabaseListenURL} {
			if raw == "" {
				continue
			}
			if !validPostgresURL(raw) {
				return errors.New("invalid PostgreSQL connection URL")
			}
		}
		runtimeURL, _ := url.Parse(c.DatabaseURL)
		if mode := runtimeURL.Query().Get("default_query_exec_mode"); mode != "" && mode != "exec" {
			return errors.New("PostgreSQL runtime URL requires default_query_exec_mode=exec")
		}
	default:
		return fmt.Errorf("unsupported LLMGW_DATABASE_DRIVER %q", c.DatabaseDriver)
	}
	return nil
}

func (c Config) headerPolicy(lookup LookupFunc, mode string, timeout time.Duration, retries int) (HeaderPolicy, error) {
	const global = "LLMGW_RESPONSE_HEADER_TIMEOUT"
	key := "LLMGW_" + mode + "_RESPONSE_HEADER_TIMEOUT"
	_, hasTimeout := lookup(global)
	_, hasRetries := lookup(global + "_RETRIES")
	_, overrideTimeout := lookup(key)
	_, overrideRetries := lookup(key + "_RETRIES")
	if hasTimeout {
		timeout = c.ResponseHeaderTimeout
	}
	if hasRetries {
		retries = c.ResponseHeaderTimeoutRetries
	}
	timeout, err := durationValue(lookup, key, timeout)
	if err != nil {
		return HeaderPolicy{}, err
	}
	if timeout <= 0 {
		return HeaderPolicy{}, fmt.Errorf("%s must be positive", key)
	}
	retries, err = intValue(lookup, key+"_RETRIES", retries)
	if err != nil {
		return HeaderPolicy{}, err
	}
	if retries < 0 || retries > 8 {
		return HeaderPolicy{}, fmt.Errorf("%s_RETRIES must be between 0 and 8", key)
	}
	return HeaderPolicy{Timeout: timeout, Retries: retries, InheritTimeout: hasTimeout && !overrideTimeout, InheritRetries: hasRetries && !overrideRetries}, nil
}
