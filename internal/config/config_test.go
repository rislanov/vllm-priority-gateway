package config_test

import (
	"strings"
	"testing"
	"time"

	"github.com/rislanov/vllm-priority-gateway/internal/config"
)

func validEnvironment() map[string]string {
	return map[string]string{
		"LLMGW_ADMIN_USERNAME":      "admin",
		"LLMGW_ADMIN_PASSWORD":      "correct horse battery staple",
		"LLMGW_API_KEY_HMAC_SECRET": strings.Repeat("s", 32),
	}
}

func lookup(values map[string]string) func(string) (string, bool) {
	return func(key string) (string, bool) {
		value, ok := values[key]
		return value, ok
	}
}

func TestLoadUsesMVPDefaults(t *testing.T) {
	cfg, err := config.Load(lookup(validEnvironment()))
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	if cfg.ListenAddress != ":8080" {
		t.Fatalf("ListenAddress = %q", cfg.ListenAddress)
	}
	if cfg.DatabasePath != "./data/llmgw.db" {
		t.Fatalf("DatabasePath = %q", cfg.DatabasePath)
	}
	if cfg.DatabaseDriver != "sqlite" || cfg.LeaseTTL != 90*time.Second || cfg.LeaseRenewInterval != 30*time.Second {
		t.Fatalf("coordination defaults = %+v", cfg)
	}
	if cfg.HealthInterval != 2*time.Second || cfg.MetricsInterval != time.Second {
		t.Fatalf("poll intervals = %s/%s", cfg.HealthInterval, cfg.MetricsInterval)
	}
	if cfg.MetricsStaleAfter != 5*time.Second || cfg.EWMAWindow != 4*time.Second {
		t.Fatalf("stale/window = %s/%s", cfg.MetricsStaleAfter, cfg.EWMAWindow)
	}
	if cfg.QueueSoftLimit != 2 || cfg.KVSoftLimit != 0.80 || cfg.KVHardLimit != 0.95 {
		t.Fatalf("pressure defaults = %+v", cfg)
	}
	if cfg.RequestBodyLimit != 16<<20 || cfg.RetryAfter != 2*time.Second {
		t.Fatalf("HTTP defaults = %+v", cfg)
	}
	if cfg.SessionAffinityMaxPressure != 1 {
		t.Fatalf("SessionAffinityMaxPressure = %v, want 1", cfg.SessionAffinityMaxPressure)
	}
	if cfg.AnalyticsRetention != 2160*time.Hour {
		t.Fatalf("AnalyticsRetention = %s, want 2160h", cfg.AnalyticsRetention)
	}
	if cfg.CircuitFailureThreshold != 5 || cfg.CircuitFailureWindow != 30*time.Second || cfg.CircuitOpenCooldown != 15*time.Second || cfg.CircuitHalfOpenMaxProbes != 1 {
		t.Fatalf("circuit defaults = %+v", cfg)
	}
}

func TestLoadAcceptsCompletePostgresProfile(t *testing.T) {
	env := validEnvironment()
	env["LLMGW_DATABASE_DRIVER"] = "postgres"
	env["LLMGW_DATABASE_URL"] = "postgres://gateway:secret@db.example/llmgw?sslmode=verify-full"
	env["LLMGW_DATABASE_MIGRATION_URL"] = "postgres://migrator:secret@primary.example/llmgw?sslmode=verify-full"
	cfg, err := config.Load(lookup(env))
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.DatabaseDriver != "postgres" || cfg.PostgresConfigMaxConns != 4 || cfg.PostgresAnalyticsMaxConns != 4 || cfg.PostgresCoordinationMaxConns != 16 {
		t.Fatalf("PostgreSQL profile = %+v", cfg)
	}
	if cfg.AnalyticsRetention != 720*time.Hour {
		t.Fatalf("PostgreSQL analytics retention = %s, want 720h", cfg.AnalyticsRetention)
	}
}

func TestLoadAllowsMigrationURLToUseSessionQueryMode(t *testing.T) {
	env := validEnvironment()
	env["LLMGW_DATABASE_DRIVER"] = "postgres"
	env["LLMGW_DATABASE_URL"] = "postgres://gateway:secret@db.example/llmgw?default_query_exec_mode=exec"
	env["LLMGW_DATABASE_MIGRATION_URL"] = "postgres://migrator:secret@primary.example/llmgw?default_query_exec_mode=cache_statement"
	if _, err := config.Load(lookup(env)); err != nil {
		t.Fatalf("Load() rejected direct migration query mode: %v", err)
	}
}

func TestLoadRejectsIncompleteOrMixedDatabaseProfiles(t *testing.T) {
	tests := []map[string]string{
		{"LLMGW_DATABASE_DRIVER": "postgres"},
		{"LLMGW_DATABASE_DRIVER": "sqlite", "LLMGW_DATABASE_URL": "postgres://db/llmgw"},
		{"LLMGW_DATABASE_DRIVER": "sqlite", "LLMGW_POSTGRES_CONFIG_MAX_CONNS": "8"},
		{"LLMGW_DATABASE_DRIVER": "mysql"},
		{"LLMGW_DATABASE_DRIVER": "postgres", "LLMGW_DATABASE_URL": "postgres://db/llmgw?default_query_exec_mode=cache_statement"},
	}
	for _, additions := range tests {
		env := validEnvironment()
		for key, value := range additions {
			env[key] = value
		}
		if _, err := config.Load(lookup(env)); err == nil {
			t.Fatalf("Load() accepted profile environment %+v", additions)
		}
	}
}

func TestLoadRejectsUnsafeCoordinationTiming(t *testing.T) {
	for name, values := range map[string]map[string]string{
		"renew exceeds third":   {"LLMGW_LEASE_TTL": "90s", "LLMGW_LEASE_RENEW_INTERVAL": "31s"},
		"failure retention gap": {"LLMGW_CIRCUIT_FAILURE_WINDOW": "23h56m"},
		"zero timeout":          {"LLMGW_COORDINATION_TIMEOUT": "0s"},
	} {
		t.Run(name, func(t *testing.T) {
			env := validEnvironment()
			for key, value := range values {
				env[key] = value
			}
			if _, err := config.Load(lookup(env)); err == nil {
				t.Fatal("Load() unexpectedly succeeded")
			}
		})
	}
}

func TestLoadAnalyticsRetention(t *testing.T) {
	tests := []struct {
		name    string
		value   string
		want    time.Duration
		wantErr bool
	}{
		{name: "positive custom duration", value: "720h", want: 720 * time.Hour},
		{name: "shorter retention", value: "48h", want: 48 * time.Hour},
		{name: "longer retention", value: "1440h", want: 1440 * time.Hour},
		{name: "disabled at zero", value: "0", want: 0},
		{name: "malformed", value: "ninety days", wantErr: true},
		{name: "negative", value: "-1h", wantErr: true},
	}
	for _, driver := range []string{"sqlite", "postgres"} {
		for _, tt := range tests {
			t.Run(driver+"/"+tt.name, func(t *testing.T) {
				env := validEnvironment()
				env["LLMGW_DATABASE_DRIVER"] = driver
				if driver == "postgres" {
					env["LLMGW_DATABASE_URL"] = "postgres://gateway:secret@db.example/llmgw?sslmode=verify-full"
				}
				env["LLMGW_ANALYTICS_RETENTION"] = tt.value
				cfg, err := config.Load(lookup(env))
				if tt.wantErr {
					if err == nil {
						t.Fatalf("Load() accepted analytics retention %q", tt.value)
					}
					return
				}
				if err != nil {
					t.Fatalf("Load() error = %v", err)
				}
				if cfg.AnalyticsRetention != tt.want {
					t.Fatalf("AnalyticsRetention = %s, want %s", cfg.AnalyticsRetention, tt.want)
				}
			})
		}
	}
}

func TestLoadRejectsMissingOrWeakSecrets(t *testing.T) {
	tests := []struct {
		name string
		edit func(map[string]string)
	}{
		{name: "missing admin username", edit: func(env map[string]string) { delete(env, "LLMGW_ADMIN_USERNAME") }},
		{name: "missing admin password", edit: func(env map[string]string) { delete(env, "LLMGW_ADMIN_PASSWORD") }},
		{name: "short HMAC secret", edit: func(env map[string]string) { env["LLMGW_API_KEY_HMAC_SECRET"] = "short" }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := validEnvironment()
			tt.edit(env)
			if _, err := config.Load(lookup(env)); err == nil {
				t.Fatal("Load() unexpectedly succeeded")
			}
		})
	}
}

func TestLoadRejectsInvalidThresholdOrder(t *testing.T) {
	env := validEnvironment()
	env["LLMGW_KV_SOFT_LIMIT"] = "0.96"
	env["LLMGW_KV_HARD_LIMIT"] = "0.95"
	if _, err := config.Load(lookup(env)); err == nil {
		t.Fatal("Load() unexpectedly accepted KV soft limit above hard limit")
	}
}

func TestLoadRejectsNonFiniteKVThresholds(t *testing.T) {
	for _, value := range []string{"NaN", "+Inf", "-Inf"} {
		for _, variable := range []string{"LLMGW_KV_SOFT_LIMIT", "LLMGW_KV_HARD_LIMIT"} {
			t.Run(variable+"="+value, func(t *testing.T) {
				env := validEnvironment()
				env[variable] = value
				if _, err := config.Load(lookup(env)); err == nil {
					t.Fatal("Load() unexpectedly accepted a non-finite KV threshold")
				}
			})
		}
	}
}

func TestLoadRejectsNonPositiveOrNonFinitePoolThresholds(t *testing.T) {
	validThresholds := map[string]string{
		"LLMGW_BUSY_RECOVERY_THRESHOLD":      "0.1",
		"LLMGW_BUSY_THRESHOLD":               "0.2",
		"LLMGW_SATURATED_RECOVERY_THRESHOLD": "0.3",
		"LLMGW_SATURATED_THRESHOLD":          "0.4",
		"LLMGW_EMERGENCY_RECOVERY_THRESHOLD": "0.5",
		"LLMGW_EMERGENCY_THRESHOLD":          "0.6",
	}

	t.Run("valid ordered thresholds", func(t *testing.T) {
		env := validEnvironment()
		for variable, value := range validThresholds {
			env[variable] = value
		}
		if _, err := config.Load(lookup(env)); err != nil {
			t.Fatalf("Load() rejected valid ordered pool thresholds: %v", err)
		}
	})

	for variable := range validThresholds {
		for _, value := range []string{"0", "-0.1", "NaN", "+Inf", "-Inf"} {
			t.Run(variable+"="+value, func(t *testing.T) {
				env := validEnvironment()
				for validVariable, validValue := range validThresholds {
					env[validVariable] = validValue
				}
				env[variable] = value

				_, err := config.Load(lookup(env))
				if err == nil {
					t.Fatalf("Load() accepted %s=%q", variable, value)
				}
				if got, want := err.Error(), "pool thresholds and recovery thresholds must be finite and positive"; got != want {
					t.Fatalf("Load() error = %q, want %q", got, want)
				}
			})
		}
	}
}

func TestLoadPreservesPoolThresholdOrderingError(t *testing.T) {
	env := validEnvironment()
	env["LLMGW_BUSY_RECOVERY_THRESHOLD"] = "0.2"
	env["LLMGW_BUSY_THRESHOLD"] = "0.1"

	_, err := config.Load(lookup(env))
	if err == nil {
		t.Fatal("Load() accepted out-of-order pool thresholds")
	}
	if got, want := err.Error(), "pool thresholds and recovery thresholds are out of order"; got != want {
		t.Fatalf("Load() error = %q, want %q", got, want)
	}
}

func TestLoadAppliesEnvironmentOverrides(t *testing.T) {
	env := validEnvironment()
	env["LLMGW_LISTEN_ADDRESS"] = "127.0.0.1:9090"
	env["LLMGW_HEALTH_INTERVAL"] = "750ms"
	env["LLMGW_REQUEST_BODY_LIMIT"] = "2097152"
	env["LLMGW_SESSION_AFFINITY_MAX_PRESSURE"] = "0.85"
	env["LLMGW_CIRCUIT_FAILURE_THRESHOLD"] = "7"
	env["LLMGW_CIRCUIT_FAILURE_WINDOW"] = "45s"
	env["LLMGW_CIRCUIT_OPEN_COOLDOWN"] = "20s"
	env["LLMGW_CIRCUIT_HALF_OPEN_MAX_PROBES"] = "2"

	cfg, err := config.Load(lookup(env))
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.ListenAddress != "127.0.0.1:9090" || cfg.HealthInterval != 750*time.Millisecond || cfg.RequestBodyLimit != 2<<20 || cfg.SessionAffinityMaxPressure != .85 {
		t.Fatalf("overrides not applied: %+v", cfg)
	}
	if cfg.CircuitFailureThreshold != 7 || cfg.CircuitFailureWindow != 45*time.Second || cfg.CircuitOpenCooldown != 20*time.Second || cfg.CircuitHalfOpenMaxProbes != 2 {
		t.Fatalf("circuit overrides not applied: %+v", cfg)
	}
}

func TestLoadRejectsInvalidCircuitBreakerSettings(t *testing.T) {
	tests := []struct {
		name     string
		variable string
		value    string
	}{
		{name: "zero failure threshold", variable: "LLMGW_CIRCUIT_FAILURE_THRESHOLD", value: "0"},
		{name: "negative failure threshold", variable: "LLMGW_CIRCUIT_FAILURE_THRESHOLD", value: "-1"},
		{name: "zero failure window", variable: "LLMGW_CIRCUIT_FAILURE_WINDOW", value: "0s"},
		{name: "negative failure window", variable: "LLMGW_CIRCUIT_FAILURE_WINDOW", value: "-1s"},
		{name: "zero open cooldown", variable: "LLMGW_CIRCUIT_OPEN_COOLDOWN", value: "0s"},
		{name: "negative open cooldown", variable: "LLMGW_CIRCUIT_OPEN_COOLDOWN", value: "-1s"},
		{name: "zero half-open max probes", variable: "LLMGW_CIRCUIT_HALF_OPEN_MAX_PROBES", value: "0"},
		{name: "negative half-open max probes", variable: "LLMGW_CIRCUIT_HALF_OPEN_MAX_PROBES", value: "-1"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := validEnvironment()
			env[tt.variable] = tt.value
			if _, err := config.Load(lookup(env)); err == nil {
				t.Fatalf("Load() accepted %s=%q", tt.variable, tt.value)
			}
		})
	}
}

func TestLoadRejectsInvalidSessionAffinityMaxPressure(t *testing.T) {
	for _, value := range []string{"0", "-0.1", "NaN", "+Inf"} {
		t.Run(value, func(t *testing.T) {
			env := validEnvironment()
			env["LLMGW_SESSION_AFFINITY_MAX_PRESSURE"] = value
			if _, err := config.Load(lookup(env)); err == nil {
				t.Fatalf("Load() accepted session affinity max pressure %q", value)
			}
		})
	}
}

func TestResponseHeaderTimeoutRetries(t *testing.T) {
	const key = "LLMGW_RESPONSE_HEADER_TIMEOUT_RETRIES"
	for _, tc := range []struct {
		value string
		want  int
	}{
		{"unset", 1}, {"0", 0}, {"3", 3}, {"8", 8}, {"-1", -1}, {"9", -1}, {"", -1}, {"1.5", -1},
	} {
		t.Run(tc.value, func(t *testing.T) {
			env := validEnvironment()
			if tc.value != "unset" {
				env[key] = tc.value
			}
			cfg, err := config.Load(lookup(env))
			if tc.want < 0 {
				if err == nil || !strings.Contains(err.Error(), key) {
					t.Fatalf("error = %v", err)
				}
				return
			}
			if err != nil || cfg.ResponseHeaderTimeoutRetries != tc.want {
				t.Fatalf("retries = %d, error = %v", cfg.ResponseHeaderTimeoutRetries, err)
			}
		})
	}
}

func TestHeaderPolicyMatrix(t *testing.T) {
	const g = "LLMGW_RESPONSE_HEADER_TIMEOUT"
	const s = "LLMGW_STREAMING_RESPONSE_HEADER_TIMEOUT"
	const n = "LLMGW_NON_STREAMING_RESPONSE_HEADER_TIMEOUT"
	const r = "_RETRIES"
	for _, tc := range []struct {
		values map[string]string
		st, nt time.Duration
		sr, nr int
	}{
		{nil, 30 * time.Second, 5 * time.Minute, 1, 0},
		{map[string]string{g: "45s"}, 45 * time.Second, 45 * time.Second, 1, 0},
		{map[string]string{g + r: "0"}, 30 * time.Second, 5 * time.Minute, 0, 0},
		{map[string]string{g: "30s", g + r: "1"}, 30 * time.Second, 30 * time.Second, 1, 1},
		{map[string]string{g: "1m", g + r: "8", s + r: "0", n: "7m"}, time.Minute, 7 * time.Minute, 0, 8},
		{map[string]string{s: "2s", n + r: "8"}, 2 * time.Second, 5 * time.Minute, 1, 8},
	} {
		env := validEnvironment()
		for k, v := range tc.values {
			env[k] = v
		}
		c, err := config.Load(lookup(env))
		if err != nil || c.Streaming.Timeout != tc.st || c.NonStreaming.Timeout != tc.nt || c.Streaming.Retries != tc.sr || c.NonStreaming.Retries != tc.nr {
			t.Fatalf("%v: %+v %+v %v", tc.values, c.Streaming, c.NonStreaming, err)
		}
	}
	for _, key := range []string{g, s, n} {
		for suffix, invalid := range map[string][]string{"": {"", "bad", "0s", "-1s"}, r: {"", "1.2", "-1", "9"}} {
			for _, v := range invalid {
				env := validEnvironment()
				env[s], env[n], env[s+r], env[n+r] = "1s", "1s", "0", "0"
				env[key+suffix] = v
				if _, err := config.Load(lookup(env)); err == nil {
					t.Errorf("accepted %s=%q", key+suffix, v)
				}
			}
		}
	}
}

func TestAdminBasePath(t *testing.T) {
	const key = "LLMGW_ADMIN_BASE_PATH"
	cfg, err := config.Load(lookup(validEnvironment()))
	if err != nil || cfg.AdminBasePath != "/admin" {
		t.Fatalf("default admin base path = %q, err = %v", cfg.AdminBasePath, err)
	}
	env := validEnvironment()
	for _, path := range []string{"/admin", "/gateway/admin", "/api/my-gateway/admin", "/v1.0/~Test_2/admin"} {
		env[key] = path
		cfg, err := config.Load(lookup(env))
		if err != nil || cfg.AdminBasePath != path {
			t.Errorf("path %q: got %q, err = %v", path, cfg.AdminBasePath, err)
		}
	}
	for _, path := range []string{
		"", "/", "admin", "/gateway", "/gatewayadmin", "/x/Admin", " /admin", "/admin\t", "/é/admin", "/admin/", "https://example.org/admin", "//evil/admin",
		"/api//admin", "/./admin", "/../admin", "/a/../admin", "/%2e%2e/admin", "/%2f/admin",
		"/a\\b/admin", "/a?b/admin", "/a#b/admin", "/a;b/admin", "/a b/admin", "/a\r\n/admin",
	} {
		env[key] = path
		if _, err := config.Load(lookup(env)); err == nil || !strings.Contains(err.Error(), key) {
			t.Errorf("path %q: expected %s error, got %v", path, key, err)
		}
	}
}

func TestPostgresSocketAndListenURLs(t *testing.T) {
	const socket = "postgres://operator@:5432/llmgw?host=/var/run/postgresql"
	env := validEnvironment()
	env["LLMGW_DATABASE_DRIVER"] = "postgres"
	env["LLMGW_DATABASE_URL"] = socket
	env["LLMGW_DATABASE_MIGRATION_URL"] = socket
	env["LLMGW_DATABASE_LISTEN_URL"] = socket
	cfg, err := config.Load(lookup(env))
	if err != nil || cfg.DatabaseListenURL != socket {
		t.Fatalf("socket URL rejected: %v", err)
	}
	if got, err := config.LoadMigrationURL(lookup(env)); err != nil || got != socket {
		t.Fatalf("migration socket URL rejected: %v", err)
	}
	env["LLMGW_DATABASE_LISTEN_URL"] = "not-a-url"
	if _, err := config.Load(lookup(env)); err == nil {
		t.Fatal("invalid LISTEN URL accepted")
	}
	sqlite := validEnvironment()
	sqlite["LLMGW_DATABASE_LISTEN_URL"] = socket
	if _, err := config.Load(lookup(sqlite)); err == nil {
		t.Fatal("SQLite accepted a PostgreSQL LISTEN URL")
	}
}
