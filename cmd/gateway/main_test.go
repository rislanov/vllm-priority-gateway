package main

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/net/html"

	"github.com/rislanov/vllm-priority-gateway/internal/analytics"
	"github.com/rislanov/vllm-priority-gateway/internal/apikey"
	"github.com/rislanov/vllm-priority-gateway/internal/config"
	"github.com/rislanov/vllm-priority-gateway/internal/domain"
	"github.com/rislanov/vllm-priority-gateway/internal/fakevllm"
	"github.com/rislanov/vllm-priority-gateway/internal/gateway"
	"github.com/rislanov/vllm-priority-gateway/internal/httpapi"
	"github.com/rislanov/vllm-priority-gateway/internal/monitor"
	"github.com/rislanov/vllm-priority-gateway/internal/observability"
	"github.com/rislanov/vllm-priority-gateway/internal/registry"
	"github.com/rislanov/vllm-priority-gateway/internal/store"
	"github.com/rislanov/vllm-priority-gateway/internal/web"
)

func TestGatewayHealthcheckRequiresHTTP200(t *testing.T) {
	t.Run("healthy", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
			writer.WriteHeader(http.StatusOK)
		}))
		defer server.Close()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := checkGatewayHealth(ctx, server.URL); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("unhealthy", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
			http.Error(writer, "not ready", http.StatusServiceUnavailable)
		}))
		defer server.Close()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		err := checkGatewayHealth(ctx, server.URL)
		if err == nil || !strings.Contains(err.Error(), "HTTP 503") {
			t.Fatalf("healthcheck error = %v, want HTTP 503", err)
		}
	})
}

func TestGatewayHealthEndpointUsesConfiguredListener(t *testing.T) {
	for _, test := range []struct{ address, want string }{
		{"", "http://127.0.0.1:8080/healthz"},
		{":9090", "http://127.0.0.1:9090/healthz"},
		{"0.0.0.0:9090", "http://127.0.0.1:9090/healthz"},
		{"127.0.0.1:9090", "http://127.0.0.1:9090/healthz"},
		{"[::]:9090", "http://127.0.0.1:9090/healthz"},
		{"[::1]:9090", "http://[::1]:9090/healthz"},
		{"localhost:9090", "http://localhost:9090/healthz"},
	} {
		t.Run(test.address, func(t *testing.T) {
			got, err := gatewayHealthEndpoint(test.address)
			if err != nil || got != test.want {
				t.Fatalf("gatewayHealthEndpoint(%q) = %q, %v; want %q", test.address, got, err, test.want)
			}
		})
	}
	if _, err := gatewayHealthEndpoint("missing-port"); err == nil {
		t.Fatal("invalid listener address was accepted")
	}
}

func TestProjectedKeyUsageUpdatesRegistryAfterDurableWrite(t *testing.T) {
	destination := &keyUsageStoreStub{}
	projection := &keyUsageRegistryStub{}
	usedAt := time.Unix(1_700_000_000, 0).UTC()
	writer := projectedKeyUsageStore{destination: destination, projection: projection}
	if err := writer.TouchKeyLastUsed(context.Background(), 7, usedAt); err != nil {
		t.Fatal(err)
	}
	if destination.keyID != 7 || !destination.usedAt.Equal(usedAt) || projection.keyID != 7 || !projection.usedAt.Equal(usedAt) {
		t.Fatalf("destination=%+v projection=%+v", destination, projection)
	}
}

func TestCloseRecorderStoreDefersStoreCloseUntilRecorderDone(t *testing.T) {
	recorder := &lifecycleRecorderStub{done: make(chan struct{}), closeErr: context.DeadlineExceeded}
	store := &closeTrackingStore{closed: make(chan struct{})}
	if err := closeRecorderStore(context.Background(), recorder, store); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("closeRecorderStore() error = %v", err)
	}
	select {
	case <-store.closed:
		t.Fatal("store closed while recorder worker could still access it")
	default:
	}
	close(recorder.done)
	select {
	case <-store.closed:
	case <-time.After(time.Second):
		t.Fatal("store did not close after recorder worker completed")
	}
}

func TestGatewayApplicationCloseReturnsStoredOutcomeWithoutRepeatingCleanup(t *testing.T) {
	ctx := context.Background()
	database, err := store.Open(ctx, filepath.Join(t.TempDir(), "gateway.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	requestRecorder := analytics.NewRecorder(database, 0, nil, nil)
	_, release, reserved := requestRecorder.ReserveResponseComplete(ctx, "held-open")
	if !reserved {
		t.Fatal("reserve recorder lifecycle")
	}
	apiKeyUsage := newAPIKeyUsageRecorder(ctx, &keyUsageStoreStub{})
	manager := monitor.NewManager(ctx, monitor.Options{})
	application := &gatewayApplication{
		database: database, requestRecorder: requestRecorder, apiKeyUsage: apiKeyUsage,
		manager: manager, transport: &http.Transport{},
	}
	t.Cleanup(func() {
		release()
		select {
		case <-requestRecorder.Done():
		case <-time.After(time.Second):
			t.Fatal("request recorder did not stop")
		}
		_ = database.Close()
		manager.Shutdown()
		apiKeyUsage.Close()
	})

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	first := application.Close(canceled)
	if !errors.Is(first, context.Canceled) {
		t.Fatalf("first Close() error = %v, want context cancellation", first)
	}

	secondCtx, secondCancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer secondCancel()
	second := application.Close(secondCtx)
	if second != first {
		t.Fatalf("second Close() error = %v, want exact stored outcome %v", second, first)
	}
}

func TestGatewayShutdownSharesDeadlineAcrossHTTPAndApplicationCleanup(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	grace := time.Minute
	fixedDeadline := time.Now().Add(time.Hour)
	var factoryCalls, cancelCalls int
	var expire context.CancelFunc
	budget := &shutdownBudget{
		grace: grace,
		newContext: func(gotGrace time.Duration) (context.Context, context.CancelFunc) {
			factoryCalls++
			if gotGrace != grace {
				t.Fatalf("shutdown grace = %v, want %v", gotGrace, grace)
			}
			ctx, cancel := context.WithDeadline(context.Background(), fixedDeadline)
			expire = cancel
			return ctx, func() {
				cancelCalls++
				cancel()
			}
		},
	}
	server := &shutdownServerStub{stopped: make(chan struct{})}
	var httpShutdownCtx, applicationCloseCtx context.Context
	server.shutdown = func(ctx context.Context) error {
		httpShutdownCtx = ctx
		expire()
		return ctx.Err()
	}
	runCtx, stopRun := context.WithCancel(context.Background())
	stopRun()

	err = runGatewayLifecycle(
		budget,
		func(ctx context.Context) error {
			applicationCloseCtx = ctx
			return nil
		},
		func(shared *shutdownBudget) error {
			return serveGatewayWithServer(runCtx, listener, server, shared, io.Discard)
		},
	)
	if err == nil || !strings.Contains(err.Error(), "graceful HTTP shutdown") {
		t.Fatalf("runGatewayLifecycle() error = %v, want graceful HTTP shutdown", err)
	}
	if factoryCalls != 1 {
		t.Fatalf("shutdown context factory calls = %d, want 1", factoryCalls)
	}
	if httpShutdownCtx != applicationCloseCtx {
		t.Fatal("application cleanup received a different shutdown context")
	}
	deadline, ok := applicationCloseCtx.Deadline()
	if !ok || !deadline.Equal(fixedDeadline) {
		t.Fatalf("application cleanup deadline = %v, %v, want %v", deadline, ok, fixedDeadline)
	}
	if !errors.Is(applicationCloseCtx.Err(), context.Canceled) {
		t.Fatalf("application cleanup context error = %v, want consumed shutdown budget", applicationCloseCtx.Err())
	}
	if cancelCalls != 1 {
		t.Fatalf("shutdown context cancel calls = %d, want 1", cancelCalls)
	}
}

func TestGatewayShutdownStartsCleanupBudgetAfterEarlyServeError(t *testing.T) {
	serveErr := errors.New("serve failed before shutdown")
	var factoryCalls, cancelCalls int
	budget := &shutdownBudget{
		grace: time.Minute,
		newContext: func(time.Duration) (context.Context, context.CancelFunc) {
			factoryCalls++
			ctx, cancel := context.WithCancel(context.Background())
			return ctx, func() {
				cancelCalls++
				cancel()
			}
		},
	}

	err := runGatewayLifecycle(
		budget,
		func(ctx context.Context) error {
			if factoryCalls != 1 {
				t.Fatalf("shutdown context factory calls before cleanup = %d, want 1", factoryCalls)
			}
			if err := ctx.Err(); err != nil {
				t.Fatalf("fresh cleanup context error = %v", err)
			}
			return nil
		},
		func(*shutdownBudget) error {
			if factoryCalls != 0 {
				t.Fatalf("shutdown budget started before early serve error: %d calls", factoryCalls)
			}
			return serveErr
		},
	)
	if !errors.Is(err, serveErr) {
		t.Fatalf("runGatewayLifecycle() error = %v, want %v", err, serveErr)
	}
	if cancelCalls != 1 {
		t.Fatalf("shutdown context cancel calls = %d, want 1", cancelCalls)
	}
}

func TestNewGatewayApplicationReturnsHandlerConstructionErrorAfterCleanup(t *testing.T) {
	cfg, err := config.Load(mapLookup(map[string]string{
		"LLMGW_DATABASE_PATH":       filepath.Join(t.TempDir(), "gateway.sqlite"),
		"LLMGW_ADMIN_USERNAME":      "operator",
		"LLMGW_ADMIN_PASSWORD":      "correct horse battery staple",
		"LLMGW_API_KEY_HMAC_SECRET": strings.Repeat("s", 32),
		"LLMGW_ANALYTICS_RETENTION": "0s",
	}))
	if err != nil {
		t.Fatal(err)
	}
	cfg.APIKeyHMACSecret = []byte("short")

	application, err := newGatewayApplication(context.Background(), cfg, mapLookup(nil), io.Discard)
	if application != nil {
		t.Fatal("newGatewayApplication() returned an application after construction failed")
	}
	if err == nil || !strings.Contains(err.Error(), "admin API-key HMAC secret must contain at least 32 bytes") {
		t.Fatalf("newGatewayApplication() error = %v", err)
	}
}

func TestPublishRuntimeMetricsSetsBackendAndPoolGauges(t *testing.T) {
	metrics := observability.NewMetrics()
	snapshot := &registry.Snapshot{
		PoolsByID: map[int64]domain.ModelPool{
			10: {ID: 10, PublicModelName: "qwen", Enabled: true},
		},
		BackendsByID: map[int64]domain.Backend{
			20: {ID: 20, ModelPoolID: 10, Name: "gpu-a", Enabled: true},
		},
	}
	runtime := runtimeMetricsStub{
		pool: domain.PoolRuntime{
			PoolID: 10, State: domain.PoolEmergency, BestBackendPressure: 1.6,
			GatewayInflight: 4, TotalWaiting: 6, AvailableBackends: 1,
		},
		backend: domain.BackendRuntime{
			BackendID: 20, CircuitState: domain.CircuitOpen, CircuitFailures: 5,
		},
	}
	publishRuntimeMetrics(metrics, snapshot, runtime, time.Unix(1_700_000_000, 0))

	response := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	text := response.Body.String()
	for _, sample := range []string{
		`llmgw_backend_circuit_state{backend="gpu-a",model="qwen"} 1`,
		`llmgw_backend_circuit_failures{backend="gpu-a",model="qwen"} 5`,
		`llmgw_pool_gateway_inflight{model="qwen"} 4`,
		`llmgw_pool_waiting_requests{model="qwen"} 6`,
		`llmgw_pool_available_backends{model="qwen"} 1`,
		`llmgw_pool_pressure{model="qwen"} 1.6`,
		`llmgw_pool_state{model="qwen",state="emergency"} 1`,
		`llmgw_pool_state{model="qwen",state="busy"} 0`,
	} {
		if !strings.Contains(text, sample) {
			t.Fatalf("published metrics missing %q:\n%s", sample, text)
		}
	}
}

func TestPublishRuntimeMetricsRemovesInflightSeriesObservedBeforeFirstEmptyPublication(t *testing.T) {
	metrics := observability.NewMetrics()
	inflight := gateway.InflightEvent{
		Client: "removed-client", Model: "removed-model", Backend: "removed-backend",
		PriorityClass: domain.PriorityHigh,
	}
	metrics.ClientInflight(inflight, 1)
	metrics.BackendInflight(inflight, 1)
	metrics.ClientInflight(inflight, -1)
	metrics.BackendInflight(inflight, -1)

	publishRuntimeMetrics(metrics, &registry.Snapshot{
		Clients: map[int64]domain.Client{}, PoolsByID: map[int64]domain.ModelPool{},
		BackendsByID: map[int64]domain.Backend{}, Access: map[int64]map[int64]bool{},
	}, runtimeMetricsMapStub{}, time.Unix(1_700_000_000, 0))

	text := scrapeMetrics(t, metrics)
	for _, stale := range []string{
		`llmgw_requests_inflight{model="removed-model",priority_class="high"}`,
		`llmgw_client_inflight{client="removed-client",model="removed-model",priority_class="high"}`,
		`llmgw_backend_requests_inflight{backend="removed-backend",model="removed-model"}`,
	} {
		if strings.Contains(text, stale) {
			t.Fatalf("pre-publication inflight sample %q survived empty topology:\n%s", stale, text)
		}
	}
}

func TestPublishRuntimeMetricsRemovesRenamedAndDeletedTopologySeries(t *testing.T) {
	metrics := observability.NewMetrics()
	first := &registry.Snapshot{
		Clients: map[int64]domain.Client{
			1: {ID: 1, Name: "client-old", Enabled: true, PriorityClass: domain.PriorityHigh},
			2: {ID: 2, Name: "removed-client", Enabled: true, PriorityClass: domain.PriorityBackground},
		},
		PoolsByID: map[int64]domain.ModelPool{
			10: {ID: 10, PublicModelName: "qwen-old", Enabled: true},
			11: {ID: 11, PublicModelName: "removed-pool", Enabled: true},
		},
		BackendsByID: map[int64]domain.Backend{
			20: {ID: 20, ModelPoolID: 10, Name: "gpu-old", Enabled: true},
			21: {ID: 21, ModelPoolID: 11, Name: "removed-gpu", Enabled: true},
		},
		Access: map[int64]map[int64]bool{
			1: {10: true},
			2: {11: true},
		},
	}
	runtime := runtimeMetricsMapStub{
		pools: map[int64]domain.PoolRuntime{
			10: {PoolID: 10, GatewayInflight: 4, TotalWaiting: 6, AvailableBackends: 1},
			11: {PoolID: 11, GatewayInflight: 2, TotalWaiting: 8},
		},
		backends: map[int64]domain.BackendRuntime{
			20: {BackendID: 20, Pressure: .4, Running: 3, Waiting: 1, KVCacheUsage: .7, CircuitState: domain.CircuitOpen, CircuitFailures: 5},
			21: {BackendID: 21, CircuitState: domain.CircuitOpen, CircuitFailures: 2},
		},
	}
	at := time.Unix(1_700_000_000, 0)
	publishRuntimeMetrics(metrics, first, runtime, at)
	oldClientInflight := gateway.InflightEvent{
		Client: "client-old", Model: "qwen-old", PriorityClass: domain.PriorityHigh,
	}
	removedClientInflight := gateway.InflightEvent{
		Client: "removed-client", Model: "removed-pool", PriorityClass: domain.PriorityBackground,
	}
	metrics.ClientInflight(oldClientInflight, 1)
	metrics.ClientInflight(removedClientInflight, 1)
	metrics.ClientInflight(removedClientInflight, -1)
	oldInflight := gateway.InflightEvent{Model: "qwen-old", Backend: "gpu-old"}
	metrics.BackendInflight(oldInflight, 1)
	metrics.Complete(gateway.RequestEvent{
		Client: "client-a", Model: "qwen-old", Backend: "gpu-old",
		PriorityClass: domain.PriorityHigh, Status: http.StatusOK, Duration: time.Second,
	})

	second := &registry.Snapshot{
		Clients: map[int64]domain.Client{
			1: {ID: 1, Name: "client-new", Enabled: true, PriorityClass: domain.PriorityNormal},
		},
		PoolsByID: map[int64]domain.ModelPool{
			10: {ID: 10, PublicModelName: "qwen-new", Enabled: true},
		},
		BackendsByID: map[int64]domain.Backend{
			20: {ID: 20, ModelPoolID: 10, Name: "gpu-new", Enabled: true},
		},
		Access: map[int64]map[int64]bool{1: {10: true}},
	}
	runtime.pools[10] = domain.PoolRuntime{PoolID: 10, GatewayInflight: 1, TotalWaiting: 2, AvailableBackends: 1}
	runtime.backends[20] = domain.BackendRuntime{
		BackendID: 20, Pressure: .2, Running: 1, KVCacheUsage: .5,
		CircuitState: domain.CircuitHalfOpen, CircuitFailures: 1,
	}
	publishRuntimeMetrics(metrics, second, runtime, at.Add(time.Second))
	metrics.ClientInflight(oldClientInflight, -1)
	metrics.BackendInflight(oldInflight, -1)
	newInflight := gateway.InflightEvent{Model: "qwen-new", Backend: "gpu-new"}
	metrics.BackendInflight(newInflight, 1)
	metrics.BackendInflight(newInflight, -1)

	response := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	text := response.Body.String()
	for _, stale := range []string{
		`llmgw_requests_inflight{model="qwen-old",priority_class="high"}`,
		`llmgw_client_inflight{client="client-old",model="qwen-old",priority_class="high"}`,
		`llmgw_requests_inflight{model="removed-pool",priority_class="background"}`,
		`llmgw_client_inflight{client="removed-client",model="removed-pool",priority_class="background"}`,
		`llmgw_backend_requests_inflight{backend="gpu-old",model="qwen-old"}`,
		`llmgw_backend_pressure{backend="gpu-old",model="qwen-old"}`,
		`llmgw_backend_running_requests{backend="gpu-old",model="qwen-old"}`,
		`llmgw_backend_waiting_requests{backend="gpu-old",model="qwen-old"}`,
		`llmgw_backend_kv_cache_usage{backend="gpu-old",model="qwen-old"}`,
		`llmgw_backend_circuit_state{backend="gpu-old",model="qwen-old"}`,
		`llmgw_backend_circuit_failures{backend="gpu-old",model="qwen-old"}`,
		`llmgw_pool_gateway_inflight{model="qwen-old"}`,
		`llmgw_pool_waiting_requests{model="qwen-old"}`,
		`llmgw_pool_available_backends{model="qwen-old"}`,
		`llmgw_pool_pressure{model="qwen-old"}`,
		`llmgw_pool_state{model="qwen-old"`,
		`llmgw_backend_circuit_state{backend="removed-gpu",model="removed-pool"}`,
		`llmgw_pool_gateway_inflight{model="removed-pool"}`,
		`llmgw_pool_pressure{model="removed-pool"}`,
		`llmgw_pool_state{model="removed-pool"`,
	} {
		if strings.Contains(text, stale) {
			t.Fatalf("stale topology sample %q survived rename/removal:\n%s", stale, text)
		}
	}
	for _, current := range []string{
		`llmgw_requests_inflight{model="qwen-new",priority_class="normal"} 0`,
		`llmgw_client_inflight{client="client-new",model="qwen-new",priority_class="normal"} 0`,
		`llmgw_backend_requests_inflight{backend="gpu-new",model="qwen-new"} 0`,
		`llmgw_backend_pressure{backend="gpu-new",model="qwen-new"} 0.2`,
		`llmgw_backend_running_requests{backend="gpu-new",model="qwen-new"} 1`,
		`llmgw_backend_waiting_requests{backend="gpu-new",model="qwen-new"} 0`,
		`llmgw_backend_kv_cache_usage{backend="gpu-new",model="qwen-new"} 0.5`,
		`llmgw_backend_circuit_state{backend="gpu-new",model="qwen-new"} 2`,
		`llmgw_backend_circuit_failures{backend="gpu-new",model="qwen-new"} 1`,
		`llmgw_pool_gateway_inflight{model="qwen-new"} 1`,
		`llmgw_pool_waiting_requests{model="qwen-new"} 2`,
		`llmgw_pool_available_backends{model="qwen-new"} 1`,
		`llmgw_pool_pressure{model="qwen-new"} 0`,
		`llmgw_pool_state{model="qwen-new",state="normal"} 0`,
		`llmgw_requests_total{client="client-a",model="qwen-old",priority_class="high",status_class="2xx"} 1`,
	} {
		if !strings.Contains(text, current) {
			t.Fatalf("current or historical sample %q missing after reconciliation:\n%s", current, text)
		}
	}
}

func scrapeMetrics(t *testing.T, metrics *observability.Metrics) string {
	t.Helper()
	response := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	return response.Body.String()
}

func TestAdminDashboardRendersPoolSafetyAndCircuitRuntime(t *testing.T) {
	database, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "dashboard.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	pool, err := database.CreatePool(context.Background(), store.CreatePoolParams{
		PublicModelName: "qwen", UpstreamModelName: "fake-model", Enabled: true,
		MaxGatewayInflight: 17, MaxWaiting: 9,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.CreateBackend(context.Background(), store.CreateBackendParams{
		ModelPoolID: pool.ID, Name: "gpu-a", BaseURL: "http://gpu-a.invalid", Enabled: true,
		CapacityHint: 1, RunningSoftLimit: 16,
	}); err != nil {
		t.Fatal(err)
	}
	registryValue := registry.New(database)
	if err := registryValue.Reload(context.Background()); err != nil {
		t.Fatal(err)
	}
	runtime := runtimeMetricsStub{
		pool: domain.PoolRuntime{
			PoolID: pool.ID, State: domain.PoolBusy, GatewayInflight: 37,
			TotalWaiting: 42, AvailableBackends: 2,
		},
		backend: domain.BackendRuntime{
			State: domain.BackendHealthy, Healthy: true, MetricsFresh: true,
			Running: 3, Waiting: 2,
			CircuitState: domain.CircuitHalfOpen, CircuitAvailable: true,
		},
	}
	adminService, err := httpapi.NewAdminService(httpapi.AdminDependencies{
		Store: database, Analytics: database, Registry: registryValue, Runtime: runtime,
		HMACSecret: []byte(strings.Repeat("h", 32)),
	})
	if err != nil {
		t.Fatal(err)
	}
	handler, err := web.New(adminService)
	if err != nil {
		t.Fatal(err)
	}
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/admin", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("dashboard status = %d body=%s", response.Code, response.Body.String())
	}
	text := response.Body.String()
	for _, fragment := range []string{
		"Gateway inflight", "Waiting", "Available", ">37<", ">42<", ">3<", ">2<", "Circuit", "half_open",
	} {
		if !strings.Contains(text, fragment) {
			t.Fatalf("dashboard missing server-rendered %q:\n%s", fragment, text)
		}
	}
	if strings.Contains(text, ">3.00<") || strings.Contains(text, ">2.00<") || strings.Contains(text, ">42.00<") {
		t.Fatalf("request counts rendered as fractional values:\n%s", text)
	}
}

type runtimeMetricsStub struct {
	pool    domain.PoolRuntime
	backend domain.BackendRuntime
}

func (s runtimeMetricsStub) PoolSnapshot(int64, time.Time) domain.PoolRuntime { return s.pool }
func (s runtimeMetricsStub) Snapshot(int64, time.Time) domain.BackendRuntime  { return s.backend }
func (runtimeMetricsStub) ReconcileCurrent(func() []domain.Backend) error     { return nil }

type runtimeMetricsMapStub struct {
	pools    map[int64]domain.PoolRuntime
	backends map[int64]domain.BackendRuntime
}

func (s runtimeMetricsMapStub) PoolSnapshot(id int64, _ time.Time) domain.PoolRuntime {
	return s.pools[id]
}

func (s runtimeMetricsMapStub) Snapshot(id int64, _ time.Time) domain.BackendRuntime {
	return s.backends[id]
}

func TestRunServesHealthAndShutsDownGracefully(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	environment := validEnvironment(filepath.Join(t.TempDir(), "gateway.db"))
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, mapLookup(environment), listener, &bytes.Buffer{}, &bytes.Buffer{}, false)
	}()

	client := &http.Client{Timeout: 200 * time.Millisecond}
	url := "http://" + listener.Addr().String() + "/healthz"
	deadline := time.Now().Add(3 * time.Second)
	for {
		response, requestErr := client.Get(url)
		if requestErr == nil {
			_, _ = io.Copy(io.Discard, response.Body)
			response.Body.Close()
			if response.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("gateway did not become healthy")
		}
		time.Sleep(10 * time.Millisecond)
	}
	readyResponse, err := client.Get("http://" + listener.Addr().String() + "/readyz")
	if err != nil {
		t.Fatal(err)
	}
	var readiness struct {
		Status              string `json:"status"`
		Revision            int64  `json:"revision"`
		BackendAvailability int    `json:"backendAvailability"`
	}
	if err := json.NewDecoder(readyResponse.Body).Decode(&readiness); err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, readyResponse.Body)
	readyResponse.Body.Close()
	if readyResponse.StatusCode != http.StatusOK || readiness.Status != "ready" || readiness.Revision != 0 || readiness.BackendAvailability != 0 {
		t.Fatalf("readiness = %d %+v", readyResponse.StatusCode, readiness)
	}
	coordinationResponse, err := client.Get("http://" + listener.Addr().String() + "/coordination-readyz")
	if err != nil {
		t.Fatal(err)
	}
	var coordinationReadiness struct {
		Status   string `json:"status"`
		Revision int64  `json:"revision"`
	}
	if err := json.NewDecoder(coordinationResponse.Body).Decode(&coordinationReadiness); err != nil {
		t.Fatal(err)
	}
	coordinationResponse.Body.Close()
	if coordinationResponse.StatusCode != http.StatusOK || coordinationReadiness.Status != "ready" || coordinationReadiness.Revision != 0 {
		t.Fatalf("coordination readiness = %d %+v", coordinationResponse.StatusCode, coordinationReadiness)
	}
	inferenceResponse, err := client.Get("http://" + listener.Addr().String() + "/inference-readyz")
	if err != nil {
		t.Fatal(err)
	}
	var inferenceReadiness struct {
		Status              string `json:"status"`
		Revision            int64  `json:"revision"`
		PoolAvailability    int    `json:"poolAvailability"`
		BackendAvailability int    `json:"backendAvailability"`
	}
	if err := json.NewDecoder(inferenceResponse.Body).Decode(&inferenceReadiness); err != nil {
		t.Fatal(err)
	}
	inferenceResponse.Body.Close()
	if inferenceResponse.StatusCode != http.StatusServiceUnavailable || inferenceReadiness.Status != "unavailable" ||
		inferenceReadiness.Revision != 0 || inferenceReadiness.PoolAvailability != 0 || inferenceReadiness.BackendAvailability != 0 {
		t.Fatalf("inference readiness = %d %+v", inferenceResponse.StatusCode, inferenceReadiness)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run returned %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("gateway did not shut down within deadline")
	}
}

type analyticsPingerStub struct{ err error }

func (s analyticsPingerStub) PingAnalytics(context.Context) error { return s.err }

type analyticsHealthStub bool

func (s analyticsHealthStub) Healthy() bool { return bool(s) }

func TestAnalyticsReadinessIsIndependentFromCoordination(t *testing.T) {
	for _, test := range []struct {
		name     string
		pinger   any
		recorder analyticsHealthStub
		want     string
	}{
		{name: "ready", pinger: analyticsPingerStub{}, recorder: true, want: "ready"},
		{name: "analytics pool unavailable", pinger: analyticsPingerStub{err: errors.New("analytics unavailable")}, recorder: true, want: "degraded"},
		{name: "recorder unhealthy", pinger: analyticsPingerStub{}, recorder: false, want: "degraded"},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := analyticsReadiness(context.Background(), test.pinger, test.recorder, time.Second); got != test.want {
				t.Fatalf("analyticsReadiness() = %q, want %q", got, test.want)
			}
		})
	}
}

func TestRunRecordsTokenAnalyticsEndToEndWithoutPersistingBodies(t *testing.T) {
	const (
		ordinaryPrompt = "e2e-ordinary-prompt-4f5eb9a7"
		streamPrompt   = "e2e-stream-prompt-739adb16"
		ordinaryOutput = "e2e-ordinary-generated-d84c3f02"
		streamOutput   = "e2e-stream-generated-c9247b51"
	)
	sensitive := []string{ordinaryPrompt, streamPrompt, ordinaryOutput, streamOutput}
	cacheRead := int64(7)
	fake := fakevllm.New()
	fake.SetState(fakevllm.State{
		Tokens: []string{ordinaryOutput},
		Usage: &fakevllm.Usage{
			InputTokens: 11, OutputTokens: 4, CacheReadTokens: &cacheRead,
		},
	})
	upstream := httptest.NewServer(fake.Handler())
	defer upstream.Close()

	databasePath := filepath.Join(t.TempDir(), "gateway.db")
	seed := seedGatewayDatabaseDetails(t, databasePath, upstream.URL, []byte(strings.Repeat("h", 32)))
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	environment := validEnvironment(databasePath)
	environment["LLMGW_HEALTH_INTERVAL"] = "10ms"
	environment["LLMGW_METRICS_INTERVAL"] = "10ms"
	environment["LLMGW_UNHEALTHY_AFTER"] = "1"
	environment["LLMGW_RECOVERY_AFTER"] = "1"
	environment["LLMGW_SHUTDOWN_GRACE_PERIOD"] = "2s"
	var stdout, stderr bytes.Buffer
	done := make(chan error, 1)
	go func() { done <- run(ctx, mapLookup(environment), listener, &stdout, &stderr, false) }()

	baseURL := "http://" + listener.Addr().String()
	poolReady := func() bool {
		body, status, requestErr := gatewayGET(baseURL+"/admin/api/status", "operator", "correct horse battery staple")
		if requestErr != nil || status != http.StatusOK {
			return false
		}
		var view struct {
			Pools []struct {
				ID      int64              `json:"id"`
				Runtime domain.PoolRuntime `json:"runtime"`
			} `json:"pools"`
		}
		if json.Unmarshal(body, &view) != nil {
			return false
		}
		for _, pool := range view.Pools {
			if pool.ID == seed.modelPoolID {
				return pool.Runtime.State != domain.PoolUnavailable && pool.Runtime.AvailableBackends == 1 && pool.Runtime.GatewayInflight == 0
			}
		}
		return false
	}
	waitForGateway(t, 3*time.Second, poolReady)

	ordinaryBody := `{"model":"qwen","messages":[{"role":"user","content":"` + ordinaryPrompt + `"}]}`
	ordinaryResponse := gatewayPOST(t, baseURL+"/v1/chat/completions", seed.clientKey, "e2e-parent-ordinary", ordinaryBody)
	ordinaryRequestID := ordinaryResponse.Header.Get("X-Request-Id")
	assertGatewayRequestID(t, ordinaryRequestID)
	ordinaryBytes, err := io.ReadAll(ordinaryResponse.Body)
	ordinaryResponse.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	wantOrdinary := `{"choices":[{"finish_reason":"stop","index":0,"message":{"content":"` + ordinaryOutput + `","role":"assistant"}}],"id":"fake-response","model":"fake-model","object":"chat.completion","usage":{"completion_tokens":4,"prompt_tokens":11,"prompt_tokens_details":{"cached_tokens":7},"total_tokens":15}}`
	if ordinaryResponse.StatusCode != http.StatusOK || string(ordinaryBytes) != wantOrdinary {
		t.Fatalf("ordinary client response = %d %s, want %s", ordinaryResponse.StatusCode, ordinaryBytes, wantOrdinary)
	}

	// Admission completion is queued asynchronously. Wait for its acknowledgement
	// before reusing this client's single concurrency slot for the streaming case.
	waitForGateway(t, 3*time.Second, poolReady)

	fake.SetState(fakevllm.State{
		Tokens: []string{streamOutput},
		Usage:  &fakevllm.Usage{InputTokens: 13, OutputTokens: 5},
	})
	streamBody := `{"model":"qwen","messages":[{"role":"user","content":"` + streamPrompt + `"}],"stream":true}`
	streamResponse := gatewayPOST(t, baseURL+"/v1/chat/completions", seed.clientKey, "e2e-parent-stream", streamBody)
	streamRequestID := streamResponse.Header.Get("X-Request-Id")
	assertGatewayRequestID(t, streamRequestID)
	if streamRequestID == ordinaryRequestID {
		t.Fatalf("gateway request IDs are not distinct: %q", streamRequestID)
	}
	streamBytes, err := io.ReadAll(streamResponse.Body)
	streamResponse.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	wantStream := "data: {\"choices\":[{\"delta\":{\"content\":\"" + streamOutput + "\"}}],\"usage\":null}\n\n" +
		"data: {\"choices\":[],\"usage\":{\"completion_tokens\":5,\"prompt_tokens\":13,\"total_tokens\":18}}\n\n" +
		"data: [DONE]\n\n"
	if streamResponse.StatusCode != http.StatusOK || string(streamBytes) != wantStream {
		t.Fatalf("stream client response = %d %q, want %q", streamResponse.StatusCode, streamBytes, wantStream)
	}

	upstreamRequests := fake.Snapshot().Requests
	if len(upstreamRequests) != 2 || upstreamRequests[0].RequestID != ordinaryRequestID || upstreamRequests[0].IncludeUsage ||
		upstreamRequests[1].RequestID != streamRequestID || !upstreamRequests[1].IncludeUsage {
		t.Fatalf("upstream requests = %+v", upstreamRequests)
	}

	filter := url.Values{
		"from":            {time.Now().UTC().Add(-time.Hour).Format(time.RFC3339Nano)},
		"to":              {time.Now().UTC().Add(time.Hour).Format(time.RFC3339Nano)},
		"client_id":       {strconv.FormatInt(seed.clientID, 10)},
		"model_pool_id":   {strconv.FormatInt(seed.modelPoolID, 10)},
		"usage_available": {"true"},
	}
	var pageBody []byte
	waitForGateway(t, 3*time.Second, func() bool {
		values := filter.Clone()
		values.Set("limit", "10")
		body, status, requestErr := gatewayGET(baseURL+"/admin/api/analytics/requests?"+values.Encode(), "operator", "correct horse battery staple")
		if requestErr != nil || status != http.StatusOK {
			return false
		}
		var page analytics.RequestPage
		if json.Unmarshal(body, &page) != nil || page.Total != 2 || len(page.Requests) != 2 {
			return false
		}
		pageBody = append([]byte(nil), body...)
		return true
	})

	metricsBody, status, err := gatewayGET(baseURL+"/metrics", "", "")
	if err != nil || status != http.StatusOK {
		t.Fatalf("metrics response = %d err=%v body=%s", status, err, metricsBody)
	}
	for _, line := range []string{
		`llmgw_input_tokens_total{client="stream-client",model="qwen"} 24`,
		`llmgw_output_tokens_total{client="stream-client",model="qwen"} 9`,
		`llmgw_cache_read_tokens_total{client="stream-client",model="qwen"} 7`,
	} {
		if !strings.Contains(string(metricsBody), line+"\n") {
			t.Fatalf("metrics missing %q:\n%s", line, metricsBody)
		}
	}
	if strings.Contains(string(metricsBody), `llmgw_usage_parse_failures_total{format="sse"}`) {
		t.Fatalf("interim null usage registered an SSE parse failure:\n%s", metricsBody)
	}

	summaryBody, status, err := gatewayGET(baseURL+"/admin/api/analytics?"+filter.Encode(), "operator", "correct horse battery staple")
	if err != nil || status != http.StatusOK {
		t.Fatalf("analytics response = %d err=%v body=%s", status, err, summaryBody)
	}
	var dataset analytics.Dataset
	if err := json.Unmarshal(summaryBody, &dataset); err != nil {
		t.Fatal(err)
	}
	if dataset.Summary.RequestCount != 2 || dataset.Summary.MeteredRequestCount != 2 || dataset.Summary.UsageCoverage != 1 ||
		dataset.Summary.InputTokens != 24 || dataset.Summary.OutputTokens != 9 ||
		dataset.Summary.CacheReadTokens == nil || *dataset.Summary.CacheReadTokens != 7 ||
		dataset.Summary.UncachedInputTokens == nil || *dataset.Summary.UncachedInputTokens != 4 ||
		dataset.Summary.CacheHitRatio == nil || *dataset.Summary.CacheHitRatio != 7.0/11.0 {
		t.Fatalf("filtered analytics summary = %+v", dataset.Summary)
	}
	negativeArtifacts := make(map[string][]byte)
	for _, test := range []struct {
		name string
		edit func(url.Values)
	}{
		{name: "wrong client", edit: func(values url.Values) { values.Set("client_id", strconv.FormatInt(seed.clientID+1000, 10)) }},
		{name: "wrong model", edit: func(values url.Values) { values.Set("model_pool_id", strconv.FormatInt(seed.modelPoolID+1000, 10)) }},
		{name: "usage unavailable", edit: func(values url.Values) { values.Set("usage_available", "false") }},
	} {
		values := filter.Clone()
		test.edit(values)
		body, negativeStatus, requestErr := gatewayGET(baseURL+"/admin/api/analytics?"+values.Encode(), "operator", "correct horse battery staple")
		if requestErr != nil || negativeStatus != http.StatusOK {
			t.Fatalf("%s analytics = %d err=%v body=%s", test.name, negativeStatus, requestErr, body)
		}
		var emptyDataset analytics.Dataset
		if err := json.Unmarshal(body, &emptyDataset); err != nil {
			t.Fatal(err)
		}
		if emptyDataset.Summary != (analytics.Summary{}) || len(emptyDataset.Series) != 0 || len(emptyDataset.Breakdown) != 0 {
			t.Fatalf("%s analytics was not empty: %+v", test.name, emptyDataset)
		}
		negativeArtifacts[test.name+" analytics JSON"] = body
	}
	usageUnavailable := filter.Clone()
	usageUnavailable.Set("usage_available", "false")
	emptyRequestsBody, status, err := gatewayGET(baseURL+"/admin/api/analytics/requests?"+usageUnavailable.Encode(), "operator", "correct horse battery staple")
	if err != nil || status != http.StatusOK {
		t.Fatalf("usage-unavailable requests = %d err=%v body=%s", status, err, emptyRequestsBody)
	}
	var emptyPage analytics.RequestPage
	if err := json.Unmarshal(emptyRequestsBody, &emptyPage); err != nil {
		t.Fatal(err)
	}
	if emptyPage.Total != 0 || len(emptyPage.Requests) != 0 {
		t.Fatalf("usage-unavailable request page = %+v", emptyPage)
	}
	negativeArtifacts["usage-unavailable request JSON"] = emptyRequestsBody
	emptyCSVBody, status, err := gatewayGET(baseURL+"/admin/api/analytics/export.csv?"+usageUnavailable.Encode(), "operator", "correct horse battery staple")
	if err != nil || status != http.StatusOK {
		t.Fatalf("usage-unavailable CSV = %d err=%v body=%s", status, err, emptyCSVBody)
	}
	emptyCSVRows, err := csv.NewReader(bytes.NewReader(emptyCSVBody)).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if len(emptyCSVRows) != 1 || len(emptyCSVRows[0]) != 18 {
		t.Fatalf("usage-unavailable CSV rows = %#v", emptyCSVRows)
	}
	negativeArtifacts["usage-unavailable CSV"] = emptyCSVBody

	var requestPage analytics.RequestPage
	if err := json.Unmarshal(pageBody, &requestPage); err != nil {
		t.Fatal(err)
	}
	if requestPage.Total != 2 || len(requestPage.Requests) != 2 ||
		requestPage.Requests[0].RequestID != streamRequestID || requestPage.Requests[1].RequestID != ordinaryRequestID {
		t.Fatalf("filtered request page = %+v", requestPage)
	}
	assertUsageRow(t, requestPage.Requests[0], 13, 5, nil)
	assertUsageRow(t, requestPage.Requests[1], 11, 4, &cacheRead)

	pageValues := filter.Clone()
	pageValues.Set("limit", "10")
	htmlBody, status, err := gatewayGET(baseURL+"/admin/analytics?"+pageValues.Encode(), "operator", "correct horse battery staple")
	if err != nil || status != http.StatusOK {
		t.Fatalf("analytics HTML = %d err=%v body=%s", status, err, htmlBody)
	}
	htmlText := string(htmlBody)
	if !strings.Contains(htmlText, "Usage analytics") ||
		!strings.Contains(htmlText, ">24</strong>") || !strings.Contains(htmlText, ">9</strong>") || !strings.Contains(htmlText, ">7</strong>") {
		t.Fatalf("analytics HTML does not agree with filtered data: %s", htmlText)
	}
	htmlRows, htmlOrder, err := analyticsHTMLRequestRows(htmlBody)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(htmlOrder, []string{streamRequestID, ordinaryRequestID}) {
		t.Fatalf("analytics HTML request order = %v", htmlOrder)
	}
	if got := htmlRows[ordinaryRequestID]; !reflect.DeepEqual(got, []string{"11", "4", "7"}) {
		t.Fatalf("ordinary analytics HTML token cells = %v, want [11 4 7]", got)
	}
	if got := htmlRows[streamRequestID]; !reflect.DeepEqual(got, []string{"13", "5", "—"}) {
		t.Fatalf("stream analytics HTML token cells = %v, want [13 5 —]", got)
	}

	csvBody, status, err := gatewayGET(baseURL+"/admin/api/analytics/export.csv?"+filter.Encode(), "operator", "correct horse battery staple")
	if err != nil || status != http.StatusOK {
		t.Fatalf("analytics CSV = %d err=%v body=%s", status, err, csvBody)
	}
	csvRows, err := csv.NewReader(bytes.NewReader(csvBody)).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if len(csvRows) != 3 || len(csvRows[0]) != 18 || csvRows[1][2] != ordinaryRequestID || csvRows[2][2] != streamRequestID ||
		csvRows[1][14] != "true" || csvRows[1][15] != "11" || csvRows[1][16] != "4" || csvRows[1][17] != "7" ||
		csvRows[2][14] != "true" || csvRows[2][15] != "13" || csvRows[2][16] != "5" || csvRows[2][17] != "" {
		t.Fatalf("filtered CSV rows = %#v", csvRows)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run returned %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("gateway did not shut down")
	}
	artifacts := map[string][]byte{
		"stderr logs": stderr.Bytes(), "metrics": metricsBody, "analytics JSON": summaryBody,
		"request JSON": pageBody, "analytics HTML": htmlBody, "analytics CSV": csvBody,
	}
	for name, contents := range negativeArtifacts {
		artifacts[name] = contents
	}
	assertSensitiveArtifactsAbsent(t, artifacts, sensitive)
	assertSensitiveSQLiteFilesAbsent(t, "before raw database open/checkpoint", databasePath, sensitive)

	raw, err := sql.Open("sqlite", databasePath)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := raw.Query(`
		SELECT request_id, http_status, input_tokens, output_tokens, cache_read_tokens
		FROM usage_requests ORDER BY id ASC`)
	if err != nil {
		t.Fatal(err)
	}
	type databaseUsageRow struct {
		requestID                string
		status                   int
		input, output, cacheRead sql.NullInt64
	}
	var databaseRows []databaseUsageRow
	for rows.Next() {
		var row databaseUsageRow
		if err := rows.Scan(&row.requestID, &row.status, &row.input, &row.output, &row.cacheRead); err != nil {
			t.Fatal(err)
		}
		databaseRows = append(databaseRows, row)
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(databaseRows) != 2 || databaseRows[0].requestID != ordinaryRequestID || databaseRows[0].status != http.StatusOK ||
		databaseRows[0].input.Int64 != 11 || !databaseRows[0].input.Valid || databaseRows[0].output.Int64 != 4 || !databaseRows[0].output.Valid ||
		databaseRows[0].cacheRead.Int64 != 7 || !databaseRows[0].cacheRead.Valid ||
		databaseRows[1].requestID != streamRequestID || databaseRows[1].status != http.StatusOK ||
		databaseRows[1].input.Int64 != 13 || !databaseRows[1].input.Valid || databaseRows[1].output.Int64 != 5 || !databaseRows[1].output.Valid || databaseRows[1].cacheRead.Valid {
		t.Fatalf("usage ledger rows = %+v", databaseRows)
	}
	if _, err := raw.Exec(`PRAGMA wal_checkpoint(TRUNCATE)`); err != nil {
		t.Fatal(err)
	}
	if err := raw.Close(); err != nil {
		t.Fatal(err)
	}
	assertSensitiveSQLiteFilesAbsent(t, "after checkpoint and close", databasePath, sensitive)
}

func TestGatewayRequestIDValidationRequiresLowercaseHex(t *testing.T) {
	if !validGatewayRequestID("0123456789abcdef0123456789abcdef") {
		t.Fatal("valid lowercase request ID was rejected")
	}
	for _, invalid := range []string{
		"0123456789ABCDEF0123456789ABCDEF",
		"0123456789abcdef0123456789abcdeg",
		"0123456789abcdef",
	} {
		if validGatewayRequestID(invalid) {
			t.Fatalf("invalid request ID %q was accepted", invalid)
		}
	}
}

func TestRunLetsActiveStreamFinishInsideGracePeriod(t *testing.T) {
	fake := fakevllm.New()
	fake.SetState(fakevllm.State{Tokens: []string{"one", "two"}, TokenDelay: 100 * time.Millisecond})
	upstream := httptest.NewServer(fake.Handler())
	defer upstream.Close()
	databasePath := filepath.Join(t.TempDir(), "gateway.db")
	secret := strings.Repeat("h", 32)
	clientKey := seedGatewayDatabase(t, databasePath, upstream.URL, []byte(secret))
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	environment := validEnvironment(databasePath)
	environment["LLMGW_HEALTH_INTERVAL"] = "10ms"
	environment["LLMGW_METRICS_INTERVAL"] = "10ms"
	environment["LLMGW_UNHEALTHY_AFTER"] = "1"
	environment["LLMGW_RECOVERY_AFTER"] = "1"
	environment["LLMGW_SHUTDOWN_GRACE_PERIOD"] = "1s"
	done := make(chan error, 1)
	go func() { done <- run(ctx, mapLookup(environment), listener, &bytes.Buffer{}, &bytes.Buffer{}, false) }()

	baseURL := "http://" + listener.Addr().String()
	client := &http.Client{Timeout: 2 * time.Second}
	var response *http.Response
	deadline := time.Now().Add(3 * time.Second)
	for {
		request, _ := http.NewRequest(http.MethodPost, baseURL+"/v1/completions", strings.NewReader(`{"model":"qwen","stream":true}`))
		request.Header.Set("Authorization", "Bearer "+clientKey)
		response, err = client.Do(request)
		if err == nil && response.StatusCode == http.StatusOK {
			break
		}
		if response != nil {
			response.Body.Close()
		}
		if time.Now().After(deadline) {
			t.Fatalf("stream did not start: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	reader := bufio.NewReader(response.Body)
	first, err := reader.ReadString('\n')
	if err != nil || !strings.Contains(first, "one") {
		t.Fatalf("first stream frame = %q err=%v", first, err)
	}
	cancel()
	rest, err := io.ReadAll(reader)
	response.Body.Close()
	if err != nil || !strings.Contains(string(rest), "two") || !strings.Contains(string(rest), "[DONE]") {
		t.Fatalf("stream remainder = %q err=%v", rest, err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run returned %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("gateway did not finish after active stream")
	}
	if snapshot := fake.Snapshot(); snapshot.ActiveRequests != 0 {
		t.Fatalf("upstream requests still active: %+v", snapshot)
	}
	raw, err := sql.Open("sqlite", databasePath)
	if err != nil {
		t.Fatalf("open usage database: %v", err)
	}
	var usageRows int
	if err := raw.QueryRow(`SELECT COUNT(*) FROM usage_requests WHERE http_status = 200`).Scan(&usageRows); err != nil {
		_ = raw.Close()
		t.Fatalf("count usage requests after shutdown: %v", err)
	}
	if err := raw.Close(); err != nil {
		t.Fatalf("close usage database: %v", err)
	}
	if usageRows != 1 {
		t.Fatalf("persisted successful usage rows after graceful shutdown = %d, want 1", usageRows)
	}
	database, err := store.Open(context.Background(), databasePath)
	if err != nil {
		t.Fatalf("database remained locked after shutdown: %v", err)
	}
	_ = database.Close()
}

func TestRunForceClosesActiveStreamAfterGracePeriod(t *testing.T) {
	fake := fakevllm.New()
	fake.SetState(fakevllm.State{Tokens: []string{"one", "two", "three"}, TokenDelay: 500 * time.Millisecond})
	upstream := httptest.NewServer(fake.Handler())
	defer upstream.Close()
	databasePath := filepath.Join(t.TempDir(), "gateway.db")
	secret := strings.Repeat("h", 32)
	clientKey := seedGatewayDatabase(t, databasePath, upstream.URL, []byte(secret))
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	environment := validEnvironment(databasePath)
	environment["LLMGW_HEALTH_INTERVAL"] = "10ms"
	environment["LLMGW_METRICS_INTERVAL"] = "10ms"
	environment["LLMGW_UNHEALTHY_AFTER"] = "1"
	environment["LLMGW_RECOVERY_AFTER"] = "1"
	environment["LLMGW_SHUTDOWN_GRACE_PERIOD"] = "30ms"
	done := make(chan error, 1)
	go func() { done <- run(ctx, mapLookup(environment), listener, &bytes.Buffer{}, &bytes.Buffer{}, false) }()

	baseURL := "http://" + listener.Addr().String()
	client := &http.Client{Timeout: 2 * time.Second}
	var response *http.Response
	deadline := time.Now().Add(3 * time.Second)
	for {
		request, _ := http.NewRequest(http.MethodPost, baseURL+"/v1/completions", strings.NewReader(`{"model":"qwen","stream":true}`))
		request.Header.Set("Authorization", "Bearer "+clientKey)
		response, err = client.Do(request)
		if err == nil && response.StatusCode == http.StatusOK {
			break
		}
		if response != nil {
			response.Body.Close()
		}
		if time.Now().After(deadline) {
			t.Fatalf("stream did not start: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	reader := bufio.NewReader(response.Body)
	first, err := reader.ReadString('\n')
	if err != nil || !strings.Contains(first, "one") {
		t.Fatalf("first stream frame = %q err=%v", first, err)
	}
	cancel()
	_, _ = io.ReadAll(reader)
	response.Body.Close()

	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "graceful HTTP shutdown") {
			t.Fatalf("run error = %v, want forced shutdown error", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("gateway did not force-close after grace period")
	}
	deadline = time.Now().Add(time.Second)
	for fake.Snapshot().ActiveRequests != 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if snapshot := fake.Snapshot(); snapshot.ActiveRequests != 0 {
		t.Fatalf("forced shutdown left upstream request active: %+v", snapshot)
	}
	database, err := store.Open(context.Background(), databasePath)
	if err != nil {
		t.Fatalf("database remained locked after forced shutdown: %v", err)
	}
	_ = database.Close()
}

func TestRunRejectsMissingHMACSecretBeforeServing(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	environment := validEnvironment(filepath.Join(t.TempDir(), "gateway.db"))
	delete(environment, "LLMGW_API_KEY_HMAC_SECRET")
	err = run(context.Background(), mapLookup(environment), listener, &bytes.Buffer{}, &bytes.Buffer{}, false)
	if err == nil || !strings.Contains(err.Error(), "LLMGW_API_KEY_HMAC_SECRET") {
		t.Fatalf("run error = %v", err)
	}
}

func validEnvironment(databasePath string) map[string]string {
	return map[string]string{
		"LLMGW_LISTEN_ADDRESS":        "127.0.0.1:0",
		"LLMGW_DATABASE_PATH":         databasePath,
		"LLMGW_ADMIN_USERNAME":        "operator",
		"LLMGW_ADMIN_PASSWORD":        "correct horse battery staple",
		"LLMGW_API_KEY_HMAC_SECRET":   strings.Repeat("h", 32),
		"LLMGW_SHUTDOWN_GRACE_PERIOD": "500ms",
	}
}

type gatewayDatabaseSeed struct {
	clientKey   string
	clientID    int64
	modelPoolID int64
}

func seedGatewayDatabase(t *testing.T, path, upstreamURL string, hmacSecret []byte) string {
	t.Helper()
	return seedGatewayDatabaseDetails(t, path, upstreamURL, hmacSecret).clientKey
}

func seedGatewayDatabaseDetails(t *testing.T, path, upstreamURL string, hmacSecret []byte) gatewayDatabaseSeed {
	t.Helper()
	database, err := store.Open(context.Background(), path)
	if err != nil {
		t.Fatal(err)
	}
	pool, err := database.CreatePool(context.Background(), store.CreatePoolParams{PublicModelName: "qwen", UpstreamModelName: "fake-model", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.CreateBackend(context.Background(), store.CreateBackendParams{ModelPoolID: pool.ID, Name: "gpu-a", BaseURL: upstreamURL, Enabled: true, CapacityHint: 1, RunningSoftLimit: 16}); err != nil {
		t.Fatal(err)
	}
	client, err := database.CreateClient(context.Background(), store.CreateClientParams{Name: "stream-client", Enabled: true, PriorityClass: domain.PriorityHigh, VLLMPriority: -10, MaxConcurrency: 1, ModelPoolIDs: []int64{pool.ID}})
	if err != nil {
		t.Fatal(err)
	}
	plain, err := apikey.Generate(bytes.NewReader(bytes.Repeat([]byte{7}, 32)))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.CreateAPIKey(context.Background(), store.CreateAPIKeyParams{ClientID: client.ID, Prefix: plain.Prefix, SecretHash: apikey.Digest(hmacSecret, plain.Value)}); err != nil {
		t.Fatal(err)
	}
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
	return gatewayDatabaseSeed{clientKey: plain.Value, clientID: client.ID, modelPoolID: pool.ID}
}

func gatewayPOST(t *testing.T, endpoint, key, parentRequestID, body string) *http.Response {
	t.Helper()
	request, err := http.NewRequest(http.MethodPost, endpoint, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+key)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-Request-Id", parentRequestID)
	response, err := (&http.Client{Timeout: 3 * time.Second}).Do(request)
	if err != nil {
		t.Fatal(err)
	}
	return response
}

func gatewayGET(endpoint, username, password string) ([]byte, int, error) {
	request, err := http.NewRequest(http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, 0, err
	}
	if username != "" {
		request.SetBasicAuth(username, password)
	}
	response, err := (&http.Client{Timeout: 500 * time.Millisecond}).Do(request)
	if err != nil {
		return nil, 0, err
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	return body, response.StatusCode, err
}

func waitForGateway(t *testing.T, timeout time.Duration, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("gateway condition was not met before timeout")
}

func assertGatewayRequestID(t *testing.T, requestID string) {
	t.Helper()
	if !validGatewayRequestID(requestID) {
		t.Fatalf("gateway request ID %q is not 16-byte lowercase hex", requestID)
	}
}

func validGatewayRequestID(requestID string) bool {
	if len(requestID) != 32 {
		return false
	}
	for index := 0; index < len(requestID); index++ {
		character := requestID[index]
		if (character < '0' || character > '9') && (character < 'a' || character > 'f') {
			return false
		}
	}
	return true
}

func analyticsHTMLRequestRows(body []byte) (map[string][]string, []string, error) {
	document, err := html.Parse(bytes.NewReader(body))
	if err != nil {
		return nil, nil, err
	}
	table := findHTMLElement(document, "table", "request-table")
	if table == nil {
		return nil, nil, errors.New("analytics request table is missing")
	}
	rows := make(map[string][]string)
	order := make([]string, 0)
	var visit func(*html.Node) error
	visit = func(node *html.Node) error {
		if node.Type == html.ElementNode && node.Data == "tr" {
			requestIDNode := findHTMLElement(node, "strong", "request-id")
			if requestIDNode != nil {
				requestID := normalizedHTMLText(requestIDNode)
				cells := directHTMLChildren(node, "td")
				if len(cells) != 12 {
					return fmt.Errorf("analytics request %q has %d cells, want 12", requestID, len(cells))
				}
				rows[requestID] = []string{
					normalizedHTMLText(cells[9]), normalizedHTMLText(cells[10]), normalizedHTMLText(cells[11]),
				}
				order = append(order, requestID)
			}
		}
		for child := node.FirstChild; child != nil; child = child.NextSibling {
			if err := visit(child); err != nil {
				return err
			}
		}
		return nil
	}
	if err := visit(table); err != nil {
		return nil, nil, err
	}
	return rows, order, nil
}

func findHTMLElement(node *html.Node, tag, class string) *html.Node {
	if node.Type == html.ElementNode && node.Data == tag && htmlHasClass(node, class) {
		return node
	}
	for child := node.FirstChild; child != nil; child = child.NextSibling {
		if found := findHTMLElement(child, tag, class); found != nil {
			return found
		}
	}
	return nil
}

func htmlHasClass(node *html.Node, class string) bool {
	for _, attribute := range node.Attr {
		if attribute.Key == "class" {
			for _, candidate := range strings.Fields(attribute.Val) {
				if candidate == class {
					return true
				}
			}
		}
	}
	return false
}

func directHTMLChildren(node *html.Node, tag string) []*html.Node {
	children := make([]*html.Node, 0)
	for child := node.FirstChild; child != nil; child = child.NextSibling {
		if child.Type == html.ElementNode && child.Data == tag {
			children = append(children, child)
		}
	}
	return children
}

func normalizedHTMLText(node *html.Node) string {
	var text strings.Builder
	var visit func(*html.Node)
	visit = func(current *html.Node) {
		if current.Type == html.TextNode {
			text.WriteString(current.Data)
		}
		for child := current.FirstChild; child != nil; child = child.NextSibling {
			visit(child)
		}
	}
	visit(node)
	return strings.Join(strings.Fields(text.String()), " ")
}

func assertSensitiveArtifactsAbsent(t *testing.T, artifacts map[string][]byte, sentinels []string) {
	t.Helper()
	for name, contents := range artifacts {
		for _, sentinel := range sentinels {
			if bytes.Contains(contents, []byte(sentinel)) {
				t.Fatalf("%s contains sensitive body sentinel %q", name, sentinel)
			}
		}
	}
}

func assertSensitiveSQLiteFilesAbsent(t *testing.T, phase, databasePath string, sentinels []string) {
	t.Helper()
	for _, suffix := range []string{"", "-wal"} {
		contents, err := os.ReadFile(databasePath + suffix)
		if err != nil {
			if suffix == "-wal" && os.IsNotExist(err) {
				continue
			}
			t.Fatalf("%s: read SQLite%s: %v", phase, suffix, err)
		}
		for _, sentinel := range sentinels {
			if bytes.Contains(contents, []byte(sentinel)) {
				t.Fatalf("%s: SQLite%s contains sensitive body sentinel %q", phase, suffix, sentinel)
			}
		}
	}
}

func assertUsageRow(t *testing.T, row analytics.RequestRecord, input, output int64, cacheRead *int64) {
	t.Helper()
	if !row.UsageAvailable || row.HTTPStatus != http.StatusOK || row.InputTokens == nil || *row.InputTokens != input ||
		row.OutputTokens == nil || *row.OutputTokens != output || !reflect.DeepEqual(row.CacheReadTokens, cacheRead) {
		t.Fatalf("usage row = %+v, want input=%d output=%d cache=%v", row, input, output, cacheRead)
	}
}

func mapLookup(values map[string]string) func(string) (string, bool) {
	return func(key string) (string, bool) {
		value, ok := values[key]
		return value, ok
	}
}

type keyUsageStoreStub struct {
	keyID  int64
	usedAt time.Time
}

func (s *keyUsageStoreStub) TouchKeyLastUsed(_ context.Context, keyID int64, usedAt time.Time) error {
	s.keyID, s.usedAt = keyID, usedAt
	return nil
}

type keyUsageRegistryStub struct {
	keyID  int64
	usedAt time.Time
}

type lifecycleRecorderStub struct {
	done     chan struct{}
	closeErr error
}

func (r *lifecycleRecorderStub) Close(context.Context) error { return r.closeErr }
func (r *lifecycleRecorderStub) Done() <-chan struct{}       { return r.done }

type closeTrackingStore struct{ closed chan struct{} }

func (s *closeTrackingStore) Close() error {
	close(s.closed)
	return nil
}

type shutdownServerStub struct {
	stopped  chan struct{}
	stopOnce sync.Once
	shutdown func(context.Context) error
}

func (s *shutdownServerStub) Serve(net.Listener) error {
	<-s.stopped
	return http.ErrServerClosed
}

func (s *shutdownServerStub) Shutdown(ctx context.Context) error {
	return s.shutdown(ctx)
}

func (s *shutdownServerStub) Close() error {
	s.stopOnce.Do(func() { close(s.stopped) })
	return nil
}

func (s *keyUsageRegistryStub) MarkKeyUsed(keyID int64, usedAt time.Time) bool {
	s.keyID, s.usedAt = keyID, usedAt
	return true
}

func TestNonStreamingDefaultDelayedHeaders(t *testing.T) {
	if os.Getenv("LLMGW_TEST_LONG_HEADERS") != "1" {
		t.Skip("set LLMGW_TEST_LONG_HEADERS=1")
	}
	var attempts atomic.Int64
	fake := fakevllm.New().Handler()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/completions" {
			attempts.Add(1)
			select {
			case <-r.Context().Done():
				return
			case <-time.After(45 * time.Second):
			}
			w.Header().Set("Content-Type", "application/json")
			io.WriteString(w, `{"id":"cmpl-1","object":"text_completion","model":"fake-model","choices":[{"text":"done","index":0,"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)
			return
		}
		fake.ServeHTTP(w, r)
	}))
	defer upstream.Close()
	path := filepath.Join(t.TempDir(), "long.db")
	seed := seedGatewayDatabaseDetails(t, path, upstream.URL, []byte(strings.Repeat("h", 32)))
	env := validEnvironment(path)
	env["LLMGW_RECOVERY_AFTER"] = "1"
	env["LLMGW_HEALTH_INTERVAL"] = "100ms"
	cfg, err := config.Load(mapLookup(env))
	if err != nil {
		t.Fatal(err)
	}
	app, err := newGatewayApplication(context.Background(), cfg, mapLookup(env), io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close(context.Background())
	server := httptest.NewServer(app.handler)
	defer server.Close()
	waitForGateway(t, 5*time.Second, func() bool {
		return app.manager.PoolSnapshot(seed.modelPoolID, time.Now()).AvailableBackends > 0
	})
	req, _ := http.NewRequest("POST", server.URL+"/v1/completions", strings.NewReader(`{"model":"qwen","prompt":"hi"}`))
	req.Header.Set("Authorization", "Bearer "+seed.clientKey)
	res, err := (&http.Client{Timeout: 60 * time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil || res.StatusCode != 200 || !bytes.Contains(body, []byte("done")) || attempts.Load() != 1 {
		t.Fatalf("%v status %d attempts %d %s", err, res.StatusCode, attempts.Load(), body)
	}
	w := httptest.NewRecorder()
	app.handler.ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if !strings.Contains(w.Body.String(), `llmgw_response_header_timeout_retries_total{mode="non_streaming"} 0`) {
		t.Fatal("expected zero retries")
	}
	t.Log("one execution, zero retries")
}

func TestHeaderPolicyStartup(t *testing.T) {
	for _, tc := range []struct {
		global, partial, full bool
		pools                 int
	}{{false, false, false, 1}, {true, false, false, 0}, {true, true, false, 1}, {true, true, true, 1}} {
		env := validEnvironment("test.db")
		if tc.global {
			env["LLMGW_RESPONSE_HEADER_TIMEOUT_RETRIES"] = "0"
			env["LLMGW_RESPONSE_HEADER_TIMEOUT"] = "40s"
		}
		if tc.partial {
			env["LLMGW_STREAMING_RESPONSE_HEADER_TIMEOUT"] = "10s"
			env["LLMGW_NON_STREAMING_RESPONSE_HEADER_TIMEOUT_RETRIES"] = "2"
		}
		if tc.full {
			env["LLMGW_NON_STREAMING_RESPONSE_HEADER_TIMEOUT"] = "10s"
			env["LLMGW_STREAMING_RESPONSE_HEADER_TIMEOUT_RETRIES"] = "1"
		}
		cfg, err := config.Load(mapLookup(env))
		if err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		app := gatewayApplication{transport: &http.Transport{ResponseHeaderTimeout: cfg.ResponseHeaderTimeout}}
		app.inferenceProxy(cfg, observability.NewMetrics(), slog.New(slog.NewJSONHandler(&out, nil)))
		log := out.String()
		if len(app.inferencePools) != tc.pools || strings.Count(log, "inference header policy") != 1 || strings.Contains(log, env["LLMGW_ADMIN_PASSWORD"]) || strings.Contains(log, "WARN") != (tc.global && !tc.full) {
			t.Fatalf("pools %d log %s", len(app.inferencePools), log)
		}
		if tc.partial && !tc.full && !strings.Contains(log, `["streaming.LLMGW_RESPONSE_HEADER_TIMEOUT_RETRIES","non_streaming.LLMGW_RESPONSE_HEADER_TIMEOUT"]`) {
			t.Fatal(log)
		}
	}
}

func TestCommandRejectsUnknownArgumentsAndSQLiteSplitModes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "never-created.db")
	env := map[string]string{
		"LLMGW_DATABASE_DRIVER": "sqlite", "LLMGW_DATABASE_PATH": path,
		"LLMGW_ADMIN_USERNAME": "operator", "LLMGW_ADMIN_PASSWORD": "valid-test-password",
		"LLMGW_API_KEY_HMAC_SECRET": strings.Repeat("x", 32),
	}
	for _, args := range [][]string{
		{"serve"}, {"serve", "--schema=auto"}, {"migrate", "down"},
		{"healthcheck", "extra"}, {"unknown"}, {"serve", "--schema=verify"}, {"migrate"},
	} {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		err := runCommand(ctx, args, mapLookup(env), io.Discard, io.Discard)
		cancel()
		if err == nil || !(strings.Contains(err.Error(), "usage:") || strings.Contains(err.Error(), "requires")) {
			t.Errorf("args %v: unexpected result %v", args, err)
		}
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("unexpected SQLite state: %v", err)
	}
}

func TestMigrationCommandRequiresDedicatedURLAndRedactsErrors(t *testing.T) {
	for _, raw := range []string{"", "invalid-secret", "postgres://user:secret@host/db?sslmode=invalid"} {
		env := map[string]string{"LLMGW_DATABASE_URL": "postgres://localhost/runtime", "LLMGW_DATABASE_MIGRATION_URL": raw}
		var output bytes.Buffer
		err := runCommand(context.Background(), []string{"migrate"}, mapLookup(env), &output, &output)
		if err == nil || strings.Contains(output.String()+err.Error(), "secret") {
			t.Fatal("expected sanitized migration failure")
		}
		if raw == "" && !strings.Contains(err.Error(), "LLMGW_DATABASE_MIGRATION_URL") {
			t.Fatal("migrator must not fall back to runtime URL")
		}
	}
}

func TestVerifyRejectsExplicitMigrationCredentials(t *testing.T) {
	env := validEnvironment(filepath.Join(t.TempDir(), "unused.db"))
	env["LLMGW_DATABASE_DRIVER"] = "postgres"
	env["LLMGW_DATABASE_URL"] = "postgres://localhost/runtime"
	env["LLMGW_DATABASE_MIGRATION_URL"] = "postgres://owner:secret@localhost/runtime"
	err := runCommand(context.Background(), []string{"serve", "--schema=verify"}, mapLookup(env), io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "remove LLMGW_DATABASE_MIGRATION_URL") || strings.Contains(err.Error(), "secret") {
		t.Fatal("verified server must reject an explicit migrator URL without exposing it")
	}
}
