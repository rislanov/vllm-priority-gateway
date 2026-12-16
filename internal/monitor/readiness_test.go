package monitor_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/rislanov/vllm-priority-gateway/internal/domain"
	"github.com/rislanov/vllm-priority-gateway/internal/fakevllm"
	"github.com/rislanov/vllm-priority-gateway/internal/gateway"
	"github.com/rislanov/vllm-priority-gateway/internal/httpapi"
	"github.com/rislanov/vllm-priority-gateway/internal/monitor"
	"github.com/rislanov/vllm-priority-gateway/internal/registry"
)

type readinessRegistry struct{ snapshot *registry.Snapshot }

func (r readinessRegistry) Snapshot() *registry.Snapshot { return r.snapshot }

func TestInferenceReadinessDuringBackendReplacement(t *testing.T) {
	server := httptest.NewServer(fakevllm.New().Handler())
	defer server.Close()
	options := monitorOptions(server.Client())
	options.HealthInterval, options.MetricsInterval = 5*time.Millisecond, 5*time.Millisecond
	manager := monitor.NewManager(t.Context(), options)
	defer manager.Shutdown()
	a, b := testBackend(server.URL, 1, 10), testBackend(server.URL, 2, 20)
	reconcile := func() {
		t.Helper()
		if err := manager.Reconcile([]domain.Backend{a, b}); err != nil {
			t.Fatal(err)
		}
		for _, id := range []int64{10, 20} {
			waitPoolRuntime(t, manager, id, func(p domain.PoolRuntime) bool { return p.AvailableBackends == 1 && p.State != domain.PoolUnavailable })
		}
	}
	reconcile()

	// Registry publication can precede worker replacement for the same ID.
	check := func(status, count int) {
		t.Helper()
		reg := readinessRegistry{&registry.Snapshot{
			PoolsByID:      map[int64]domain.ModelPool{10: {ID: 10, Enabled: true}, 20: {ID: 20, Enabled: true}},
			BackendsByPool: map[int64][]domain.Backend{10: {a}, 20: {b}},
		}}
		service := gateway.New(gateway.Dependencies{Registry: reg, Runtime: manager})
		response := httptest.NewRecorder()
		httpapi.NewInferenceReadinessHandler(service).ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/inference-readyz", nil))
		var got gateway.InferenceReadiness
		if err := json.Unmarshal(response.Body.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		if response.Code != status || got.PoolAvailability != count || got.BackendAvailability != count {
			t.Fatalf("readiness = %d %+v, want status %d and %d eligible pools/backends", response.Code, got, status, count)
		}
	}
	check(200, 2)
	a.Revision++
	check(200, 1)
	b.Revision++
	check(503, 0)
	reconcile()
	check(200, 2)
}
