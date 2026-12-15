package gateway_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rislanov/vllm-priority-gateway/internal/apikey"
	"github.com/rislanov/vllm-priority-gateway/internal/coordination"
	coordlocal "github.com/rislanov/vllm-priority-gateway/internal/coordination/local"
	"github.com/rislanov/vllm-priority-gateway/internal/domain"
	"github.com/rislanov/vllm-priority-gateway/internal/fakevllm"
	"github.com/rislanov/vllm-priority-gateway/internal/gateway"
	"github.com/rislanov/vllm-priority-gateway/internal/monitor"
	"github.com/rislanov/vllm-priority-gateway/internal/pressure"
	"github.com/rislanov/vllm-priority-gateway/internal/proxy"
	"github.com/rislanov/vllm-priority-gateway/internal/routing"
)

func TestPublicationReplacementRetainsInflightAndRoutesToNewWorker(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	oldServer := httptest.NewServer(fakevllm.New().Handler())
	defer oldServer.Close()
	var inference, tokenization atomic.Int32
	fake := fakevllm.New().Handler()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/tokenize":
			tokenization.Add(1)
			io.WriteString(w, `{"count":1,"tokens":[1]}`)
		case "/v1/completions":
			inference.Add(1)
			io.WriteString(w, `{"choices":[]}`)
		default:
			fake.ServeHTTP(w, r)
		}
	}))
	defer server.Close()
	m := monitor.NewManager(ctx, monitor.Options{HTTPClient: server.Client(), HealthInterval: time.Hour, HealthTimeout: time.Second, MetricsInterval: 10 * time.Millisecond, MetricsTimeout: time.Second, StaleAfter: time.Minute, UnhealthyAfter: 1, RecoveryAfter: 1, EWMAWindow: time.Second, BusyThreshold: .7, SaturatedThreshold: 1, Limits: pressure.Limits{QueueSoft: 2, KVSoft: .8, KVHard: .95}})
	defer m.Shutdown()
	old := domain.Backend{ID: 4, Revision: 1, ModelPoolID: 3, Name: "gpu", Enabled: true, BaseURL: oldServer.URL, CapacityHint: 1, RunningSoftLimit: 8}
	next := old
	next.Revision++
	next.BaseURL = server.URL
	if err := m.Reconcile([]domain.Backend{old}); err != nil {
		t.Fatal(err)
	}
	finish, ok := m.AcquireBackend(old, time.Now())
	if !ok {
		t.Fatal("old backend unavailable")
	}
	secret := []byte(strings.Repeat("s", 32))
	raw := "llmgw_abcdefghijklmnopqrstuvwxyz012345"
	client := domain.Client{ID: 1, Name: "client", Enabled: true, PriorityClass: domain.PriorityHigh, MaxConcurrency: 2}
	key := domain.APIKey{ID: 2, ClientID: 1, Prefix: raw[:12], SecretHash: apikey.Digest(secret, raw)}
	pool := domain.ModelPool{ID: 3, PublicModelName: "public", UpstreamModelName: "upstream", Enabled: true}
	provider := &mutableSnapshotProvider{}
	provider.Set(testSnapshot(client, key, pool, []domain.Backend{old}))
	selected, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 2)
	go func() {
		done <- m.ReconcileCurrent(func() []domain.Backend {
			backends := provider.Snapshot().BackendsByPool[pool.ID]
			close(selected)
			select {
			case <-release:
			case <-ctx.Done():
			}
			return backends
		})
	}()
	select {
	case <-selected:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	snapshot := testSnapshot(client, key, pool, []domain.Backend{next})
	snapshot.Revision++
	provider.Set(snapshot)
	started := make(chan struct{})
	go func() {
		close(started)
		done <- m.ReconcileCurrent(func() []domain.Backend { return provider.Snapshot().BackendsByPool[pool.ID] })
	}()
	<-started
	close(release)
	for range 2 {
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if _, ok := m.BackendHealth(next, time.Now()); !ok {
		t.Fatal("new worker absent immediately after publication")
	}
	if _, ok := m.AcquireBackend(old, time.Now()); ok {
		t.Fatal("old backend still eligible")
	}
	// Allow the new worker's first probe and pool observation. No subsequent configuration poll runs.
	for m.PoolSnapshot(pool.ID, time.Now()).AvailableBackends != 1 {
		select {
		case <-ctx.Done():
			t.Fatalf("worker never ready %+v", m.Snapshot(next.ID, time.Now()))
		case <-time.After(time.Millisecond):
		}
	}
	policy := coordination.DefaultTokenizationPolicy()
	transport := proxy.New(server.Client())
	service := gateway.New(gateway.Dependencies{Registry: provider, HMACSecret: secret, Runtime: m,
		Router: routing.NewWithSessionAffinity(.02, 1, routing.FixedSource(0)), Forwarder: transport,
		Tokenization: coordlocal.NewTokenizationCoordinator(policy, time.Now), TokenizationPolicy: policy, TokenizationForwarder: transport, TokenizationHealthMaxAge: time.Minute})
	request := gateway.ForwardRequest{RequestID: "inference", Method: "POST", Path: "/v1/completions", Headers: make(http.Header), APIKey: raw, Body: []byte(`{"model":"public","prompt":"synthetic"}`)}
	result, reservation, err := service.Forward(ctx, httptest.NewRecorder(), request)
	service.ResponseComplete(reservation)
	if err != nil || result.Status != 200 || inference.Load() != 1 {
		t.Fatalf("inference %+v error %+v", result, err)
	}
	request.RequestID, request.Path = "tokenization", "/tokenize"
	result, err = service.Tokenize(ctx, httptest.NewRecorder(), request)
	if err != nil || result.Status != 200 || tokenization.Load() != 1 {
		t.Fatalf("tokenization %+v error %+v", result, err)
	}
	if n := m.Snapshot(next.ID, time.Now()).GatewayInflight; n != 1 {
		t.Fatalf("old inflight = %d", n)
	}
	m.Shutdown()
	if _, ok := m.BackendHealth(next, time.Now()); ok {
		t.Fatal("tokenization available after shutdown")
	}
	if _, ok := m.AcquireBackend(next, time.Now()); ok {
		t.Fatal("inference available after shutdown")
	}
	if n := m.Snapshot(next.ID, time.Now()).GatewayInflight; n != 1 {
		t.Fatalf("shutdown lost %d inflight", n)
	}
	finish(domain.InferenceSuccess)
	finish(domain.InferenceSuccess)
	if n := m.Snapshot(next.ID, time.Now()).GatewayInflight; n != 0 {
		t.Fatalf("inflight leaked %d", n)
	}
}
