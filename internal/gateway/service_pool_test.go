package gateway_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/rislanov/vllm-priority-gateway/internal/admission"
	"github.com/rislanov/vllm-priority-gateway/internal/apikey"
	"github.com/rislanov/vllm-priority-gateway/internal/coordination"
	"github.com/rislanov/vllm-priority-gateway/internal/coordination/contracttest"
	"github.com/rislanov/vllm-priority-gateway/internal/coordination/local"
	"github.com/rislanov/vllm-priority-gateway/internal/domain"
	"github.com/rislanov/vllm-priority-gateway/internal/gateway"
	"github.com/rislanov/vllm-priority-gateway/internal/observability"
	"github.com/rislanov/vllm-priority-gateway/internal/proxy"
	"github.com/rislanov/vllm-priority-gateway/internal/registry"
	"github.com/rislanov/vllm-priority-gateway/internal/routing"
)

var poolTestNow = time.Unix(1_700_000_000, 0).UTC()

type unavailableAdmission struct{}

func (unavailableAdmission) Acquire(context.Context, coordination.AdmissionRequest) (coordination.AdmissionDecision, error) {
	return coordination.AdmissionDecision{Reason: coordination.ReasonCoordinationUnavailable}, errors.New("offline")
}
func (unavailableAdmission) Renew(context.Context, []coordination.LeaseIdentity) ([]coordination.RenewResult, error) {
	return nil, errors.New("offline")
}
func (unavailableAdmission) Complete(context.Context, []coordination.LeaseCompletion) ([]coordination.CompleteResult, error) {
	return nil, errors.New("offline")
}
func (unavailableAdmission) Status() coordination.Status {
	return coordination.Status{Backend: "postgres", Degraded: true}
}

type staleAdmission struct{ calls int }

func (f *staleAdmission) Acquire(_ context.Context, _ coordination.AdmissionRequest) (coordination.AdmissionDecision, error) {
	f.calls++
	return coordination.AdmissionDecision{Reason: coordination.ReasonStaleConfiguration}, nil
}
func (f *staleAdmission) Renew(context.Context, []coordination.LeaseIdentity) ([]coordination.RenewResult, error) {
	return nil, nil
}
func (f *staleAdmission) Complete(context.Context, []coordination.LeaseCompletion) ([]coordination.CompleteResult, error) {
	return nil, nil
}
func (f *staleAdmission) Status() coordination.Status { return coordination.Status{Available: true} }

type staleThenAdmit struct{ staleAdmission }

func (f *staleThenAdmit) Acquire(_ context.Context, request coordination.AdmissionRequest) (coordination.AdmissionDecision, error) {
	f.calls++
	if f.calls == 1 {
		return coordination.AdmissionDecision{Reason: coordination.ReasonStaleConfiguration}, nil
	}
	return coordination.AdmissionDecision{Lease: &coordination.LeaseIdentity{
		LeaseID: request.LeaseID, ClientID: request.ClientID, PoolID: request.PoolID, TTL: request.LeaseTTL,
	}}, nil
}

type captureModelForwarder struct {
	streaming bool

	model string
}

func (f *captureModelForwarder) Forward(_ context.Context, _ http.ResponseWriter, request proxy.Request) proxy.Result {
	f.streaming = request.Streaming
	var payload struct {
		Model string `json:"model"`
	}
	_ = json.Unmarshal(request.Body, &payload)
	f.model = payload.Model
	request.Target.Complete(domain.InferenceSuccess)
	return proxy.Result{Status: http.StatusOK}
}

type reloadableSnapshotProvider struct {
	*mutableSnapshotProvider
	reload func()
}

func (p *reloadableSnapshotProvider) Reload(context.Context) error { p.reload(); return nil }

func TestServiceStaleConfigurationReloadsAndReauthenticates(t *testing.T) {
	secret := []byte(strings.Repeat("s", 32))
	rawKey := "llmgw_abcdefghijklmnopqrstuvwxyz012345"
	client := domain.Client{ID: 1, Revision: 1, Name: "client", Enabled: true, PriorityClass: domain.PriorityHigh, MaxConcurrency: 1}
	pool := domain.ModelPool{ID: 10, Revision: 1, PublicModelName: "public-model", UpstreamModelName: "upstream", Enabled: true}
	backend := retryBackend(20, "gpu", "http://gpu.invalid")
	key := domain.APIKey{ID: 2, ClientID: client.ID, Prefix: rawKey[:12], SecretHash: apikey.Digest(secret, rawKey)}
	mutable := &mutableSnapshotProvider{}
	mutable.Set(testSnapshot(client, key, pool, []domain.Backend{backend}))
	provider := &reloadableSnapshotProvider{mutableSnapshotProvider: mutable}
	provider.reload = func() {
		updated := testSnapshot(client, key, pool, []domain.Backend{backend})
		revoked := poolTestNow
		values := updated.KeyCandidates[key.Prefix]
		values[0].RevokedAt = &revoked
		updated.KeyCandidates[key.Prefix] = values
		updated.Revision = 2
		mutable.Set(updated)
	}
	runtime := newPoolRuntime(domain.PoolRuntime{PoolID: pool.ID, State: domain.PoolNormal, AvailableBackends: 1}, []domain.BackendRuntime{{BackendID: backend.ID, Healthy: true, MetricsFresh: true, CircuitAvailable: true}})
	coordinator := &staleAdmission{}
	service := gateway.New(gateway.Dependencies{Registry: provider, HMACSecret: secret, Admission: coordinator, Emergency: coordination.NewEmergencyAdmission(1, 1), ReplicaID: uuid.New(), LeaseTTL: time.Minute, Runtime: runtime, Router: routing.NewWithSessionAffinity(.02, 1, routing.FixedSource(0)), Forwarder: &poolCompletionForwarder{}, Now: func() time.Time { return poolTestNow }})
	_, _, apiErr := service.Forward(context.Background(), httptest.NewRecorder(), gateway.ForwardRequest{Method: http.MethodPost, Path: "/v1/completions", Headers: make(http.Header), Body: []byte(`{"model":"public-model"}`), APIKey: rawKey})
	if apiErr == nil || apiErr.Code != "invalid_api_key" {
		t.Fatalf("stale reload response=%+v", apiErr)
	}
	if coordinator.calls != 1 {
		t.Fatalf("coordinator calls=%d, revoked key should not retry admission", coordinator.calls)
	}
}

func TestServiceStaleConfigurationRebuildsUpstreamPayload(t *testing.T) {
	secret := []byte(strings.Repeat("s", 32))
	rawKey := "llmgw_abcdefghijklmnopqrstuvwxyz012345"
	client := domain.Client{ID: 1, Revision: 1, Name: "client", Enabled: true, PriorityClass: domain.PriorityHigh, MaxConcurrency: 1}
	pool := domain.ModelPool{ID: 10, Revision: 1, PublicModelName: "public-model", UpstreamModelName: "old-upstream", Enabled: true}
	key := domain.APIKey{ID: 2, ClientID: client.ID, Prefix: rawKey[:12], SecretHash: apikey.Digest(secret, rawKey)}
	backend := retryBackend(20, "gpu-20", "http://gpu-20.invalid")
	mutable := &mutableSnapshotProvider{}
	mutable.Set(testSnapshot(client, key, pool, []domain.Backend{backend}))
	provider := &reloadableSnapshotProvider{mutableSnapshotProvider: mutable}
	provider.reload = func() {
		pool.UpstreamModelName = "new-upstream"
		pool.Revision = 2
		updated := testSnapshot(client, key, pool, []domain.Backend{backend})
		updated.Revision = 2
		mutable.Set(updated)
	}
	runtime := newPoolRuntime(domain.PoolRuntime{PoolID: pool.ID, State: domain.PoolNormal, AvailableBackends: 1}, []domain.BackendRuntime{{BackendID: backend.ID, Healthy: true, MetricsFresh: true, CircuitAvailable: true}})
	forwarder := &captureModelForwarder{}
	service := gateway.New(gateway.Dependencies{
		Registry: provider, HMACSecret: secret, Admission: &staleThenAdmit{},
		Runtime: runtime, Router: routing.NewWithSessionAffinity(.02, 1, routing.FixedSource(0)), Forwarder: forwarder,
		Now: func() time.Time { return poolTestNow },
	})
	_, _, apiErr := service.Forward(context.Background(), httptest.NewRecorder(), gateway.ForwardRequest{
		Method: http.MethodPost, Path: "/v1/completions", Headers: make(http.Header), Body: []byte(`{"model":"public-model","stream":true}`), APIKey: rawKey,
	})
	if apiErr != nil {
		t.Fatal(apiErr)
	}
	if !forwarder.streaming {
		t.Fatal("streaming mode lost during forwarding")
	}
	if forwarder.model != "new-upstream" {
		t.Fatalf("forwarded model = %q after refresh, want new-upstream", forwarder.model)
	}
}

func TestServiceTracksAndRenewsActiveAdmissionLease(t *testing.T) {
	clock := contracttest.NewClock(poolTestNow)
	coordinator := local.NewAdmissionCoordinator(clock.Now)
	leases := coordination.NewLeaseManager(context.Background(), coordinator, coordination.LeaseManagerOptions{RenewTicks: make(chan time.Time)})
	defer leases.Close()

	secret := []byte(strings.Repeat("s", 32))
	rawKey := "llmgw_abcdefghijklmnopqrstuvwxyz012345"
	client := domain.Client{ID: 1, Name: "client", Enabled: true, PriorityClass: domain.PriorityHigh, MaxConcurrency: 1}
	pool := domain.ModelPool{ID: 10, PublicModelName: "public-model", UpstreamModelName: "upstream-model", Enabled: true, MaxGatewayInflight: 1}
	key := domain.APIKey{ID: 2, ClientID: client.ID, Prefix: rawKey[:12], SecretHash: apikey.Digest(secret, rawKey)}
	backend := retryBackend(20, "gpu-20", "http://gpu-20.invalid")
	provider := &mutableSnapshotProvider{}
	provider.Set(testSnapshot(client, key, pool, []domain.Backend{backend}))
	runtime := newPoolRuntime(domain.PoolRuntime{PoolID: pool.ID, State: domain.PoolNormal, AvailableBackends: 1}, []domain.BackendRuntime{{BackendID: backend.ID, Healthy: true, MetricsFresh: true, CircuitAvailable: true}})
	forwarder := newPoolBlockingForwarder()
	defer forwarder.releaseAll()
	service := gateway.New(gateway.Dependencies{
		Registry: provider, HMACSecret: secret, Runtime: runtime,
		Router: routing.NewWithSessionAffinity(.02, 1, routing.FixedSource(0)), Forwarder: forwarder,
		Now: clock.Now, Admission: coordinator, Leases: leases, ReplicaID: uuid.New(), LeaseTTL: time.Minute,
	})
	request := gateway.ForwardRequest{Method: http.MethodPost, Path: "/v1/completions", Headers: make(http.Header), Body: []byte(`{"model":"public-model"}`), APIKey: rawKey}

	first := forwardPoolAsync(service, context.Background(), request)
	forwarder.waitStarted(t)
	if got := leases.ActiveCount(); got != 1 {
		t.Fatalf("active request lease handles = %d, want 1", got)
	}

	clock.Add(40 * time.Second)
	if err := leases.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	clock.Add(30 * time.Second)
	second := forwardPoolAsync(service, context.Background(), request)
	select {
	case <-forwarder.started:
		t.Error("second upstream request admitted while the first lease should still be active")
	case result := <-second:
		if result.apiErr == nil || result.apiErr.HTTPStatus != http.StatusTooManyRequests {
			t.Errorf("second request result = %+v, want 429", result)
		}
		forwarder.releaseAll()
		<-first
		return
	case <-time.After(time.Second):
		t.Error("second request did not make progress")
	}
	forwarder.releaseAll()
	<-first
	<-second
}

func TestServiceEmergencyAdmissionIsLimitedToCriticalAndHigh(t *testing.T) {
	forwarder := newPoolBlockingForwarder()
	service, request, _ := newPoolService(t, poolServiceOptions{priority: domain.PriorityHigh, forwarder: forwarder, coordinator: unavailableAdmission{}, emergency: coordination.NewEmergencyAdmission(1, 1)})
	firstDone := forwardPoolAsync(service, context.Background(), request)
	forwarder.waitStarted(t)
	second := <-forwardPoolAsync(service, context.Background(), request)
	if second.apiErr == nil || second.apiErr.HTTPStatus != http.StatusServiceUnavailable {
		t.Fatalf("second=%+v", second.apiErr)
	}
	forwarder.releaseAll()
	if first := <-firstDone; first.apiErr != nil {
		t.Fatalf("first=%+v", first.apiErr)
	}

	normal, normalRequest, _ := newPoolService(t, poolServiceOptions{priority: domain.PriorityNormal, coordinator: unavailableAdmission{}, emergency: coordination.NewEmergencyAdmission(1, 1)})
	_, _, apiErr := normal.Forward(context.Background(), httptest.NewRecorder(), normalRequest)
	if apiErr == nil || apiErr.HTTPStatus != http.StatusServiceUnavailable {
		t.Fatalf("normal outage response=%+v", apiErr)
	}
}

func TestServicePublishesEmergencyAdmissionMetricsFromRealDecisions(t *testing.T) {
	metrics := observability.NewMetrics()
	forwarder := newPoolBlockingForwarder()
	service, request, _ := newPoolService(t, poolServiceOptions{
		priority: domain.PriorityHigh, forwarder: forwarder, coordinator: unavailableAdmission{},
		emergency: coordination.NewEmergencyAdmission(1, 1), observer: metrics,
	})
	first := forwardPoolAsync(service, context.Background(), request)
	forwarder.waitStarted(t)
	second := <-forwardPoolAsync(service, context.Background(), request)
	if second.apiErr == nil || second.apiErr.HTTPStatus != http.StatusServiceUnavailable {
		forwarder.releaseAll()
		<-first
		t.Fatalf("second emergency request = %+v, want 503", second.apiErr)
	}
	forwarder.releaseAll()
	<-first

	response := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	text := response.Body.String()
	for _, sample := range []string{
		`llmgw_coordination_emergency_total{outcome="admitted",priority_class="high"} 1`,
		`llmgw_coordination_emergency_total{outcome="rejected",priority_class="high"} 1`,
	} {
		if !strings.Contains(text, sample) {
			t.Fatalf("emergency metrics missing %q:\n%s", sample, text)
		}
	}
}

func TestServiceKeepsNormalClosedUntilRecoveryBarrierAndUsesEmergencyForHigh(t *testing.T) {
	for _, test := range []struct {
		name       string
		priority   domain.PriorityClass
		wantStatus int
	}{
		{name: "normal remains closed", priority: domain.PriorityNormal, wantStatus: http.StatusServiceUnavailable},
		{name: "high uses emergency", priority: domain.PriorityHigh, wantStatus: http.StatusOK},
	} {
		t.Run(test.name, func(t *testing.T) {
			coordinator := &staleAdmission{}
			service, request, _ := newPoolService(t, poolServiceOptions{
				priority: test.priority, coordinator: coordinator, emergency: coordination.NewEmergencyAdmission(1, 1),
				coordinationReady: func() bool { return false },
			})
			result, _, apiErr := service.Forward(context.Background(), httptest.NewRecorder(), request)
			status := result.Status
			if apiErr != nil {
				status = apiErr.HTTPStatus
			}
			if status != test.wantStatus || coordinator.calls != 0 {
				t.Fatalf("status=%d error=%+v coordinatorCalls=%d", status, apiErr, coordinator.calls)
			}
		})
	}
}

func TestInferenceReadinessRequiresEmergencyCapacityWhileCoordinationIsDown(t *testing.T) {
	high, _, _ := newPoolService(t, poolServiceOptions{priority: domain.PriorityHigh, coordinator: unavailableAdmission{}, emergency: coordination.NewEmergencyAdmission(0, 1)})
	if got := high.InferenceReadiness(); got.Status != "ready" {
		t.Fatalf("high readiness=%+v", got)
	}
	normal, _, _ := newPoolService(t, poolServiceOptions{priority: domain.PriorityNormal, coordinator: unavailableAdmission{}, emergency: coordination.NewEmergencyAdmission(1, 1)})
	if got := normal.InferenceReadiness(); got.Status != "unavailable" {
		t.Fatalf("normal readiness=%+v", got)
	}
}

func TestServicePoolMaxInflightRejectsSecondAndReleasesAfterCompletion(t *testing.T) {
	forwarder := newPoolBlockingForwarder()
	service, request, runtime := newPoolService(t, poolServiceOptions{
		maximum: 1, priority: domain.PriorityHigh, forwarder: forwarder,
	})
	firstDone := forwardPoolAsync(service, context.Background(), request)
	forwarder.waitStarted(t)

	secondDone := forwardPoolAsync(service, context.Background(), request)
	second := waitPoolResult(t, secondDone, forwarder.releaseAll)
	if second.apiErr == nil || second.apiErr.HTTPStatus != http.StatusTooManyRequests || second.apiErr.Code != "gateway_overloaded" || second.apiErr.RetryAfter <= 0 {
		t.Fatalf("second request API error = %+v, want bounded 429 with Retry-After", second.apiErr)
	}
	if second.apiErr.DecisionReason != gateway.DecisionPoolInflightLimit {
		t.Fatalf("second request reason = %q, want %q", second.apiErr.DecisionReason, gateway.DecisionPoolInflightLimit)
	}
	if got := runtime.PoolInflight(); got != 1 {
		t.Fatalf("pool inflight while first request blocks = %d, want 1", got)
	}

	forwarder.releaseAll()
	first := <-firstDone
	if first.apiErr != nil || first.result.Status != http.StatusOK {
		t.Fatalf("first request result=%+v API error=%+v", first.result, first.apiErr)
	}
	if got := runtime.PoolInflight(); got != 0 {
		t.Fatalf("pool inflight after completion = %d, want 0", got)
	}
}

func TestServiceCoordinatedPoolLimitPreservesDecisionTelemetry(t *testing.T) {
	forwarder := newPoolBlockingForwarder()
	defer forwarder.releaseAll()
	service, request, _ := newPoolService(t, poolServiceOptions{
		maximum: 1, priority: domain.PriorityHigh, forwarder: forwarder,
		coordinator: local.NewAdmissionCoordinator(func() time.Time { return poolTestNow }),
	})
	first := forwardPoolAsync(service, context.Background(), request)
	forwarder.waitStarted(t)
	second := waitPoolResult(t, forwardPoolAsync(service, context.Background(), request), forwarder.releaseAll)
	forwarder.releaseAll()
	<-first
	if second.apiErr == nil || second.apiErr.Code != "gateway_overloaded" || second.apiErr.DecisionReason != gateway.DecisionPoolInflightLimit {
		t.Fatalf("coordinated pool rejection = %+v", second.apiErr)
	}
}

func TestServicePoolMaxWaitingRejectsBeforePoolAndClientAcquisition(t *testing.T) {
	observer := &backendRecordingObserver{}
	service, request, runtime := newPoolService(t, poolServiceOptions{
		maximum: 2, maxWaiting: 5, totalWaiting: 5, priority: domain.PriorityCritical,
		forwarder: &poolCompletionForwarder{}, observer: observer,
	})

	_, _, apiErr := service.Forward(context.Background(), httptest.NewRecorder(), request)
	if apiErr == nil || apiErr.HTTPStatus != http.StatusTooManyRequests || apiErr.Code != "gateway_overloaded" || apiErr.RetryAfter <= 0 {
		t.Fatalf("waiting rejection API error = %+v, want bounded 429 with Retry-After", apiErr)
	}
	if apiErr.DecisionReason != gateway.DecisionPoolWaitingLimit {
		t.Fatalf("waiting rejection reason = %q, want %q", apiErr.DecisionReason, gateway.DecisionPoolWaitingLimit)
	}
	if got := runtime.PoolAcquisitions(); got != 0 {
		t.Fatalf("pool acquisitions after waiting rejection = %d, want 0", got)
	}
	event := observer.Event()
	if event.QueueOutcome != gateway.QueueRejected || event.QueueWait < 0 {
		t.Fatalf("waiting rejection queue telemetry = outcome %q wait %s", event.QueueOutcome, event.QueueWait)
	}
	if event.DecisionReason != gateway.DecisionPoolWaitingLimit {
		t.Fatalf("waiting rejection event reason = %q, want %q", event.DecisionReason, gateway.DecisionPoolWaitingLimit)
	}
}

func TestServiceRevalidatesMaxGatewayInflightAfterConcurrentPoolUpdate(t *testing.T) {
	updatedPool := domain.ModelPool{
		ID: 10, PublicModelName: "public-model", UpstreamModelName: "upstream-model", Enabled: true,
		MaxGatewayInflight: 1,
	}
	service, request, runtime := newPoolService(t, poolServiceOptions{
		priority: domain.PriorityHigh, forwarder: &poolCompletionForwarder{},
		publishPoolOnSnapshot: &updatedPool,
	})
	heldRelease, ok := runtime.AcquirePool(updatedPool.ID, 0)
	if !ok {
		t.Fatal("failed to establish existing pool lease")
	}

	_, _, apiErr := service.Forward(context.Background(), httptest.NewRecorder(), request)
	if apiErr == nil || apiErr.HTTPStatus != http.StatusTooManyRequests || apiErr.Code != "gateway_overloaded" {
		heldRelease()
		t.Fatalf("concurrent max-inflight update API error = %+v, want pool-safety 429", apiErr)
	}
	if got := runtime.PoolAcquisitions(); got != 2 {
		heldRelease()
		t.Fatalf("pool acquisitions = %d, want existing plus one provisional lease", got)
	}
	if got := runtime.PoolInflight(); got != 1 {
		heldRelease()
		t.Fatalf("pool inflight after stale provisional release = %d, want existing lease only", got)
	}
	heldRelease()
	if got := runtime.PoolInflight(); got != 0 {
		t.Fatalf("pool inflight after existing lease release = %d, want 0", got)
	}
}

func TestServiceRevalidatesMaxWaitingAfterConcurrentPoolUpdate(t *testing.T) {
	updatedPool := domain.ModelPool{
		ID: 10, PublicModelName: "public-model", UpstreamModelName: "upstream-model", Enabled: true,
		MaxWaiting: 1,
	}
	service, request, runtime := newPoolService(t, poolServiceOptions{
		totalWaiting: 1, priority: domain.PriorityHigh, forwarder: &poolCompletionForwarder{},
		publishPoolOnSnapshot: &updatedPool,
	})

	_, _, apiErr := service.Forward(context.Background(), httptest.NewRecorder(), request)
	if apiErr == nil || apiErr.HTTPStatus != http.StatusTooManyRequests || apiErr.Code != "gateway_overloaded" {
		t.Fatalf("concurrent max-waiting update API error = %+v, want pool-safety 429", apiErr)
	}
	if got := runtime.PoolAcquisitions(); got != 1 {
		t.Fatalf("pool acquisitions = %d, want one provisional lease before revalidation", got)
	}
	if got := runtime.PoolInflight(); got != 0 {
		t.Fatalf("pool inflight after stale provisional release = %d, want 0", got)
	}
}

func TestServiceIgnoresUnrelatedRegistryRevisionDuringPoolAdmission(t *testing.T) {
	unchangedPool := domain.ModelPool{
		ID: 10, PublicModelName: "public-model", UpstreamModelName: "upstream-model", Enabled: true,
	}
	service, request, runtime := newPoolService(t, poolServiceOptions{
		priority: domain.PriorityHigh, forwarder: &poolCompletionForwarder{},
		publishPoolOnSnapshot: &unchangedPool,
	})

	result, _, apiErr := service.Forward(context.Background(), httptest.NewRecorder(), request)
	if apiErr != nil || result.Status != http.StatusOK {
		t.Fatalf("unrelated registry revision result=%+v API error=%+v, want admitted request", result, apiErr)
	}
	if got := runtime.PoolAcquisitions(); got != 1 {
		t.Fatalf("pool acquisitions after unrelated revision = %d, want exactly 1", got)
	}
	if got := runtime.PoolInflight(); got != 0 {
		t.Fatalf("pool inflight after admitted request = %d, want 0", got)
	}
}

func TestServiceCancellationStopsRelevantPoolLimitChurnWithoutLeaseLeak(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	maximum := 0
	service, request, runtime := newPoolService(t, poolServiceOptions{
		priority: domain.PriorityHigh, forwarder: &poolCompletionForwarder{},
		mutatePoolOnEverySnapshot: func(pool domain.ModelPool) domain.ModelPool {
			maximum++
			pool.MaxGatewayInflight = maximum
			cancel()
			return pool
		},
	})
	done := forwardPoolAsync(service, ctx, request)

	select {
	case completed := <-done:
		if completed.apiErr == nil || completed.apiErr.Code != "backend_unavailable" {
			t.Fatalf("cancelled admission API error = %+v, want controlled backend_unavailable", completed.apiErr)
		}
	case <-time.After(250 * time.Millisecond):
		runtime.SetPoolSnapshotHook(nil)
		<-done
		t.Fatal("cancelled admission spun while pool limits kept changing")
	}
	if got := runtime.PoolAcquisitions(); got != 1 {
		t.Fatalf("pool acquisitions before cancellation = %d, want exactly 1 provisional lease", got)
	}
	if got := runtime.PoolInflight(); got != 0 {
		t.Fatalf("pool inflight after cancellation = %d, want 0", got)
	}
}

func TestServiceZeroPoolLimitsAreUnlimitedButCounted(t *testing.T) {
	forwarder := newPoolBlockingForwarder()
	service, request, runtime := newPoolService(t, poolServiceOptions{
		priority: domain.PriorityHigh, maxConcurrency: 4, forwarder: forwarder,
	})
	firstDone := forwardPoolAsync(service, context.Background(), request)
	secondDone := forwardPoolAsync(service, context.Background(), request)
	forwarder.waitStarted(t)
	forwarder.waitStarted(t)
	if got := runtime.PoolInflight(); got != 2 {
		forwarder.releaseAll()
		<-firstDone
		<-secondDone
		t.Fatalf("unlimited pool inflight = %d, want 2", got)
	}
	forwarder.releaseAll()
	for _, done := range []<-chan poolForwardResult{firstDone, secondDone} {
		completed := <-done
		if completed.apiErr != nil || completed.result.Status != http.StatusOK {
			t.Fatalf("unlimited request result=%+v API error=%+v", completed.result, completed.apiErr)
		}
	}
	if got := runtime.PoolInflight(); got != 0 {
		t.Fatalf("unlimited pool inflight after completion = %d, want 0", got)
	}
}

func TestServiceCriticalPriorityCannotBypassPoolLimit(t *testing.T) {
	forwarder := newPoolBlockingForwarder()
	service, request, _ := newPoolService(t, poolServiceOptions{
		maximum: 1, priority: domain.PriorityCritical, maxConcurrency: 8, forwarder: forwarder,
	})
	firstDone := forwardPoolAsync(service, context.Background(), request)
	forwarder.waitStarted(t)
	secondDone := forwardPoolAsync(service, context.Background(), request)
	second := waitPoolResult(t, secondDone, forwarder.releaseAll)
	if second.apiErr == nil || second.apiErr.HTTPStatus != http.StatusTooManyRequests || second.apiErr.Code != "gateway_overloaded" {
		t.Fatalf("critical second request API error = %+v, want pool-safety 429", second.apiErr)
	}
	forwarder.releaseAll()
	<-firstDone
}

func TestServicePoolLeaseSpansRetrySelection(t *testing.T) {
	runtime := newPoolRuntime(domain.PoolRuntime{PoolID: 10, State: domain.PoolNormal, AvailableBackends: 2}, []domain.BackendRuntime{
		{BackendID: 20, Healthy: true, MetricsFresh: true, Pressure: .1, CircuitAvailable: true},
		{BackendID: 21, Healthy: true, MetricsFresh: true, Pressure: .2, CircuitAvailable: true},
	})
	forwarder := &poolRetryForwarder{runtime: runtime}
	service, request, _ := newPoolService(t, poolServiceOptions{
		maximum: 1, priority: domain.PriorityHigh, runtime: runtime, forwarder: forwarder,
		backends: []domain.Backend{
			retryBackend(20, "gpu-20", "http://gpu-20.invalid"),
			retryBackend(21, "gpu-21", "http://gpu-21.invalid"),
		},
	})

	result, _, apiErr := service.Forward(context.Background(), httptest.NewRecorder(), request)
	if apiErr != nil || result.Status != http.StatusOK {
		t.Fatalf("retry request result=%+v API error=%+v", result, apiErr)
	}
	if !forwarder.poolHeldDuringAlternate {
		t.Fatal("pool lease was not held through alternate selection")
	}
	if got := runtime.PoolInflight(); got != 0 {
		t.Fatalf("pool inflight after retry lifecycle = %d, want 0", got)
	}
}

func TestServiceReleasesPoolLeaseOnEveryAdmittedExit(t *testing.T) {
	t.Run("selection failure", func(t *testing.T) {
		runtime := newPoolRuntime(domain.PoolRuntime{PoolID: 10, State: domain.PoolNormal, AvailableBackends: 1}, []domain.BackendRuntime{
			{BackendID: 20, Healthy: false, MetricsFresh: true, CircuitAvailable: true},
		})
		service, request, _ := newPoolService(t, poolServiceOptions{maximum: 1, runtime: runtime, forwarder: &poolCompletionForwarder{}})
		_, _, apiErr := service.Forward(context.Background(), httptest.NewRecorder(), request)
		if apiErr == nil || apiErr.HTTPStatus != http.StatusServiceUnavailable {
			t.Fatalf("selection failure API error = %+v", apiErr)
		}
		assertPoolReleased(t, runtime, 1)
	})

	t.Run("upstream error", func(t *testing.T) {
		service, request, runtime := newPoolService(t, poolServiceOptions{maximum: 1, forwarder: poolErrorForwarder{}})
		_, _, apiErr := service.Forward(context.Background(), httptest.NewRecorder(), request)
		if apiErr == nil || apiErr.HTTPStatus != http.StatusBadGateway {
			t.Fatalf("upstream error API error = %+v", apiErr)
		}
		assertPoolReleased(t, runtime, 1)
	})

	t.Run("stream cancellation", func(t *testing.T) {
		forwarder := newPoolBlockingForwarder()
		service, request, runtime := newPoolService(t, poolServiceOptions{maximum: 1, forwarder: forwarder})
		ctx, cancel := context.WithCancel(context.Background())
		done := forwardPoolAsync(service, ctx, request)
		forwarder.waitStarted(t)
		if got := runtime.PoolInflight(); got != 1 {
			cancel()
			<-done
			t.Fatalf("pool inflight during stream = %d, want 1", got)
		}
		cancel()
		completed := <-done
		if completed.apiErr != nil || !completed.result.Cancelled || !errors.Is(completed.result.Err, context.Canceled) {
			t.Fatalf("cancelled result=%+v API error=%+v", completed.result, completed.apiErr)
		}
		assertPoolReleased(t, runtime, 1)
	})
}

func TestServiceReleasesPoolLeaseWhenClientLimiterRejects(t *testing.T) {
	forwarder := newPoolBlockingForwarder()
	service, request, runtime := newPoolService(t, poolServiceOptions{
		priority: domain.PriorityHigh, maxConcurrency: 1, forwarder: forwarder,
	})
	firstDone := forwardPoolAsync(service, context.Background(), request)
	forwarder.waitStarted(t)
	_, _, apiErr := service.Forward(context.Background(), httptest.NewRecorder(), request)
	if apiErr == nil || apiErr.HTTPStatus != http.StatusTooManyRequests {
		forwarder.releaseAll()
		<-firstDone
		t.Fatalf("client limiter API error = %+v", apiErr)
	}
	if apiErr.DecisionReason != gateway.DecisionPriorityConcurrencyLimit {
		forwarder.releaseAll()
		<-firstDone
		t.Fatalf("client limiter reason = %q, want %q", apiErr.DecisionReason, gateway.DecisionPriorityConcurrencyLimit)
	}
	if got := runtime.PoolInflight(); got != 1 {
		forwarder.releaseAll()
		<-firstDone
		t.Fatalf("pool inflight after client rejection = %d, want only first request", got)
	}
	forwarder.releaseAll()
	<-firstDone
	assertPoolReleased(t, runtime, 2)
}

func TestInferenceReadinessWaitsForPoolAdmission(t *testing.T) {
	service, request, runtime := newPoolService(t, poolServiceOptions{})
	// The backend has published fresh health and metrics, but the pool
	// observer has not yet incorporated them into the admission snapshot.
	runtime.pool.State = domain.PoolUnavailable
	runtime.pool.AvailableBackends = 0
	if got := service.InferenceReadiness(); got.Status != "unavailable" || got.PoolAvailability != 0 || got.BackendAvailability != 0 {
		t.Errorf("premature readiness: %+v", got)
	}
	if _, _, err := service.Forward(t.Context(), httptest.NewRecorder(), request); err == nil || err.DecisionReason != gateway.DecisionPoolUnavailable {
		t.Fatalf("expected unavailable pool before observation, got %+v", err)
	}

	runtime.pool.State = domain.PoolNormal
	runtime.pool.AvailableBackends = 1
	if got := service.InferenceReadiness(); got.Status != "ready" || got.PoolAvailability != 1 || got.BackendAvailability != 1 {
		t.Fatalf("readiness after observation: %+v", got)
	}
	if result, _, err := service.Forward(t.Context(), httptest.NewRecorder(), request); err != nil || result.Status != http.StatusOK {
		t.Fatalf("first request after readiness: status=%d error=%+v", result.Status, err)
	}
}

func TestServiceInferenceReadinessMatrix(t *testing.T) {
	tests := []struct {
		name                   string
		poolEnabled            bool
		backendEnabled         bool
		backendDraining        bool
		healthy                bool
		metricsFresh           bool
		circuitState           domain.CircuitState
		circuitAvailable       bool
		upstreamAPIKeyEnv      string
		resolvedSecret         string
		maxGatewayInflight     int
		maxWaiting             int
		gatewayInflight        int
		totalWaiting           float64
		secondAvailableBackend bool
		wantStatus             string
		wantPools              int
		wantBackends           int
	}{
		{
			name: "healthy closed backends count pool once", poolEnabled: true, backendEnabled: true,
			healthy: true, metricsFresh: true, circuitState: domain.CircuitClosed, circuitAvailable: true,
			secondAvailableBackend: true, wantStatus: "ready", wantPools: 1, wantBackends: 2,
		},
		{
			name: "all circuits open", poolEnabled: true, backendEnabled: true,
			healthy: true, metricsFresh: true, circuitState: domain.CircuitOpen, circuitAvailable: false,
			wantStatus: "unavailable",
		},
		{
			name: "metrics stale", poolEnabled: true, backendEnabled: true,
			healthy: true, metricsFresh: false, circuitState: domain.CircuitClosed, circuitAvailable: true,
			wantStatus: "unavailable",
		},
		{
			name: "unhealthy", poolEnabled: true, backendEnabled: true,
			healthy: false, metricsFresh: true, circuitState: domain.CircuitClosed, circuitAvailable: true,
			wantStatus: "unavailable",
		},
		{
			name: "backend disabled", poolEnabled: true, backendEnabled: false,
			healthy: true, metricsFresh: true, circuitState: domain.CircuitClosed, circuitAvailable: true,
			wantStatus: "unavailable",
		},
		{
			name: "backend draining", poolEnabled: true, backendEnabled: true, backendDraining: true,
			healthy: true, metricsFresh: true, circuitState: domain.CircuitClosed, circuitAvailable: true,
			wantStatus: "unavailable",
		},
		{
			name: "pool disabled", poolEnabled: false, backendEnabled: true,
			healthy: true, metricsFresh: true, circuitState: domain.CircuitClosed, circuitAvailable: true,
			wantStatus: "unavailable",
		},
		{
			name: "configured secret missing", poolEnabled: true, backendEnabled: true,
			healthy: true, metricsFresh: true, circuitState: domain.CircuitClosed, circuitAvailable: true,
			upstreamAPIKeyEnv: "UPSTREAM_KEY", wantStatus: "unavailable",
		},
		{
			name: "half open capacity available", poolEnabled: true, backendEnabled: true,
			healthy: true, metricsFresh: true, circuitState: domain.CircuitHalfOpen, circuitAvailable: true,
			upstreamAPIKeyEnv: "UPSTREAM_KEY", resolvedSecret: "resolved", wantStatus: "ready", wantPools: 1, wantBackends: 1,
		},
		{
			name: "congested pool remains ready", poolEnabled: true, backendEnabled: true,
			healthy: true, metricsFresh: true, circuitState: domain.CircuitClosed, circuitAvailable: true,
			maxGatewayInflight: 1, maxWaiting: 1, gatewayInflight: 1, totalWaiting: 10,
			wantStatus: "ready", wantPools: 1, wantBackends: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pool := domain.ModelPool{
				ID: 10, PublicModelName: "public-model", UpstreamModelName: "upstream-model", Enabled: tt.poolEnabled,
				MaxGatewayInflight: tt.maxGatewayInflight, MaxWaiting: tt.maxWaiting,
			}
			backend := domain.Backend{
				ID: 20, ModelPoolID: pool.ID, Name: "gpu-20", BaseURL: "http://gpu-20.invalid",
				Enabled: tt.backendEnabled, Draining: tt.backendDraining, CapacityHint: 1,
				RunningSoftLimit: 8, UpstreamAPIKeyEnv: tt.upstreamAPIKeyEnv,
			}
			backends := []domain.Backend{backend}
			runtimes := []domain.BackendRuntime{{
				BackendID: backend.ID, Healthy: tt.healthy, MetricsFresh: tt.metricsFresh,
				CircuitState: tt.circuitState, CircuitAvailable: tt.circuitAvailable,
			}}
			if tt.secondAvailableBackend {
				second := backend
				second.ID = 21
				second.Name = "gpu-21"
				backends = append(backends, second)
				runtimes = append(runtimes, domain.BackendRuntime{
					BackendID: second.ID, Healthy: true, MetricsFresh: true,
					CircuitState: domain.CircuitClosed, CircuitAvailable: true,
				})
			}
			byID := make(map[int64]domain.Backend, len(backends))
			for _, item := range backends {
				byID[item.ID] = item
			}
			provider := &mutableSnapshotProvider{}
			provider.Set(&registry.Snapshot{
				Revision: 47, PoolsByID: map[int64]domain.ModelPool{pool.ID: pool},
				PoolsByName:  map[string]domain.ModelPool{pool.PublicModelName: pool},
				BackendsByID: byID, BackendsByPool: map[int64][]domain.Backend{pool.ID: backends},
			})
			runtime := newPoolRuntime(domain.PoolRuntime{
				PoolID: pool.ID, State: domain.PoolNormal, AvailableBackends: len(backends),
				GatewayInflight: tt.gatewayInflight, TotalWaiting: tt.totalWaiting,
			}, runtimes)
			service := gateway.New(gateway.Dependencies{
				Registry: provider, Runtime: runtime, Now: func() time.Time { return poolTestNow },
				LookupEnv: func(name string) (string, bool) {
					return tt.resolvedSecret, name == tt.upstreamAPIKeyEnv && tt.resolvedSecret != ""
				},
			})

			readiness := service.InferenceReadiness()
			if readiness.Status != tt.wantStatus || readiness.Revision != 47 ||
				readiness.PoolAvailability != tt.wantPools || readiness.BackendAvailability != tt.wantBackends {
				t.Fatalf("InferenceReadiness() = %+v, want status=%q revision=47 pools=%d backends=%d", readiness, tt.wantStatus, tt.wantPools, tt.wantBackends)
			}
		})
	}
}

func TestServiceLoadStatusMapsPoolStatesToStablePublicLevels(t *testing.T) {
	tests := []struct {
		state domain.PoolState
		level gateway.LoadLevel
	}{
		{state: domain.PoolNormal, level: gateway.LoadFree},
		{state: domain.PoolBusy, level: gateway.LoadMedium},
		{state: domain.PoolSaturated, level: gateway.LoadLoaded},
		{state: domain.PoolEmergency, level: gateway.LoadLoaded},
		{state: domain.PoolUnavailable, level: gateway.LoadUnavailable},
	}

	for _, tt := range tests {
		t.Run(string(tt.state), func(t *testing.T) {
			runtime := newPoolRuntime(domain.PoolRuntime{
				PoolID: 10, State: tt.state, BestBackendPressure: .82,
				AvailableBackends: 1, TotalWaiting: 3,
			}, []domain.BackendRuntime{{
				BackendID: 20, Healthy: true, MetricsFresh: true, CircuitAvailable: true,
			}})
			runtime.poolInflight = 11
			service, request, _ := newPoolService(t, poolServiceOptions{runtime: runtime})

			status, apiErr := service.LoadStatus(request.APIKey, "public-model")

			if apiErr != nil {
				t.Fatalf("LoadStatus() API error = %+v", apiErr)
			}
			if status.Model != "public-model" || status.Level != tt.level || status.PoolState != tt.state {
				t.Fatalf("LoadStatus() identity/state = %+v, want model=public-model level=%q state=%q", status, tt.level, tt.state)
			}
			if status.BestBackendPressure != .82 || status.AvailableBackends != 1 ||
				status.WaitingRequests != 3 || status.GatewayInflight != 11 {
				t.Fatalf("LoadStatus() runtime = %+v", status)
			}
			if status.ConfigRevision != 1 || !status.EvaluatedAt.Equal(poolTestNow) {
				t.Fatalf("LoadStatus() metadata = %+v, want revision=1 evaluatedAt=%s", status, poolTestNow)
			}
		})
	}
}

func TestServiceLoadStatusReportsUnavailableWhenNoBackendCanServeRequests(t *testing.T) {
	backend := retryBackend(20, "gpu-20", "http://gpu-20.invalid")
	backend.UpstreamAPIKeyEnv = "MISSING_UPSTREAM_KEY"
	runtime := newPoolRuntime(domain.PoolRuntime{
		PoolID: 10, State: domain.PoolNormal, BestBackendPressure: .2, AvailableBackends: 1,
	}, []domain.BackendRuntime{{
		BackendID: backend.ID, Healthy: true, MetricsFresh: true, CircuitAvailable: true,
	}})
	service, request, _ := newPoolService(t, poolServiceOptions{runtime: runtime, backends: []domain.Backend{backend}})

	status, apiErr := service.LoadStatus(request.APIKey, "public-model")

	if apiErr != nil {
		t.Fatalf("LoadStatus() API error = %+v", apiErr)
	}
	if status.Level != gateway.LoadUnavailable || status.PoolState != domain.PoolUnavailable || status.AvailableBackends != 0 {
		t.Fatalf("LoadStatus() = %+v, want unavailable with zero serving backends", status)
	}
}

type poolServiceOptions struct {
	requestSize               domain.RequestSizePolicy
	inputEstimator            gateway.InputEstimator
	maximum                   int
	reserve                   int
	maxWaiting                int
	totalWaiting              float64
	priority                  domain.PriorityClass
	maxConcurrency            int
	forwarder                 gateway.Forwarder
	runtime                   *poolRuntimeStub
	backends                  []domain.Backend
	publishPoolOnSnapshot     *domain.ModelPool
	mutatePoolOnEverySnapshot func(domain.ModelPool) domain.ModelPool
	coordinator               coordination.AdmissionCoordinator
	emergency                 *coordination.EmergencyAdmission
	coordinationReady         func() bool
	observer                  gateway.Observer
}

func newPoolService(t *testing.T, options poolServiceOptions) (*gateway.Service, gateway.ForwardRequest, *poolRuntimeStub) {
	t.Helper()
	secret := []byte(strings.Repeat("s", 32))
	rawKey := "llmgw_abcdefghijklmnopqrstuvwxyz012345"
	priority := options.priority
	if priority == "" {
		priority = domain.PriorityHigh
	}
	maximum := options.maxConcurrency
	if maximum == 0 {
		maximum = 4
	}
	client := domain.Client{ID: 1, Name: "client", Enabled: true, PriorityClass: priority, MaxConcurrency: maximum}
	pool := domain.ModelPool{
		ID: 10, Revision: 1, RequestSizeAdmission: options.requestSize, PublicModelName: "public-model", UpstreamModelName: "upstream-model", Enabled: true,
		MaxGatewayInflight: options.maximum, HighPriorityReserve: options.reserve, MaxWaiting: options.maxWaiting,
	}
	key := domain.APIKey{ID: 2, ClientID: client.ID, Prefix: rawKey[:12], SecretHash: apikey.Digest(secret, rawKey)}
	backends := options.backends
	if len(backends) == 0 {
		backends = []domain.Backend{retryBackend(20, "gpu-20", "http://gpu-20.invalid")}
	}
	provider := &mutableSnapshotProvider{}
	provider.Set(testSnapshot(client, key, pool, backends))
	runtime := options.runtime
	if runtime == nil {
		backendRuntimes := make([]domain.BackendRuntime, 0, len(backends))
		for _, backend := range backends {
			backendRuntimes = append(backendRuntimes, domain.BackendRuntime{
				BackendID: backend.ID, Healthy: true, MetricsFresh: true, Pressure: .1, CircuitAvailable: true,
			})
		}
		runtime = newPoolRuntime(domain.PoolRuntime{
			PoolID: pool.ID, State: domain.PoolNormal, AvailableBackends: len(backends), TotalWaiting: options.totalWaiting,
		}, backendRuntimes)
	}
	if options.publishPoolOnSnapshot != nil {
		updatedPool := *options.publishPoolOnSnapshot
		runtime.SetPoolSnapshotHook(func() {
			updated := testSnapshot(client, key, updatedPool, backends)
			updated.Revision = 2
			provider.Set(updated)
		})
	}
	if options.mutatePoolOnEverySnapshot != nil {
		var revision int64 = 1
		runtime.SetRepeatingPoolSnapshotHook(func() {
			updatedPool := options.mutatePoolOnEverySnapshot(pool)
			updated := testSnapshot(client, key, updatedPool, backends)
			revision++
			updated.Revision = revision
			provider.Set(updated)
		})
	}
	forwarder := options.forwarder
	if forwarder == nil {
		forwarder = &poolCompletionForwarder{}
	}
	service := gateway.New(gateway.Dependencies{
		InputEstimator: options.inputEstimator, Registry: provider, HMACSecret: secret, Limiter: admission.NewLimiter(), Runtime: runtime,
		Router: routing.NewWithSessionAffinity(.02, 1, routing.FixedSource(0)), Forwarder: forwarder,
		Now: func() time.Time { return poolTestNow }, RetryAfter: 2 * time.Second,
		Admission: options.coordinator, Emergency: options.emergency, ReplicaID: uuid.New(), LeaseTTL: time.Minute,
		CoordinationReady: options.coordinationReady, Observer: options.observer,
	})
	return service, gateway.ForwardRequest{
		Method: http.MethodPost, Path: "/v1/completions", Headers: make(http.Header),
		Body: []byte(`{"model":"public-model"}`), APIKey: rawKey,
	}, runtime
}

type poolRuntimeStub struct {
	mu                      sync.Mutex
	pool                    domain.PoolRuntime
	backends                map[int64]domain.BackendRuntime
	poolInflight            int
	poolAcquisitions        int
	poolSnapshotHook        func()
	poolSnapshotHookRepeats bool
}

func newPoolRuntime(pool domain.PoolRuntime, backends []domain.BackendRuntime) *poolRuntimeStub {
	values := make(map[int64]domain.BackendRuntime, len(backends))
	for _, backend := range backends {
		values[backend.BackendID] = backend
	}
	return &poolRuntimeStub{pool: pool, backends: values}
}

func (r *poolRuntimeStub) PoolSnapshot(int64, time.Time) domain.PoolRuntime {
	r.mu.Lock()
	value := r.pool
	value.GatewayInflight = r.poolInflight
	hook := r.poolSnapshotHook
	if !r.poolSnapshotHookRepeats {
		r.poolSnapshotHook = nil
	}
	r.mu.Unlock()
	if hook != nil {
		hook()
	}
	return value
}

func (r *poolRuntimeStub) SetPoolSnapshotHook(hook func()) {
	r.mu.Lock()
	r.poolSnapshotHook = hook
	r.poolSnapshotHookRepeats = false
	r.mu.Unlock()
}

func (r *poolRuntimeStub) SetRepeatingPoolSnapshotHook(hook func()) {
	r.mu.Lock()
	r.poolSnapshotHook = hook
	r.poolSnapshotHookRepeats = true
	r.mu.Unlock()
}

func (r *poolRuntimeStub) AcquirePool(_ int64, maximum int) (func(), bool) {
	r.mu.Lock()
	if maximum > 0 && r.poolInflight >= maximum {
		r.mu.Unlock()
		return nil, false
	}
	r.poolInflight++
	r.poolAcquisitions++
	r.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			r.mu.Lock()
			if r.poolInflight > 0 {
				r.poolInflight--
			}
			r.mu.Unlock()
		})
	}, true
}

func (r *poolRuntimeStub) Snapshot(backendID int64, _ time.Time) domain.BackendRuntime {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.backends[backendID]
}

func (r *poolRuntimeStub) AcquireBackend(expected domain.Backend, _ time.Time) (func(domain.InferenceOutcome), bool) {
	r.mu.Lock()
	backendID := expected.ID
	runtime, ok := r.backends[backendID]
	if !ok {
		r.mu.Unlock()
		return nil, false
	}
	runtime.GatewayInflight++
	r.backends[backendID] = runtime
	r.mu.Unlock()
	var once sync.Once
	return func(domain.InferenceOutcome) {
		once.Do(func() {
			r.mu.Lock()
			value := r.backends[backendID]
			if value.GatewayInflight > 0 {
				value.GatewayInflight--
			}
			r.backends[backendID] = value
			r.mu.Unlock()
		})
	}, true
}

func (r *poolRuntimeStub) PoolInflight() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.poolInflight
}

func (r *poolRuntimeStub) PoolAcquisitions() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.poolAcquisitions
}

type poolForwardResult struct {
	result proxy.Result
	apiErr *gateway.APIError
}

func forwardPoolAsync(service *gateway.Service, ctx context.Context, request gateway.ForwardRequest) <-chan poolForwardResult {
	done := make(chan poolForwardResult, 1)
	go func() {
		result, _, apiErr := service.Forward(ctx, httptest.NewRecorder(), request)
		done <- poolForwardResult{result: result, apiErr: apiErr}
	}()
	return done
}

func waitPoolResult(t *testing.T, done <-chan poolForwardResult, unblock func()) poolForwardResult {
	t.Helper()
	select {
	case result := <-done:
		return result
	case <-time.After(200 * time.Millisecond):
		unblock()
		return <-done
	}
}

type poolBlockingForwarder struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func newPoolBlockingForwarder() *poolBlockingForwarder {
	return &poolBlockingForwarder{started: make(chan struct{}, 8), release: make(chan struct{})}
}

func (f *poolBlockingForwarder) Forward(ctx context.Context, writer http.ResponseWriter, request proxy.Request) proxy.Result {
	f.started <- struct{}{}
	select {
	case <-f.release:
		request.Target.Complete(domain.InferenceSuccess)
		writer.WriteHeader(http.StatusOK)
		return proxy.Result{BackendID: request.Target.Backend.ID, Status: http.StatusOK}
	case <-ctx.Done():
		request.Target.Complete(domain.InferenceNeutral)
		return proxy.Result{BackendID: request.Target.Backend.ID, Cancelled: true, Err: ctx.Err()}
	}
}

func (f *poolBlockingForwarder) waitStarted(t *testing.T) {
	t.Helper()
	select {
	case <-f.started:
	case <-time.After(time.Second):
		t.Fatal("forwarder did not start")
	}
}

func (f *poolBlockingForwarder) releaseAll() {
	f.once.Do(func() { close(f.release) })
}

type poolCompletionForwarder struct{}

func (*poolCompletionForwarder) Forward(_ context.Context, writer http.ResponseWriter, request proxy.Request) proxy.Result {
	request.Target.Complete(domain.InferenceSuccess)
	writer.WriteHeader(http.StatusOK)
	return proxy.Result{BackendID: request.Target.Backend.ID, Status: http.StatusOK}
}

type poolErrorForwarder struct{}

func (poolErrorForwarder) Forward(_ context.Context, _ http.ResponseWriter, request proxy.Request) proxy.Result {
	request.Target.Complete(domain.InferenceFailure)
	return proxy.Result{BackendID: request.Target.Backend.ID, Err: errors.New("upstream failed")}
}

type poolRetryForwarder struct {
	runtime                 *poolRuntimeStub
	poolHeldDuringAlternate bool
}

func (f *poolRetryForwarder) Forward(_ context.Context, writer http.ResponseWriter, request proxy.Request) proxy.Result {
	request.Target.Complete(domain.InferenceFailure)
	alternate, err := request.SelectAlternate(map[int64]struct{}{request.Target.Backend.ID: {}})
	if err != nil {
		return proxy.Result{Err: err}
	}
	f.poolHeldDuringAlternate = f.runtime.PoolInflight() == 1
	alternate.Complete(domain.InferenceSuccess)
	writer.WriteHeader(http.StatusOK)
	return proxy.Result{BackendID: alternate.Backend.ID, Status: http.StatusOK, RetryCount: 1}
}

func assertPoolReleased(t *testing.T, runtime *poolRuntimeStub, wantAcquisitions int) {
	t.Helper()
	if got := runtime.PoolAcquisitions(); got != wantAcquisitions {
		t.Fatalf("pool acquisitions = %d, want %d", got, wantAcquisitions)
	}
	if got := runtime.PoolInflight(); got != 0 {
		t.Fatalf("pool inflight after exit = %d, want 0", got)
	}
}

type policyUpdateDuringInference struct{ update func() }

func (f *policyUpdateDuringInference) Forward(_ context.Context, _ http.ResponseWriter, request proxy.Request) proxy.Result {
	if f.update != nil {
		f.update()
		f.update = nil
	}
	request.Target.Complete(domain.InferenceSuccess)
	return proxy.Result{Status: http.StatusOK, Usage: &domain.TokenUsage{InputTokens: 50}}
}

func TestServiceCompletionUsesPolicyPublishedDuringInference(t *testing.T) {
	secret := []byte(strings.Repeat("s", 32))
	rawKey := "llmgw_abcdefghijklmnopqrstuvwxyz012345"
	client := domain.Client{ID: 1, Revision: 1, Name: "client", Enabled: true, PriorityClass: domain.PriorityHigh, MaxConcurrency: 2, TokensPerMinute: 100}
	pool := domain.ModelPool{ID: 10, Revision: 1, PublicModelName: "public-model", UpstreamModelName: "upstream-model", Enabled: true}
	key := domain.APIKey{ID: 2, ClientID: client.ID, Prefix: rawKey[:12], SecretHash: apikey.Digest(secret, rawKey)}
	backend := retryBackend(20, "gpu-20", "http://gpu-20.invalid")
	provider := &mutableSnapshotProvider{}
	provider.Set(testSnapshot(client, key, pool, []domain.Backend{backend}))
	forwarder := &policyUpdateDuringInference{update: func() {
		client.Revision = 2
		client.TokensPerMinute = 10
		next := testSnapshot(client, key, pool, []domain.Backend{backend})
		next.Revision = 2
		provider.Set(next)
	}}
	coordinator := local.NewAdmissionCoordinator(func() time.Time { return poolTestNow })
	observedCoordinator := coordination.ObserveAdmission(coordinator, observability.NewMetrics())
	leases := coordination.NewLeaseManager(context.Background(), observedCoordinator, coordination.LeaseManagerOptions{RenewTicks: make(chan time.Time)})
	defer leases.Close()
	runtime := newPoolRuntime(domain.PoolRuntime{PoolID: pool.ID, State: domain.PoolNormal, AvailableBackends: 1}, []domain.BackendRuntime{{BackendID: backend.ID, Healthy: true, MetricsFresh: true, CircuitAvailable: true}})
	service := gateway.New(gateway.Dependencies{
		Registry: provider, HMACSecret: secret, Runtime: runtime,
		Router:    routing.NewWithSessionAffinity(.02, 1, routing.FixedSource(0)),
		Forwarder: forwarder, Now: func() time.Time { return poolTestNow }, Admission: observedCoordinator,
		Leases: leases, ReplicaID: uuid.New(), LeaseTTL: time.Minute,
	})
	request := gateway.ForwardRequest{Method: http.MethodPost, Path: "/v1/completions", Headers: make(http.Header), Body: []byte(`{"model":"public-model"}`), APIKey: rawKey}
	if _, _, err := service.Forward(context.Background(), httptest.NewRecorder(), request); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	for leases.ActiveCount() != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if leases.ActiveCount() != 0 {
		t.Fatal("asynchronous admission completion was not delivered")
	}
	if _, _, err := service.Forward(context.Background(), httptest.NewRecorder(), request); err == nil || err.HTTPStatus != http.StatusTooManyRequests {
		t.Fatalf("first admission after policy update ignored prior 50-token completion: %+v", err)
	}
}
