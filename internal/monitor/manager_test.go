package monitor_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/rislanov/vllm-priority-gateway/internal/coordination"
	"github.com/rislanov/vllm-priority-gateway/internal/domain"
	"github.com/rislanov/vllm-priority-gateway/internal/fakevllm"
	"github.com/rislanov/vllm-priority-gateway/internal/monitor"
)

type circuitCoordinatorStub struct {
	mu            sync.Mutex
	reconciled    []coordination.BackendIdentity
	acquisitions  []coordination.CircuitAcquireRequest
	completions   []coordination.CircuitCompletion
	snapshot      coordination.CircuitSnapshot
	completeErr   error
	completePanic bool
}

func TestManagerReconcileConstructionErrorsReleaseMutex(t *testing.T) {
	for _, kind := range []string{"circuit", "worker"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			options := monitorOptions(http.DefaultClient)
			if kind == "circuit" {
				options.Circuit.FailureThreshold = -1
			} else {
				options.HealthTimeout = 0
			}
			manager := monitor.NewManager(ctx, options)
			done := make(chan error, 1)
			go func() {
				err := manager.Reconcile([]domain.Backend{testBackend("http://127.0.0.1:1", 1, 1)})
				if err == nil {
					done <- errors.New("invalid construction options were accepted")
					manager.Shutdown()
					return
				}
				count := manager.WorkerCount()
				manager.Shutdown()
				if count != 0 {
					done <- errors.New("failed worker construction registered a worker")
					return
				}
				done <- nil
			}()
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("manager remained locked after a construction error")
			}
		})
	}
}

func (f *circuitCoordinatorStub) Reconcile(_ context.Context, v []coordination.BackendIdentity) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reconciled = append([]coordination.BackendIdentity(nil), v...)
	return nil
}
func (f *circuitCoordinatorStub) Snapshot(int64, time.Time) coordination.CircuitSnapshot {
	return f.snapshot
}
func (f *circuitCoordinatorStub) Acquire(_ context.Context, v coordination.CircuitAcquireRequest) (coordination.CircuitDecision, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.acquisitions = append(f.acquisitions, v)
	return coordination.CircuitDecision{Snapshot: f.snapshot}, nil
}
func (f *circuitCoordinatorStub) Complete(_ context.Context, v coordination.CircuitCompletion) (coordination.CircuitSnapshot, error) {
	if f.completePanic {
		panic("circuit completion")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.completions = append(f.completions, v)
	return f.snapshot, f.completeErr
}

func TestManagerBuffersOnlyReplayableCircuitFailures(t *testing.T) {
	for _, test := range []struct {
		name        string
		err         error
		wantBacklog int
	}{
		{name: "semantic stale result", err: coordination.ReasonError{Reason: coordination.ReasonStaleOperation}, wantBacklog: 0},
		{name: "coordination outage", err: errors.New("database unavailable"), wantBacklog: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			fake := fakevllm.New()
			server := httptest.NewServer(fake.Handler())
			defer server.Close()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			circuit := &circuitCoordinatorStub{snapshot: coordination.CircuitSnapshot{State: domain.CircuitClosed, Generation: 7, Available: true}, completeErr: test.err}
			options := monitorOptions(server.Client())
			options.CircuitCoordinator = circuit
			options.ReplicaID = uuid.New()
			options.ProbeTTL = time.Minute
			manager := monitor.NewManager(ctx, options)
			defer manager.Shutdown()
			backend := testBackend(server.URL, 1, 9)
			if err := manager.Reconcile([]domain.Backend{backend}); err != nil {
				t.Fatal(err)
			}
			complete, ok := manager.AcquireBackend(backend, time.Now())
			if !ok {
				t.Fatal("acquire rejected")
			}
			complete(domain.InferenceFailure)
			if got := manager.CircuitReplayBacklog(); got != test.wantBacklog {
				t.Fatalf("backlog=%d want=%d", got, test.wantBacklog)
			}
		})
	}
}
func (f *circuitCoordinatorStub) RenewProbes(context.Context, []coordination.ProbeIdentity) ([]coordination.RenewResult, error) {
	return nil, nil
}
func (f *circuitCoordinatorStub) Refresh(context.Context) error { return nil }
func (f *circuitCoordinatorStub) Status() coordination.Status {
	return coordination.Status{Available: true}
}

func TestManagerCoordinatedCompletionPanicReleasesInflight(t *testing.T) {
	circuit := &circuitCoordinatorStub{
		snapshot:      coordination.CircuitSnapshot{State: domain.CircuitClosed, Available: true},
		completePanic: true,
	}
	options := monitorOptions(nil)
	options.CircuitCoordinator = circuit
	options.ReplicaID = uuid.New()
	options.ProbeTTL = time.Minute
	manager := monitor.NewManager(context.Background(), options)
	defer manager.Shutdown()
	backend := testBackend("http://127.0.0.1:1", 1, 9)
	if err := manager.Reconcile([]domain.Backend{backend}); err != nil {
		t.Fatal(err)
	}
	complete, ok := manager.AcquireBackend(backend, time.Now())
	if !ok {
		t.Fatal("acquire rejected")
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Error("completion did not propagate panic")
			}
		}()
		complete(domain.InferenceNeutral)
	}()
	if got := manager.Snapshot(backend.ID, time.Now()).GatewayInflight; got != 0 {
		t.Fatalf("inflight after panic=%d, want 0", got)
	}
}

func TestManagerDelegatesCircuitAcquireAndCompletion(t *testing.T) {
	fake := fakevllm.New()
	server := httptest.NewServer(fake.Handler())
	defer server.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	circuit := &circuitCoordinatorStub{snapshot: coordination.CircuitSnapshot{State: domain.CircuitClosed, Generation: 7, Available: true}}
	options := monitorOptions(server.Client())
	options.CircuitCoordinator = circuit
	options.ReplicaID = uuid.New()
	options.ProbeTTL = time.Minute
	manager := monitor.NewManager(ctx, options)
	defer manager.Shutdown()
	backend := testBackend(server.URL, 1, 9)
	backend.Revision = 3
	if err := manager.Reconcile([]domain.Backend{backend}); err != nil {
		t.Fatal(err)
	}
	complete, ok := manager.AcquireBackend(backend, time.Now())
	if !ok {
		t.Fatal("distributed circuit rejected acquisition")
	}
	complete(domain.InferenceFailure)
	circuit.mu.Lock()
	defer circuit.mu.Unlock()
	if len(circuit.reconciled) != 1 || circuit.reconciled[0].Revision != 3 {
		t.Fatalf("reconcile=%+v", circuit.reconciled)
	}
	if len(circuit.acquisitions) != 1 || len(circuit.completions) != 1 {
		t.Fatalf("acquires=%d completes=%d", len(circuit.acquisitions), len(circuit.completions))
	}
	if circuit.completions[0].AttemptID != circuit.acquisitions[0].AttemptID || circuit.completions[0].Generation != 7 {
		t.Fatalf("completion=%+v acquisition=%+v", circuit.completions[0], circuit.acquisitions[0])
	}
}

func TestManagerAcquirePoolEnforcesPositiveLimitAndTracksUnlimited(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	manager := monitor.NewManager(ctx, monitorOptions(nil))
	defer manager.Shutdown()

	releaseFirst, ok := manager.AcquirePool(9, 2)
	if !ok {
		t.Fatal("first limited pool lease was rejected")
	}
	releaseSecond, ok := manager.AcquirePool(9, 2)
	if !ok {
		t.Fatal("second limited pool lease was rejected")
	}
	if release, acquired := manager.AcquirePool(9, 2); acquired || release != nil {
		t.Fatal("third limited pool lease was admitted at limit 2")
	}
	if got := manager.PoolSnapshot(9, time.Now()).GatewayInflight; got != 2 {
		t.Fatalf("limited pool gateway inflight = %d, want 2", got)
	}
	releaseFirst()
	if release, acquired := manager.AcquirePool(9, 2); !acquired || release == nil {
		t.Fatal("pool lease was not admitted after a release")
	} else {
		release()
	}
	releaseSecond()

	unlimited := make([]func(), 0, 3)
	for range 3 {
		release, acquired := manager.AcquirePool(10, 0)
		if !acquired || release == nil {
			t.Fatal("unlimited pool lease was rejected")
		}
		unlimited = append(unlimited, release)
	}
	if got := manager.PoolSnapshot(10, time.Now()).GatewayInflight; got != 3 {
		t.Fatalf("unlimited pool gateway inflight = %d, want 3", got)
	}
	for _, release := range unlimited {
		release()
	}
	if got := manager.PoolSnapshot(10, time.Now()).GatewayInflight; got != 0 {
		t.Fatalf("unlimited pool gateway inflight after release = %d, want 0", got)
	}
}

func TestManagerPoolReleaseIsIdempotent(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	manager := monitor.NewManager(ctx, monitorOptions(nil))
	defer manager.Shutdown()

	release, ok := manager.AcquirePool(9, 1)
	if !ok {
		t.Fatal("pool lease was rejected")
	}
	release()
	release()
	if got := manager.PoolSnapshot(9, time.Now()).GatewayInflight; got != 0 {
		t.Fatalf("pool gateway inflight after duplicate release = %d, want 0", got)
	}
}

func TestManagerAcquirePoolIsAtomicUnderConcurrency(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	manager := monitor.NewManager(ctx, monitorOptions(nil))
	defer manager.Shutdown()

	start := make(chan struct{})
	releaseAll := make(chan struct{})
	var acquired atomic.Int64
	var workers sync.WaitGroup
	for range 64 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			<-start
			release, ok := manager.AcquirePool(9, 2)
			if !ok {
				return
			}
			acquired.Add(1)
			<-releaseAll
			release()
		}()
	}
	close(start)
	deadline := time.Now().Add(time.Second)
	for acquired.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := acquired.Load(); got != 2 {
		close(releaseAll)
		workers.Wait()
		t.Fatalf("concurrent acquisitions = %d, want exactly 2", got)
	}
	if got := manager.PoolSnapshot(9, time.Now()).GatewayInflight; got != 2 {
		close(releaseAll)
		workers.Wait()
		t.Fatalf("concurrent pool gateway inflight = %d, want 2", got)
	}
	close(releaseAll)
	workers.Wait()
	if got := manager.PoolSnapshot(9, time.Now()).GatewayInflight; got != 0 {
		t.Fatalf("pool gateway inflight after concurrent releases = %d, want 0", got)
	}
}

func TestManagerPoolLeaseSurvivesReconcileRemoval(t *testing.T) {
	fake := fakevllm.New()
	server := httptest.NewServer(fake.Handler())
	defer server.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	manager := monitor.NewManager(ctx, monitorOptions(server.Client()))
	defer manager.Shutdown()
	if err := manager.Reconcile([]domain.Backend{testBackend(server.URL, 1, 9)}); err != nil {
		t.Fatal(err)
	}
	release, ok := manager.AcquirePool(9, 1)
	if !ok {
		t.Fatal("pool lease was rejected")
	}
	if err := manager.Reconcile(nil); err != nil {
		t.Fatal(err)
	}
	if got := manager.PoolSnapshot(9, time.Now()).GatewayInflight; got != 1 {
		t.Fatalf("pool gateway inflight after reconcile removal = %d, want 1", got)
	}
	if another, acquired := manager.AcquirePool(9, 1); acquired || another != nil {
		t.Fatal("reconcile removal bypassed the active pool limit")
	}
	release()
	if got := manager.PoolSnapshot(9, time.Now()).GatewayInflight; got != 0 {
		t.Fatalf("pool gateway inflight after removal release = %d, want 0", got)
	}
}

func TestManagerPoolSnapshotAggregatesWaitingAndCircuitAvailability(t *testing.T) {
	fakeA := fakevllm.New()
	fakeA.SetState(fakevllm.State{Waiting: 2})
	serverA := httptest.NewServer(fakeA.Handler())
	defer serverA.Close()
	fakeB := fakevllm.New()
	fakeB.SetState(fakevllm.State{Waiting: 3})
	serverB := httptest.NewServer(fakeB.Handler())
	defer serverB.Close()
	fakeDraining := fakevllm.New()
	fakeDraining.SetState(fakevllm.State{Waiting: 7})
	serverDraining := httptest.NewServer(fakeDraining.Handler())
	defer serverDraining.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	options := monitorOptions(serverA.Client())
	options.HealthInterval = 5 * time.Millisecond
	options.MetricsInterval = 5 * time.Millisecond
	options.RecoveryAfter = 1
	manager := monitor.NewManager(ctx, options)
	defer manager.Shutdown()
	backendA := testBackend(serverA.URL, 1, 9)
	backendB := testBackend(serverB.URL, 2, 9)
	draining := testBackend(serverDraining.URL, 3, 9)
	draining.Draining = true
	if err := manager.Reconcile([]domain.Backend{
		backendA,
		backendB,
		draining,
	}); err != nil {
		t.Fatal(err)
	}

	waitPoolRuntime(t, manager, 9, func(runtime domain.PoolRuntime) bool {
		return runtime.AvailableBackends == 2 && runtime.TotalWaiting == 5
	})
	base := time.Now()
	completeBackend(t, manager, backendA, base, domain.InferenceFailure)
	completeBackend(t, manager, backendA, base.Add(time.Millisecond), domain.InferenceFailure)
	waitPoolRuntime(t, manager, 9, func(runtime domain.PoolRuntime) bool {
		return runtime.AvailableBackends == 1 && runtime.TotalWaiting == 5
	})
}

func TestManagerPoolSnapshotOverlaysLatestWaitingBeforeObserverTick(t *testing.T) {
	fake := fakevllm.New()
	fake.SetState(fakevllm.State{Waiting: 7})
	metricsStarted := make(chan struct{})
	releaseMetrics := make(chan struct{})
	var startedOnce sync.Once
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseMetrics) }) }
	defer release()
	upstream := fake.Handler()
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path == "/metrics" {
			startedOnce.Do(func() { close(metricsStarted) })
			<-releaseMetrics
		}
		upstream.ServeHTTP(writer, request)
	}))
	defer server.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	options := monitorOptions(server.Client())
	options.HealthInterval = time.Hour
	options.MetricsInterval = time.Hour
	options.RecoveryAfter = 1
	manager := monitor.NewManager(ctx, options)
	defer manager.Shutdown()
	if err := manager.Reconcile([]domain.Backend{testBackend(server.URL, 1, 9)}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-metricsStarted:
	case <-time.After(time.Second):
		t.Fatal("worker did not start its initial metrics poll")
	}
	if got := manager.PoolState(999); got != domain.PoolUnavailable {
		t.Fatalf("missing pool state = %q", got)
	}
	cached := manager.PoolSnapshot(9, time.Now())
	release()

	deadline := time.Now().Add(time.Second)
	for {
		now := time.Now()
		backend := manager.Snapshot(1, now)
		if backend.Healthy && backend.MetricsFresh && backend.Waiting == 7 {
			pool := manager.PoolSnapshot(9, now)
			if pool.TotalWaiting != 7 {
				t.Fatalf("pool waiting before observer tick = %v, want latest stored 7", pool.TotalWaiting)
			}
			if got := manager.PoolState(9); got != domain.PoolUnavailable {
				t.Fatalf("pool state before observer tick = %q", got)
			}
			if pool.State != cached.State {
				t.Fatalf("pool state changed during read overlay: got %q want cached %q", pool.State, cached.State)
			}
			return
		}
		if now.After(deadline) {
			t.Fatalf("worker did not store healthy/fresh waiting sample: %+v", backend)
		}
		time.Sleep(time.Millisecond)
	}
}

func waitPoolRuntime(t *testing.T, manager *monitor.Manager, poolID int64, ready func(domain.PoolRuntime) bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		runtime := manager.PoolSnapshot(poolID, time.Now())
		if ready(runtime) {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("pool runtime did not reach expected state: %+v", manager.PoolSnapshot(poolID, time.Now()))
}

func TestManagerReconcileStartsKeepsAndStopsWorkers(t *testing.T) {
	fake := fakevllm.New()
	server := httptest.NewServer(fake.Handler())
	defer server.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	manager := monitor.NewManager(ctx, monitorOptions(server.Client()))
	defer manager.Shutdown()
	first := testBackend(server.URL, 1, 1)
	second := testBackend(server.URL, 2, 1)
	third := testBackend(server.URL, 3, 2)
	if err := manager.Reconcile([]domain.Backend{first, second}); err != nil {
		t.Fatal(err)
	}
	secondGeneration := manager.WorkerGeneration(2)
	if manager.WorkerCount() != 2 || secondGeneration == 0 {
		t.Fatalf("workers = %d, second generation = %d", manager.WorkerCount(), secondGeneration)
	}
	if err := manager.Reconcile([]domain.Backend{second, third}); err != nil {
		t.Fatal(err)
	}
	if manager.WorkerCount() != 2 || manager.HasWorker(1) || !manager.HasWorker(3) {
		t.Fatalf("unexpected reconciled workers")
	}
	if manager.WorkerGeneration(2) != secondGeneration {
		t.Fatal("unchanged backend worker was restarted")
	}
	if manager.WorkerGeneration(3) <= secondGeneration {
		t.Fatal("new backend did not receive a new generation")
	}
}

func TestManagerAcquireBackendTracksInflightAndCircuitOutcome(t *testing.T) {
	fake := fakevllm.New()
	server := httptest.NewServer(fake.Handler())
	defer server.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	manager := monitor.NewManager(ctx, monitorOptions(server.Client()))
	defer manager.Shutdown()
	backend := testBackend(server.URL, 1, 1)
	if err := manager.Reconcile([]domain.Backend{backend}); err != nil {
		t.Fatal(err)
	}
	at := time.Now()
	complete, ok := manager.AcquireBackend(backend, at)
	if !ok {
		t.Fatal("AcquireBackend() rejected known backend")
	}
	snapshot := manager.Snapshot(1, at)
	if snapshot.GatewayInflight != 1 || snapshot.CircuitState != domain.CircuitClosed || !snapshot.CircuitAvailable {
		t.Fatalf("snapshot after acquire = %+v", snapshot)
	}
	complete(domain.InferenceFailure)
	snapshot = manager.Snapshot(1, at)
	if snapshot.GatewayInflight != 0 || snapshot.CircuitFailures != 1 || snapshot.CircuitState != domain.CircuitClosed {
		t.Fatalf("snapshot after failure = %+v", snapshot)
	}
}

func TestManagerAcquireBackendRequiresExactIdentityAndKeepsOldCompletionBalanced(t *testing.T) {
	fakeOld := fakevllm.New()
	serverOld := httptest.NewServer(fakeOld.Handler())
	defer serverOld.Close()
	fakeNew := fakevllm.New()
	serverNew := httptest.NewServer(fakeNew.Handler())
	defer serverNew.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	manager := monitor.NewManager(ctx, monitorOptions(serverOld.Client()))
	defer manager.Shutdown()
	oldBackend := testBackend(serverOld.URL, 1, 1)
	newBackend := oldBackend
	newBackend.BaseURL = serverNew.URL
	if err := manager.Reconcile([]domain.Backend{oldBackend}); err != nil {
		t.Fatal(err)
	}

	oldComplete, ok := manager.AcquireBackend(oldBackend, time.Now())
	if !ok {
		t.Fatal("AcquireBackend() rejected the exact old identity")
	}
	if mismatchComplete, acquired := manager.AcquireBackend(newBackend, time.Now()); acquired || mismatchComplete != nil {
		oldComplete(domain.InferenceNeutral)
		t.Fatal("AcquireBackend() paired the new identity with the old worker")
	}
	if err := manager.Reconcile([]domain.Backend{newBackend}); err != nil {
		oldComplete(domain.InferenceNeutral)
		t.Fatal(err)
	}
	newComplete, ok := manager.AcquireBackend(newBackend, time.Now())
	if !ok {
		oldComplete(domain.InferenceNeutral)
		t.Fatal("AcquireBackend() rejected the exact reconciled identity")
	}
	if got := manager.Snapshot(newBackend.ID, time.Now()).GatewayInflight; got != 2 {
		oldComplete(domain.InferenceNeutral)
		newComplete(domain.InferenceNeutral)
		t.Fatalf("backend inflight across worker generations = %d, want 2", got)
	}
	oldComplete(domain.InferenceSuccess)
	if got := manager.Snapshot(newBackend.ID, time.Now()).GatewayInflight; got != 1 {
		newComplete(domain.InferenceNeutral)
		t.Fatalf("old completion changed new worker inflight to %d, want 1", got)
	}
	newComplete(domain.InferenceSuccess)
	if got := manager.Snapshot(newBackend.ID, time.Now()).GatewayInflight; got != 0 {
		t.Fatalf("new worker inflight after completion = %d, want 0", got)
	}
}

func TestManagerDrainAndResumePreserveActiveBackendLeaseCount(t *testing.T) {
	fake := fakevllm.New()
	server := httptest.NewServer(fake.Handler())
	defer server.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	manager := monitor.NewManager(ctx, monitorOptions(server.Client()))
	defer manager.Shutdown()
	backend := testBackend(server.URL, 1, 1)
	if err := manager.Reconcile([]domain.Backend{backend}); err != nil {
		t.Fatal(err)
	}
	complete, ok := manager.AcquireBackend(backend, time.Now())
	if !ok {
		t.Fatal("AcquireBackend() rejected known backend")
	}
	draining := backend
	draining.Draining = true
	draining.UpdatedAt = time.Now().UTC()
	if err := manager.Reconcile([]domain.Backend{draining}); err != nil {
		complete(domain.InferenceNeutral)
		t.Fatal(err)
	}
	if got := manager.Snapshot(backend.ID, time.Now()).GatewayInflight; got != 1 {
		complete(domain.InferenceNeutral)
		t.Fatalf("inflight after drain = %d, want 1", got)
	}
	if retry, acquired := manager.AcquireBackend(backend, time.Now()); acquired || retry != nil {
		complete(domain.InferenceNeutral)
		t.Fatal("draining backend accepted a new lease with stale identity")
	}
	resumed := draining
	resumed.Draining = false
	resumed.UpdatedAt = time.Now().UTC()
	if err := manager.Reconcile([]domain.Backend{resumed}); err != nil {
		complete(domain.InferenceNeutral)
		t.Fatal(err)
	}
	if got := manager.Snapshot(backend.ID, time.Now()).GatewayInflight; got != 1 {
		complete(domain.InferenceNeutral)
		t.Fatalf("inflight after resume = %d, want 1", got)
	}
	complete(domain.InferenceSuccess)
	if got := manager.Snapshot(backend.ID, time.Now()).GatewayInflight; got != 0 {
		t.Fatalf("inflight after old lease completion = %d, want 0", got)
	}
}

func TestManagerTimestampsBackendOutcomeAtCompletion(t *testing.T) {
	fake := fakevllm.New()
	server := httptest.NewServer(fake.Handler())
	defer server.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	manager := monitor.NewManager(ctx, monitorOptions(server.Client()))
	defer manager.Shutdown()
	backend := testBackend(server.URL, 1, 1)
	if err := manager.Reconcile([]domain.Backend{backend}); err != nil {
		t.Fatal(err)
	}

	acquiredAt := time.Now().Add(-time.Hour)
	first, ok := manager.AcquireBackend(backend, acquiredAt)
	if !ok {
		t.Fatal("AcquireBackend() rejected the first delayed request")
	}
	second, ok := manager.AcquireBackend(backend, acquiredAt)
	if !ok {
		t.Fatal("AcquireBackend() rejected the second delayed request")
	}
	beforeCompletion := time.Now()
	first(domain.InferenceFailure)
	second(domain.InferenceFailure)
	afterCompletion := time.Now()

	snapshot := manager.Snapshot(1, afterCompletion)
	if snapshot.CircuitState != domain.CircuitOpen || snapshot.CircuitFailures != 2 || snapshot.GatewayInflight != 0 {
		t.Fatalf("snapshot after delayed completions = %+v", snapshot)
	}
	lowerRetryAt := beforeCompletion.Add(5 * time.Second)
	upperRetryAt := afterCompletion.Add(5 * time.Second)
	if snapshot.CircuitRetryAt.Before(lowerRetryAt) || snapshot.CircuitRetryAt.After(upperRetryAt) {
		t.Fatalf("circuit retry at = %s, want completion-time range [%s, %s]", snapshot.CircuitRetryAt, lowerRetryAt, upperRetryAt)
	}
}

func TestManagerOpenCircuitRejectsUntilHalfOpenProbe(t *testing.T) {
	fake := fakevllm.New()
	server := httptest.NewServer(fake.Handler())
	defer server.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	manager := monitor.NewManager(ctx, monitorOptions(server.Client()))
	defer manager.Shutdown()
	backend := testBackend(server.URL, 1, 1)
	if err := manager.Reconcile([]domain.Backend{backend}); err != nil {
		t.Fatal(err)
	}

	completeBackend(t, manager, backend, time.Now(), domain.InferenceFailure)
	completeBackend(t, manager, backend, time.Now(), domain.InferenceFailure)
	open := manager.Snapshot(1, time.Now())
	if open.CircuitState != domain.CircuitOpen || open.CircuitAvailable || open.CircuitRetryAt.IsZero() {
		t.Fatalf("open snapshot = %+v", open)
	}
	if complete, ok := manager.AcquireBackend(backend, open.CircuitRetryAt.Add(-time.Nanosecond)); ok || complete != nil {
		t.Fatal("AcquireBackend() admitted a request before cooldown")
	}

	probe, ok := manager.AcquireBackend(backend, open.CircuitRetryAt)
	if !ok || probe == nil {
		t.Fatal("AcquireBackend() rejected the half-open probe")
	}
	halfOpen := manager.Snapshot(1, open.CircuitRetryAt)
	if halfOpen.CircuitState != domain.CircuitHalfOpen || halfOpen.CircuitAvailable || halfOpen.CircuitProbesInFlight != 1 || halfOpen.GatewayInflight != 1 {
		t.Fatalf("half-open snapshot = %+v", halfOpen)
	}
	if complete, ok := manager.AcquireBackend(backend, open.CircuitRetryAt); ok || complete != nil {
		t.Fatal("AcquireBackend() admitted a second half-open probe")
	}
	probe(domain.InferenceSuccess)
	closed := manager.Snapshot(1, open.CircuitRetryAt)
	if closed.CircuitState != domain.CircuitClosed || !closed.CircuitAvailable || closed.CircuitFailures != 0 || closed.GatewayInflight != 0 {
		t.Fatalf("closed snapshot = %+v", closed)
	}

	completeBackend(t, manager, backend, time.Now(), domain.InferenceFailure)
	completeBackend(t, manager, backend, time.Now(), domain.InferenceFailure)
	secondOpen := manager.Snapshot(1, time.Now())
	probe, ok = manager.AcquireBackend(backend, secondOpen.CircuitRetryAt)
	if !ok || probe == nil {
		t.Fatal("AcquireBackend() rejected the second half-open probe")
	}
	beforeFailure := time.Now()
	probe(domain.InferenceFailure)
	afterFailure := time.Now()
	reopened := manager.Snapshot(1, afterFailure)
	if reopened.CircuitState != domain.CircuitOpen || reopened.CircuitAvailable || reopened.GatewayInflight != 0 {
		t.Fatalf("reopened snapshot = %+v", reopened)
	}
	lowerRetryAt := beforeFailure.Add(5 * time.Second)
	upperRetryAt := afterFailure.Add(5 * time.Second)
	if reopened.CircuitRetryAt.Before(lowerRetryAt) || reopened.CircuitRetryAt.After(upperRetryAt) {
		t.Fatalf("reopened retry at = %s, want completion-time range [%s, %s]", reopened.CircuitRetryAt, lowerRetryAt, upperRetryAt)
	}
}

func TestManagerBackendCompletionIsIdempotent(t *testing.T) {
	fake := fakevllm.New()
	server := httptest.NewServer(fake.Handler())
	defer server.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	manager := monitor.NewManager(ctx, monitorOptions(server.Client()))
	defer manager.Shutdown()
	backend := testBackend(server.URL, 1, 1)
	if err := manager.Reconcile([]domain.Backend{backend}); err != nil {
		t.Fatal(err)
	}
	at := time.Now()
	complete, ok := manager.AcquireBackend(backend, at)
	if !ok {
		t.Fatal("AcquireBackend() rejected known backend")
	}
	complete(domain.InferenceFailure)
	complete(domain.InferenceFailure)
	snapshot := manager.Snapshot(1, at)
	if snapshot.GatewayInflight != 0 || snapshot.CircuitFailures != 1 {
		t.Fatalf("snapshot after duplicate completion = %+v", snapshot)
	}
}

func TestManagerReconcileKeepsOrResetsCircuitWithWorkerIdentity(t *testing.T) {
	fake := fakevllm.New()
	server := httptest.NewServer(fake.Handler())
	defer server.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	manager := monitor.NewManager(ctx, monitorOptions(server.Client()))
	defer manager.Shutdown()
	backend := testBackend(server.URL, 1, 1)
	if err := manager.Reconcile([]domain.Backend{backend}); err != nil {
		t.Fatal(err)
	}
	base := time.Now()
	completeBackend(t, manager, backend, base, domain.InferenceFailure)
	completeBackend(t, manager, backend, base.Add(time.Second), domain.InferenceFailure)
	if got := manager.Snapshot(backend.ID, base.Add(time.Second)).CircuitState; got != domain.CircuitOpen {
		t.Fatalf("circuit state = %q, want open", got)
	}

	if err := manager.Reconcile([]domain.Backend{backend}); err != nil {
		t.Fatal(err)
	}
	retained := manager.Snapshot(backend.ID, base.Add(time.Second))
	if retained.CircuitState != domain.CircuitOpen || retained.CircuitFailures != 2 {
		t.Fatalf("retained circuit = %+v", retained)
	}

	backend.Name = "replacement"
	if err := manager.Reconcile([]domain.Backend{backend}); err != nil {
		t.Fatal(err)
	}
	reset := manager.Snapshot(backend.ID, base.Add(time.Second))
	if reset.CircuitState != domain.CircuitClosed || reset.CircuitFailures != 0 || !reset.CircuitAvailable {
		t.Fatalf("reset circuit = %+v", reset)
	}
}

func completeBackend(t *testing.T, manager *monitor.Manager, backend domain.Backend, at time.Time, outcome domain.InferenceOutcome) {
	t.Helper()
	complete, ok := manager.AcquireBackend(backend, at)
	if !ok {
		t.Fatalf("AcquireBackend(%d, %s) rejected", backend.ID, at)
	}
	complete(outcome)
}

func TestManagerAdvancesPoolHysteresisWithoutSnapshotReads(t *testing.T) {
	fake := fakevllm.New()
	fake.SetState(fakevllm.State{Running: 32, Waiting: 4, KVCacheUsage: 1})
	server := httptest.NewServer(fake.Handler())
	defer server.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	options := monitorOptions(server.Client())
	options.HealthInterval = 5 * time.Millisecond
	options.MetricsInterval = 5 * time.Millisecond
	options.RecoveryAfter = 1
	options.EWMAWindow = time.Millisecond
	options.PoolThresholds.EnterWindow = 30 * time.Millisecond
	manager := monitor.NewManager(ctx, options)
	defer manager.Shutdown()
	if err := manager.Reconcile([]domain.Backend{testBackend(server.URL, 1, 9)}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	for {
		runtime := manager.Snapshot(1, time.Now())
		if runtime.Healthy && runtime.MetricsFresh && runtime.Pressure >= 1.4 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("backend did not become pressured: %+v", runtime)
		}
		time.Sleep(time.Millisecond)
	}
	time.Sleep(options.PoolThresholds.EnterWindow + 3*options.MetricsInterval)
	if state := manager.PoolSnapshot(9, time.Now()).State; state != domain.PoolEmergency {
		t.Fatalf("first pool read after sustained pressure = %s, want emergency", state)
	}
}
