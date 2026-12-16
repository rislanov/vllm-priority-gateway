package monitor_test

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/rislanov/vllm-priority-gateway/internal/coordination"
	"github.com/rislanov/vllm-priority-gateway/internal/domain"
	"github.com/rislanov/vllm-priority-gateway/internal/monitor"
)

type publicationBarrier struct {
	circuitCoordinatorStub
	entered, release chan struct{}
	calls            atomic.Int32
	firstErr         error
}

func (c *publicationBarrier) Reconcile(ctx context.Context, ids []coordination.BackendIdentity) error {
	if c.calls.Add(1) == 1 {
		close(c.entered)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-c.release:
		}
		if c.firstErr != nil {
			return c.firstErr
		}
	}
	return c.circuitCoordinatorStub.Reconcile(ctx, ids)
}

type offlineTransport struct{}

func (offlineTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, errors.New("offline")
}

func TestBackendPublicationOrder(t *testing.T) {
	old := testBackend("http://old.invalid", 1, 1)
	replacement := old
	replacement.BaseURL = "http://new.invalid"
	disabled := old
	disabled.Enabled = false
	draining := old
	draining.Draining = true
	for _, tc := range []struct {
		name          string
		before, after []domain.Backend
	}{
		{"add", nil, []domain.Backend{old}},
		{"delete", []domain.Backend{old}, nil},
		{"disable", []domain.Backend{old}, []domain.Backend{disabled}},
		{"drain", []domain.Backend{old}, []domain.Backend{draining}},
		{"replace", []domain.Backend{old}, []domain.Backend{replacement}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				barrier := &publicationBarrier{entered: make(chan struct{}), release: make(chan struct{})}
				opts := monitorOptions(&http.Client{Transport: offlineTransport{}})
				opts.CircuitCoordinator = barrier
				opts.ReplicaID = uuid.New()
				opts.ProbeTTL = time.Minute
				m := monitor.NewManager(t.Context(), opts)
				defer m.Shutdown()
				first, second := make(chan error, 1), make(chan error, 1)
				go func() { first <- m.ReconcileCurrent(func() []domain.Backend { return tc.before }) }()
				<-barrier.entered
				selected := make(chan struct{})
				go func() { second <- m.ReconcileCurrent(func() []domain.Backend { close(selected); return tc.after }) }()
				synctest.Wait()
				select {
				case <-selected:
					t.Error("snapshot selected while previous publication still active")
				default:
				}
				close(barrier.release)
				if err := <-first; err != nil {
					t.Fatal(err)
				}
				if err := <-second; err != nil {
					t.Fatal(err)
				}
				if len(tc.after) == 0 || !tc.after[0].Enabled {
					if m.WorkerCount() != 0 {
						t.Fatal("removed backend was restored")
					}
				} else if _, ok := m.BackendHealth(tc.after[0], time.Now()); !ok || m.WorkerCount() != 1 {
					t.Fatal("latest backend lost")
				}
			})
		})
	}
}

func TestBackendPublicationRetrySameRevision(t *testing.T) {
	barrier := &publicationBarrier{entered: make(chan struct{}), release: make(chan struct{}), firstErr: errors.New("temporary")}
	close(barrier.release)
	opts := monitorOptions(&http.Client{Transport: offlineTransport{}})
	opts.CircuitCoordinator = barrier
	opts.ReplicaID = uuid.New()
	opts.ProbeTTL = time.Minute
	m := monitor.NewManager(t.Context(), opts)
	defer m.Shutdown()
	backend := testBackend("http://backend.invalid", 1, 1)
	current := func() []domain.Backend { return []domain.Backend{backend} }
	if err := m.ReconcileCurrent(current); !errors.Is(err, barrier.firstErr) {
		t.Fatal(err)
	}
	for range 2 {
		if err := m.ReconcileCurrent(current); err != nil {
			t.Fatal(err)
		}
		if _, ok := m.BackendHealth(backend, time.Now()); !ok {
			t.Fatal("retry did not install worker")
		}
	}
	if barrier.calls.Load() != 3 {
		t.Fatal("skipped repeated publication")
	}
}

func TestShutdownCancelsQueuedPublication(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := monitor.NewManager(t.Context(), monitorOptions(&http.Client{Transport: offlineTransport{}}))
		entered, release := make(chan struct{}), make(chan struct{})
		first, second := make(chan error, 1), make(chan error, 1)
		go func() {
			first <- m.ReconcileCurrent(func() []domain.Backend {
				close(entered)
				<-release
				return nil
			})
		}()
		<-entered
		go func() {
			second <- m.ReconcileCurrent(func() []domain.Backend {
				t.Error("queued publisher read a snapshot after shutdown")
				return nil
			})
		}()
		synctest.Wait()
		m.Shutdown()
		if err := <-second; !errors.Is(err, context.Canceled) {
			t.Errorf("queued publication: %v", err)
		}
		close(release)
		if err := <-first; !errors.Is(err, context.Canceled) {
			t.Errorf("active publication: %v", err)
		}
	})
}
