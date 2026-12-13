package httpapi_test

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rislanov/vllm-priority-gateway/internal/analytics"
	"github.com/rislanov/vllm-priority-gateway/internal/apikey"
	"github.com/rislanov/vllm-priority-gateway/internal/coordination/local"
	"github.com/rislanov/vllm-priority-gateway/internal/domain"
	"github.com/rislanov/vllm-priority-gateway/internal/gateway"
	"github.com/rislanov/vllm-priority-gateway/internal/httpapi"
	"github.com/rislanov/vllm-priority-gateway/internal/observability"
	"github.com/rislanov/vllm-priority-gateway/internal/proxy"
	"github.com/rislanov/vllm-priority-gateway/internal/registry"
	"github.com/rislanov/vllm-priority-gateway/internal/routing"
)

type pressureStore struct {
	persisted chan analytics.RequestRecord
}

func (s pressureStore) InsertUsageBatch(_ context.Context, batch []analytics.RequestRecord) error {
	for _, row := range batch {
		s.persisted <- row
	}
	return nil
}
func (pressureStore) DeleteUsageBefore(context.Context, time.Time) (int64, error) { return 0, nil }

type pressureUpstream struct {
	started chan struct{}
	release chan struct{}
}

func (pressureUpstream) Estimate(_ context.Context, req gateway.EstimationRequest) (gateway.TokenEstimate, *gateway.APIError) {
	return gateway.TokenEstimate{InputTokens: []int64{2}, Kind: "upstream", Profile: req.Pool.RequestSizeAdmission.EstimationProfile}, nil
}

func (u pressureUpstream) Forward(ctx context.Context, w http.ResponseWriter, r proxy.Request) proxy.Result {
	result := proxy.Result{BackendID: r.Target.Backend.ID, Status: 200, ResponseStarted: true}
	if r.Priority == 100 {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: {}\n\n")
		w.(http.Flusher).Flush()
		u.started <- struct{}{}
		select {
		case <-u.release:
			io.WriteString(w, "data: [DONE]\n\n")
			result.UsageParseFailure = "sse"
		case <-ctx.Done():
			r.Target.Complete(domain.InferenceNeutral)
			result.Cancelled = true
			result.Err = ctx.Err()
			return result
		}
	} else {
		io.WriteString(w, `{"ok":true}`)
		result.Usage = &domain.TokenUsage{InputTokens: 2, OutputTokens: 3}
	}
	r.Target.Complete(domain.InferenceSuccess)
	return result
}

func pressureHandler(t *testing.T, upstream pressureUpstream, observer gateway.Observer) (http.Handler, *local.AdmissionCoordinator, string, string) {
	t.Helper()
	secret := []byte(strings.Repeat("s", 32))
	raw, key := testKey(t)
	critical, err := apikey.Generate(bytes.NewReader(bytes.Repeat([]byte{0x34}, 32)))
	if err != nil {
		t.Fatal(err)
	}
	background := backgroundClient()
	background.MaxConcurrency = 10000
	pool := domain.ModelPool{
		ID: 10, Revision: 1, Enabled: true, PublicModelName: "public-model", UpstreamModelName: "upstream",
		RequestSizeAdmission: domain.RequestSizePolicy{
			Enabled: true, EstimationProfile: "qualified-v1", MaxOutstandingTokens: 1000000,
			Limits: domain.RequestSizeLimits{MaxInputTokens: 100, MaxOutputTokens: 10, DefaultOutputTokens: 10},
		},
	}
	reg := registry.New(staticLoader{data: registry.Data{
		Revision: 1,
		Clients: []domain.Client{
			background,
			{ID: 2, Revision: 1, Enabled: true, Name: "critical", PriorityClass: domain.PriorityCritical, VLLMPriority: -100, MaxConcurrency: 1, TokensPerMinute: 10},
		},
		Keys:  []domain.APIKey{key, {ID: 3, ClientID: 2, Prefix: critical.Prefix, SecretHash: apikey.Digest(secret, critical.Value), CreatedAt: testNow}},
		Pools: []domain.ModelPool{pool}, Access: []domain.ClientModelAccess{{ClientID: 1, ModelPoolID: 10, Enabled: true}, {ClientID: 2, ModelPoolID: 10, Enabled: true}},
		Backends: []domain.Backend{{ID: 20, ModelPoolID: 10, Enabled: true, Name: "gpu", BaseURL: "http://gpu.invalid", CapacityHint: 1, RunningSoftLimit: 8}},
	}})
	if err := reg.Reload(context.Background()); err != nil {
		t.Fatal(err)
	}
	now := func() time.Time { return testNow }
	admission := local.NewAdmissionCoordinator(now)
	rt := &runtimeStub{
		pool:     domain.PoolRuntime{PoolID: 10, State: domain.PoolNormal, AvailableBackends: 1},
		runtimes: map[int64]domain.BackendRuntime{20: {BackendID: 20, Healthy: true, MetricsFresh: true, State: domain.BackendHealthy, CircuitAvailable: true}},
	}
	svc := gateway.New(gateway.Dependencies{
		Registry: reg, HMACSecret: secret, Admission: admission, Now: now, Runtime: rt,
		Router:    routing.NewWithSessionAffinity(.02, 1, routing.FixedSource(0)),
		Forwarder: upstream, InputEstimator: upstream, Observer: observer,
	})
	var id atomic.Int64
	return httpapi.NewPublicHandler(svc, 1024, func() (string, error) { return strconv.FormatInt(id.Add(1), 10), nil }), admission, raw, critical.Value
}

func pressureRequest(ctx context.Context, h http.Handler, key string, stream bool) *httptest.ResponseRecorder {
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/completions", strings.NewReader(`{"model":"public-model","prompt":"hi","stream":`+strconv.FormatBool(stream)+`}`))
	req.Header.Set("Authorization", "Bearer "+key)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	return w
}

func pressureResources() (int, int64) {
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return runtime.NumGoroutine(), int64(m.HeapAlloc)
}

func TestCriticalCompletesWith1025BackgroundStreams(t *testing.T) {
	for _, state := range []string{"healthy", "full", "closed"} {
		t.Run(state, func(t *testing.T) { exerciseOpenStreams(t, state) })
	}
}

func pressureRecorder(t *testing.T, state string, store pressureStore) *analytics.Recorder {
	t.Helper()
	if state == "full" {
		r, _, release := newBlockedAnalyticsRecorder(t)
		t.Cleanup(func() { release(); closeAnalyticsRecorder(t, r) })
		fillRecorderBehindReservedRequest(t, r, "filled")
		if r.Snapshot().Depth != 1024 {
			t.Fatalf("queue not full: %+v", r.Snapshot())
		}
		return r
	}
	r := analytics.NewRecorder(store, 0, nil, nil)
	t.Cleanup(func() { closeAnalyticsRecorder(t, r) })
	if state == "closed" {
		closeAnalyticsRecorder(t, r)
	}
	return r
}

func exerciseOpenStreams(t *testing.T, state string) {
	const count = 1025
	store := pressureStore{make(chan analytics.RequestRecord, count+1)}
	recorder := pressureRecorder(t, state, store)
	initialDepth := recorder.Snapshot().Depth
	up := pressureUpstream{make(chan struct{}, count), make(chan struct{})}
	handler, admission, bg, critical := pressureHandler(t, up, observability.Multi(recorder))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait() }()
	done := make(chan *httptest.ResponseRecorder, count)
	baselineG, baselineHeap := pressureResources()
	for range count {
		wg.Add(1)
		go func() { defer wg.Done(); done <- pressureRequest(ctx, handler, bg, true) }()
	}
	for i := range count {
		select {
		case <-up.started:
		case w := <-done:
			t.Fatalf("stream finished early: %d %s", w.Code, w.Body)
		case <-ctx.Done():
			t.Fatalf("only %d streams open", i)
		}
	}
	if admission.PoolInflight(10) != count || admission.PoolOutstandingTokens(10) == 0 || recorder.Snapshot().Depth != initialDepth {
		t.Fatal("open streams must hold admission reservations only")
	}
	openG, openHeap := pressureResources()
	started := time.Now()
	w := pressureRequest(ctx, handler, critical, false)
	if w.Code != 200 || w.Body.String() != `{"ok":true}` {
		t.Fatalf("critical: %d %s", w.Code, w.Body)
	}
	t.Logf("critical latency %v with %d streams open", time.Since(started), count)
	if state == "healthy" {
		select {
		case row := <-store.persisted:
			if row.ClientID != 2 || !row.UsageAvailable {
				t.Fatalf("critical row: %+v", row)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("critical row did not persist while streams open")
		}
	} else {
		close(up.release) // Burst all completions while the store remains unavailable.
	}
	for range count {
		if state == "healthy" {
			select {
			case up.release <- struct{}{}:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
		select {
		case w := <-done:
			if !w.Flushed || w.Body.String() != "data: {}\n\ndata: [DONE]\n\n" {
				t.Fatalf("stream: %d %s", w.Code, w.Body)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if admission.PoolInflight(10) != 0 || admission.PoolOutstandingTokens(10) != 0 {
		t.Fatalf("inflight %d, outstanding %d", admission.PoolInflight(10), admission.PoolOutstandingTokens(10))
	}
	if state != "healthy" {
		s := recorder.Snapshot()
		t.Logf("burst %+v", s)
		if s.QueueFull+s.Closed != count+1 || s.Depth != initialDepth || s.Failed != 0 {
			t.Fatalf("unexpected burst: %+v", s)
		}
		return
	}
	wg.Wait()
	started = time.Now()
	closeAnalyticsRecorder(t, recorder)
	t.Logf("drain %v snapshot %+v", time.Since(started), recorder.Snapshot())
	if len(store.persisted) != count || recorder.Snapshot().QueueFull != 0 {
		t.Fatalf("persisted %d stream rows, want %d", len(store.persisted), count)
	}
	for range count {
		if row := <-store.persisted; row.ClientID != 1 || row.UsageAvailable {
			t.Fatalf("unexpected stream row %+v", row)
		}
	}
	endG, endHeap := pressureResources()
	runtime.KeepAlive(handler)
	t.Logf("goroutines %d/%d/%d heap bytes %d/%d/%d (baseline/open/drained)", baselineG, openG, endG, baselineHeap, openHeap, endHeap)
}

func TestDroppedAnalyticsPreservesUsageAccounting(t *testing.T) {
	for _, state := range []string{"healthy", "full", "closed"} {
		t.Run(state, func(t *testing.T) {
			recorder := pressureRecorder(t, state, pressureStore{make(chan analytics.RequestRecord, 5)})
			metrics := observability.NewMetrics()
			var logs bytes.Buffer
			logger := observability.NewLogger(slog.New(slog.NewJSONHandler(&logs, nil)))
			up := pressureUpstream{make(chan struct{}, 1), make(chan struct{})}
			handler, admission, bg, critical := pressureHandler(t, up, observability.Multi(metrics, logger, recorder))
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			// With a fixed clock and ten TPM, two five-token requests must succeed.
			for _, status := range []int{200, 200, 429} {
				w := pressureRequest(ctx, handler, critical, false)
				if w.Code != status {
					t.Fatalf("want %d, got %d %s", status, w.Code, w.Body)
				}
			}
			for _, disconnect := range []bool{true, false} {
				streamCtx, stop := context.WithCancel(ctx)
				done := make(chan *httptest.ResponseRecorder, 1)
				go func() { done <- pressureRequest(streamCtx, handler, bg, true) }()
				awaitSignal(t, up.started, "first SSE flush")
				if disconnect {
					stop()
				} else {
					close(up.release)
				}
				select {
				case w := <-done:
					stop()
					want := "data: {}\n\n"
					if !disconnect {
						want += "data: [DONE]\n\n"
					}
					if !w.Flushed || w.Body.String() != want {
						t.Fatalf("stream: %d %s", w.Code, w.Body)
					}
				case <-ctx.Done():
					stop()
					t.Fatal(ctx.Err())
				}
			}
			if admission.PoolOutstandingTokens(10) != 0 || admission.PoolInflight(10) != 0 {
				t.Fatal("leaked token or concurrency reservation")
			}
			if strings.Count(logs.String(), `"msg":"request completed"`) != 5 || strings.Count(logs.String(), `"usageKnown":false`) != 2 || strings.Count(logs.String(), `"usageKnown":true`) != 2 {
				t.Fatalf("unexpected completion logs: %s", logs.String())
			}
			w := httptest.NewRecorder()
			metrics.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
			for _, line := range []string{
				`llmgw_requests_total{client="critical",model="public-model",priority_class="critical",status_class="2xx"} 2`,
				`llmgw_requests_total{client="critical",model="public-model",priority_class="critical",status_class="4xx"} 1`,
				`llmgw_input_tokens_total{client="critical",model="public-model"} 4`,
				`llmgw_output_tokens_total{client="critical",model="public-model"} 6`,
				`llmgw_usage_parse_failures_total{format="sse"} 1`,
				`llmgw_backend_requests_inflight{backend="gpu",model="public-model"} 0`,
				`llmgw_requests_inflight{model="public-model",priority_class="background"} 0`,
				`llmgw_requests_inflight{model="public-model",priority_class="critical"} 0`,
			} {
				if !strings.Contains(w.Body.String(), line+"\n") {
					t.Errorf("missing metric %s", line)
				}
			}
			s := recorder.Snapshot()
			if state == "full" && s.QueueFull != 5 || state == "closed" && s.Closed != 5 || state == "healthy" && s.QueueFull+s.Closed != 0 {
				t.Fatalf("snapshot: %+v", s)
			}
		})
	}
}

// The fixture deliberately generates the same ID for every request. A panic
// after response commitment must release the guard before the next request.
func TestActiveRequestIDReleasedOnAbort(t *testing.T) {
	raw, key := testKey(t)
	h, _ := newFixture(t, fixtureOptions{client: enabledClient(), key: key, forwarder: committedErrorForwarder{}})
	for range 2 {
		func() {
			defer func() {
				if got := recover(); got != http.ErrAbortHandler {
					t.Fatalf("expected upstream abort, got %v", got)
				}
			}()
			pressureRequest(context.Background(), h, raw, false)
		}()
	}
}
