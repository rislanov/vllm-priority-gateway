package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rislanov/vllm-priority-gateway/internal/admission"
	"github.com/rislanov/vllm-priority-gateway/internal/analytics"
	"github.com/rislanov/vllm-priority-gateway/internal/apikey"
	"github.com/rislanov/vllm-priority-gateway/internal/domain"
	"github.com/rislanov/vllm-priority-gateway/internal/gateway"
	"github.com/rislanov/vllm-priority-gateway/internal/httpapi"
	"github.com/rislanov/vllm-priority-gateway/internal/observability"
	"github.com/rislanov/vllm-priority-gateway/internal/proxy"
	"github.com/rislanov/vllm-priority-gateway/internal/registry"
	"github.com/rislanov/vllm-priority-gateway/internal/routing"
	"github.com/rislanov/vllm-priority-gateway/internal/store"
)

var testNow = time.Unix(1_700_000_000, 0).UTC()

func TestPublicAuthenticationCasesUseSameUnauthorizedEnvelope(t *testing.T) {
	raw, key := testKey(t)
	cases := []struct {
		name   string
		raw    string
		client domain.Client
		key    domain.APIKey
	}{
		{name: "unknown", raw: "llmgw_unknown_unknown_unknown_unknown_unknown", client: enabledClient(), key: key},
		{name: "revoked", raw: raw, client: enabledClient(), key: withRevoked(key)},
		{name: "expired", raw: raw, client: enabledClient(), key: withExpiry(key, testNow.Add(-time.Second))},
		{name: "disabled client", raw: raw, client: disabledClient(), key: key},
	}
	var firstBody string
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			handler, _ := newFixture(t, fixtureOptions{client: tt.client, key: tt.key})
			request := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
			request.Header.Set("Authorization", "Bearer "+tt.raw)
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			if response.Code != http.StatusUnauthorized {
				t.Fatalf("status = %d", response.Code)
			}
			if firstBody == "" {
				firstBody = response.Body.String()
			} else if response.Body.String() != firstBody {
				t.Fatalf("unauthorized body differs: %s != %s", response.Body.String(), firstBody)
			}
			assertErrorCode(t, response.Body.Bytes(), "invalid_api_key")
		})
	}
}

func TestInvalidAPIKeyIsRejectedBeforeReadingRequestBody(t *testing.T) {
	_, key := testKey(t)
	handler, _ := newFixture(t, fixtureOptions{client: enabledClient(), key: key})
	body := &readTrackingBody{}
	request := httptest.NewRequest(http.MethodPost, "/v1/completions", nil)
	request.Body = body
	request.ContentLength = -1
	request.Header.Set("Authorization", "Bearer llmgw_unknown_unknown_unknown_unknown_unknown")
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if response.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d body=%s", response.Code, response.Body.String())
	}
	if body.reads != 0 {
		t.Fatalf("invalid API key caused %d body reads", body.reads)
	}
}

func TestModelsListsOnlyExplicitEnabledAccess(t *testing.T) {
	raw, key := testKey(t)
	handler, _ := newFixture(t, fixtureOptions{client: enabledClient(), key: key, extraPools: true})
	request := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	request.Header.Set("Authorization", "Bearer "+raw)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("status = %d body=%s", response.Code, response.Body.String())
	}
	var body struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if len(body.Data) != 1 || body.Data[0].ID != "public-model" {
		t.Fatalf("models = %+v", body.Data)
	}
}

func TestLoadEndpointReturnsCurrentPoolLevelForPolling(t *testing.T) {
	raw, key := testKey(t)
	handler, runtime := newFixture(t, fixtureOptions{client: enabledClient(), key: key, poolState: domain.PoolBusy})
	runtime.pool.BestBackendPressure = .82
	runtime.pool.GatewayInflight = 11
	runtime.pool.TotalWaiting = 3
	request := httptest.NewRequest(http.MethodGet, "/v1/load?model=public-model", nil)
	request.Header.Set("Authorization", "Bearer "+raw)
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d body=%s", response.Code, response.Body.String())
	}
	if got := response.Header().Get("Cache-Control"); got != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", got)
	}
	if got := response.Header().Get("X-Request-Id"); got != "fixed-gateway-id" {
		t.Fatalf("X-Request-Id = %q, want fixed-gateway-id", got)
	}
	var body struct {
		Model               string            `json:"model"`
		Level               gateway.LoadLevel `json:"level"`
		PoolState           domain.PoolState  `json:"poolState"`
		BestBackendPressure float64           `json:"bestBackendPressure"`
		AvailableBackends   int               `json:"availableBackends"`
		WaitingRequests     float64           `json:"waitingRequests"`
		GatewayInflight     int               `json:"gatewayInflight"`
		ConfigRevision      int64             `json:"configRevision"`
		EvaluatedAt         time.Time         `json:"evaluatedAt"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Model != "public-model" || body.Level != gateway.LoadMedium || body.PoolState != domain.PoolBusy ||
		body.BestBackendPressure != .82 || body.AvailableBackends != 1 || body.WaitingRequests != 3 ||
		body.GatewayInflight != 11 || body.ConfigRevision != 1 || !body.EvaluatedAt.Equal(testNow) {
		t.Fatalf("load response = %+v", body)
	}
}

func TestLoadEndpointUsesExistingAuthenticationAndModelAccessErrors(t *testing.T) {
	raw, key := testKey(t)
	handler, _ := newFixture(t, fixtureOptions{client: enabledClient(), key: key, extraPools: true})
	tests := []struct {
		name      string
		target    string
		token     string
		status    int
		errorCode string
	}{
		{name: "missing bearer", target: "/v1/load?model=public-model", status: http.StatusUnauthorized, errorCode: "invalid_api_key"},
		{name: "missing model", target: "/v1/load", token: raw, status: http.StatusBadRequest, errorCode: "invalid_request_error"},
		{name: "model not allowed", target: "/v1/load?model=not-allowed", token: raw, status: http.StatusForbidden, errorCode: "model_not_allowed"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodGet, tt.target, nil)
			if tt.token != "" {
				request.Header.Set("Authorization", "Bearer "+tt.token)
			}
			response := httptest.NewRecorder()

			handler.ServeHTTP(response, request)

			if response.Code != tt.status {
				t.Fatalf("status = %d body=%s, want %d", response.Code, response.Body.String(), tt.status)
			}
			if got := response.Header().Get("Cache-Control"); got != "no-store" {
				t.Fatalf("Cache-Control = %q, want no-store", got)
			}
			assertErrorCode(t, response.Body.Bytes(), tt.errorCode)
		})
	}
}

func TestLoadEndpointDoesNotRecordInferenceAnalytics(t *testing.T) {
	raw, key := testKey(t)
	observer := &recordingObserver{}
	handler, _ := newFixture(t, fixtureOptions{client: enabledClient(), key: key, observer: observer})
	request := httptest.NewRequest(http.MethodGet, "/v1/load?model=public-model", nil)
	request.Header.Set("Authorization", "Bearer "+raw)
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d body=%s", response.Code, response.Body.String())
	}
	if events := observer.Events(); len(events) != 0 {
		t.Fatalf("load polling recorded inference events: %+v", events)
	}
}

func TestForwardRewritesModelAndClientControlledPriority(t *testing.T) {
	raw, key := testKey(t)
	forwarder := &capturingForwarder{}
	handler, _ := newFixture(t, fixtureOptions{client: enabledClient(), key: key, forwarder: forwarder})
	request := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"public-model","priority":-999,"input":"hello"}`))
	request.Header.Set("Authorization", "Bearer "+raw)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-Vllm-Priority", "-999")
	request.Header.Set("X-Request-Id", "parent-request")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("status = %d body=%s", response.Code, response.Body.String())
	}
	captured := forwarder.Request()
	if captured.Priority != -10 || captured.Headers.Get("X-Vllm-Priority") != "" {
		t.Fatalf("captured priority = %+v", captured)
	}
	var upstream map[string]json.RawMessage
	if err := json.Unmarshal(captured.Body, &upstream); err != nil {
		t.Fatal(err)
	}
	var model string
	if err := json.Unmarshal(upstream["model"], &model); err != nil {
		t.Fatal(err)
	}
	if model != "upstream-model" {
		t.Fatalf("upstream model = %q", model)
	}
	if _, exists := upstream["priority"]; exists {
		t.Fatal("client JSON priority reached upstream")
	}
	if response.Header().Get("X-Request-Id") != "fixed-gateway-id" {
		t.Fatalf("response request ID = %q", response.Header().Get("X-Request-Id"))
	}
}

func TestSessionAffinityPrefersRendezvousBackendAndStripsHeader(t *testing.T) {
	for _, header := range []string{gateway.SessionAffinityHeader, "X-Opencode-Session", "X-Claude-Code-Session-Id", "Session-Id", "Session_id", "X-Session-Affinity", "X-Session-Id"} {
		t.Run(header, func(t *testing.T) {
			raw, key := testKey(t)
			forwarder := &capturingForwarder{}
			handler, _ := newFixture(t, fixtureOptions{
				client: enabledClient(), key: key, forwarder: forwarder, sessionAffinityBackends: true,
			})
			request := httptest.NewRequest(http.MethodPost, "/v1/completions", strings.NewReader(`{"model":"public-model"}`))
			request.Header.Set("Authorization", "Bearer "+raw)
			request.Header.Set(header, "alpha")
			response := httptest.NewRecorder()

			handler.ServeHTTP(response, request)

			if response.Code != http.StatusOK {
				t.Fatalf("status = %d body=%s", response.Code, response.Body.String())
			}
			captured := forwarder.Request()
			if captured.Target.Backend.ID != 22 {
				t.Fatalf("backend = %d, want rendezvous backend 22", captured.Target.Backend.ID)
			}
			if got := captured.Headers.Get(header); got != "" {
				t.Fatalf("session affinity header reached upstream: %q", got)
			}

		})
	}
}

func TestPiClientRequestIDProvidesSessionAffinity(t *testing.T) {
	raw, key := testKey(t)
	forwarder := &capturingForwarder{}
	handler, _ := newFixture(t, fixtureOptions{
		client: enabledClient(), key: key, forwarder: forwarder, sessionAffinityBackends: true,
	})
	request := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"public-model","input":"hello"}`))
	request.Header.Set("Authorization", "Bearer "+raw)
	request.Header.Set("User-Agent", "pi (linux 6.0; x64)")
	request.Header.Set("X-Client-Request-Id", "alpha")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("status = %d body=%s", response.Code, response.Body.String())
	}
	captured := forwarder.Request()
	if captured.Target.Backend.ID != 22 {
		t.Fatalf("backend = %d, want rendezvous backend 22", captured.Target.Backend.ID)
	}
	if got := captured.Headers.Get("X-Client-Request-Id"); got != "" {
		t.Fatalf("Pi session fallback reached upstream: %q", got)
	}
}

func TestGenericClientRequestIDIsPreservedWithoutAffinity(t *testing.T) {
	raw, key := testKey(t)
	forwarder := &capturingForwarder{}
	handler, _ := newFixture(t, fixtureOptions{
		client: enabledClient(), key: key, forwarder: forwarder, sessionAffinityBackends: true,
	})
	request := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"public-model","input":"hello"}`))
	request.Header.Set("Authorization", "Bearer "+raw)
	request.Header.Set("User-Agent", "other-client/1.0")
	request.Header.Set("X-Client-Request-Id", "request-1")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("status = %d body=%s", response.Code, response.Body.String())
	}
	captured := forwarder.Request()
	if captured.Target.Backend.ID != 20 {
		t.Fatalf("backend = %d, want least-pressure backend 20", captured.Target.Backend.ID)
	}
	if got := captured.Headers.Get("X-Client-Request-Id"); got != "request-1" {
		t.Fatalf("generic request ID = %q", got)
	}
}

func TestClaudeSessionAffinityPreservesClientRequestID(t *testing.T) {
	raw, key := testKey(t)
	forwarder := &capturingForwarder{}
	handler, _ := newFixture(t, fixtureOptions{
		client: enabledClient(), key: key, forwarder: forwarder, sessionAffinityBackends: true,
	})
	request := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"public-model","input":"hello"}`))
	request.Header.Set("Authorization", "Bearer "+raw)
	request.Header.Set("User-Agent", "claude-cli/2.1.86")
	request.Header.Set("X-Claude-Code-Session-Id", "alpha")
	request.Header.Set("X-Client-Request-Id", "request-1")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("status = %d body=%s", response.Code, response.Body.String())
	}
	captured := forwarder.Request()
	if captured.Target.Backend.ID != 22 {
		t.Fatalf("backend = %d, want rendezvous backend 22", captured.Target.Backend.ID)
	}
	if got := captured.Headers.Get("X-Claude-Code-Session-Id"); got != "" {
		t.Fatalf("Claude session ID reached upstream: %q", got)
	}
	if got := captured.Headers.Get("X-Client-Request-Id"); got != "request-1" {
		t.Fatalf("Claude request ID = %q", got)
	}
}

func TestRequestWithoutSessionAffinityUsesLeastPressure(t *testing.T) {
	raw, key := testKey(t)
	for _, sessionID := range []string{"", "   \t"} {
		t.Run(strconv.Quote(sessionID), func(t *testing.T) {
			forwarder := &capturingForwarder{}
			handler, _ := newFixture(t, fixtureOptions{
				client: enabledClient(), key: key, forwarder: forwarder, sessionAffinityBackends: true,
			})
			request := httptest.NewRequest(http.MethodPost, "/v1/completions", strings.NewReader(`{"model":"public-model"}`))
			request.Header.Set("Authorization", "Bearer "+raw)
			if sessionID != "" {
				request.Header.Set(gateway.SessionAffinityHeader, sessionID)
			}
			response := httptest.NewRecorder()

			handler.ServeHTTP(response, request)

			if response.Code != http.StatusOK {
				t.Fatalf("status = %d body=%s", response.Code, response.Body.String())
			}
			if got := forwarder.Request().Target.Backend.ID; got != 20 {
				t.Fatalf("backend = %d, want least-pressure backend 20", got)
			}
		})
	}
}

func TestSessionAffinityOverrideStripsAliasesAndPreservesGenericRequestID(t *testing.T) {
	raw, key := testKey(t)
	forwarder := &capturingForwarder{}
	handler, _ := newFixture(t, fixtureOptions{
		client: enabledClient(), key: key, forwarder: forwarder, sessionAffinityBackends: true,
	})
	request := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"public-model","input":"hello"}`))
	request.Header.Set("Authorization", "Bearer "+raw)
	aliases := []string{"X-Opencode-Session", "X-Claude-Code-Session-Id", "Session-Id", "Session_id", "X-Session-Affinity", "X-Session-Id"}
	for _, name := range aliases {
		request.Header.Set(name, "different-session")
	}
	request.Header.Set(gateway.SessionAffinityHeader, "alpha")
	request.Header.Set("X-Client-Request-Id", "request-1")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("status = %d body=%s", response.Code, response.Body.String())
	}
	captured := forwarder.Request()
	if captured.Target.Backend.ID != 22 {
		t.Fatalf("override selected backend %d, want 22", captured.Target.Backend.ID)
	}
	for _, name := range append(aliases, gateway.SessionAffinityHeader) {
		if len(captured.Headers.Values(name)) != 0 {
			t.Fatalf("%s reached upstream", name)
		}
		if request.Header.Get(name) == "" {
			t.Fatalf("incoming %s was mutated", name)
		}
	}
	if got := captured.Headers.Get("X-Client-Request-Id"); got != "request-1" {
		t.Fatalf("generic request ID = %q", got)
	}
}

func TestSessionAffinityKeyIncludesClientAndPoolIdentity(t *testing.T) {
	tests := []struct {
		name          string
		clientID      int64
		poolID        int64
		wantBackendID int64
	}{
		{name: "client one pool ten", clientID: 1, poolID: 10, wantBackendID: 22},
		{name: "client two pool ten", clientID: 2, poolID: 10, wantBackendID: 21},
		{name: "client one pool eleven", clientID: 1, poolID: 11, wantBackendID: 20},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			raw, key := testKey(t)
			client := enabledClient()
			client.ID = tt.clientID
			key.ClientID = tt.clientID
			forwarder := &capturingForwarder{}
			handler, _ := newFixture(t, fixtureOptions{
				client: client, key: key, poolID: tt.poolID, forwarder: forwarder, sessionAffinityBackends: true,
			})
			request := httptest.NewRequest(http.MethodPost, "/v1/completions", strings.NewReader(`{"model":"public-model"}`))
			request.Header.Set("Authorization", "Bearer "+raw)
			request.Header.Set(gateway.SessionAffinityHeader, "session-1")
			response := httptest.NewRecorder()

			handler.ServeHTTP(response, request)

			if response.Code != http.StatusOK {
				t.Fatalf("status = %d body=%s", response.Code, response.Body.String())
			}
			if got := forwarder.Request().Target.Backend.ID; got != tt.wantBackendID {
				t.Fatalf("backend = %d, want %d", got, tt.wantBackendID)
			}
		})
	}
}

func TestSessionAffinityRejectsOversizedIdentifier(t *testing.T) {
	for _, header := range []string{gateway.SessionAffinityHeader, "X-Opencode-Session", "X-Claude-Code-Session-Id", "Session-Id", "Session_id", "X-Session-Affinity", "X-Session-Id"} {
		t.Run(header, func(t *testing.T) {
			raw, key := testKey(t)
			forwarder := &capturingForwarder{}
			handler, _ := newFixture(t, fixtureOptions{client: enabledClient(), key: key, forwarder: forwarder})
			request := httptest.NewRequest(http.MethodPost, "/v1/completions", strings.NewReader(`{"model":"public-model"}`))
			request.Header.Set("Authorization", "Bearer "+raw)
			request.Header.Set(header, strings.Repeat("s", gateway.MaxSessionAffinityIDBytes+1))
			response := httptest.NewRecorder()

			handler.ServeHTTP(response, request)

			if response.Code != http.StatusBadRequest {
				t.Fatalf("status = %d body=%s", response.Code, response.Body.String())
			}
			assertErrorCode(t, response.Body.Bytes(), "invalid_request_error")
			if forwarder.Calls() != 0 {
				t.Fatalf("oversized session identifier was forwarded %d time(s)", forwarder.Calls())
			}

		})
	}
}

func TestSessionAffinityRejectsConflictingWireValues(t *testing.T) {
	raw, key := testKey(t)
	forwarder := &capturingForwarder{}
	handler, _ := newFixture(t, fixtureOptions{client: enabledClient(), key: key, forwarder: forwarder})
	request := httptest.NewRequest(http.MethodPost, "/v1/completions", strings.NewReader(`{"model":"public-model"}`))
	request.Header.Set("Authorization", "Bearer "+raw)
	request.Header.Add("X-Opencode-Session", "alpha")
	request.Header.Add("X-Opencode-Session", "beta")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusBadRequest {
		t.Fatalf("status = %d body=%s", response.Code, response.Body.String())
	}
	assertErrorCode(t, response.Body.Bytes(), "invalid_request_error")
	if forwarder.Calls() != 0 {
		t.Fatalf("conflicting session identifiers were forwarded %d time(s)", forwarder.Calls())
	}
}

func TestConcurrencyLeaseSpansWholeForwardLifecycle(t *testing.T) {
	raw, key := testKey(t)
	client := enabledClient()
	client.MaxConcurrency = 1
	var ids atomic.Int64
	forwarder := newBlockingForwarder()
	handler, _ := newFixture(t, fixtureOptions{generateID: func() (string, error) { return strconv.FormatInt(ids.Add(1), 10), nil }, client: client, key: key, forwarder: forwarder})
	server := httptest.NewServer(handler)
	defer server.Close()
	defer func() {
		select {
		case <-forwarder.release:
		default:
			close(forwarder.release)
		}
	}()
	type postResult struct {
		response *http.Response
		err      error
	}
	firstDone := make(chan postResult, 1)
	go func() {
		response, err := post(server.URL, raw)
		firstDone <- postResult{response: response, err: err}
	}()
	awaitSignal(t, forwarder.started, "first request to enter the forwarder")
	second, err := post(server.URL, raw)
	if err != nil {
		t.Fatalf("second request: %v", err)
	}
	secondBody, _ := io.ReadAll(second.Body)
	second.Body.Close()
	if second.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("second status = %d body=%s", second.StatusCode, secondBody)
	}
	close(forwarder.release)
	var first postResult
	select {
	case first = <-firstDone:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for first request to finish")
	}
	if first.err != nil {
		t.Fatalf("first request: %v", first.err)
	}
	first.response.Body.Close()
	third, err := post(server.URL, raw)
	if err != nil {
		t.Fatalf("third request: %v", err)
	}
	third.Body.Close()
	if third.StatusCode != http.StatusOK {
		t.Fatalf("third status = %d", third.StatusCode)
	}
}

func TestPublicControlledErrors(t *testing.T) {
	raw, key := testKey(t)
	cases := []struct {
		name       string
		method     string
		path       string
		body       string
		options    fixtureOptions
		wantStatus int
		wantCode   string
	}{
		{name: "malformed JSON", method: http.MethodPost, path: "/v1/completions", body: `{`, options: fixtureOptions{client: enabledClient(), key: key}, wantStatus: 400, wantCode: "invalid_request_error"},
		{name: "model name too long", method: http.MethodPost, path: "/v1/completions", body: `{"model":"` + strings.Repeat("x", 257) + `"}`, options: fixtureOptions{client: enabledClient(), key: key}, wantStatus: 400, wantCode: "invalid_request_error"},
		{name: "forbidden model", method: http.MethodPost, path: "/v1/completions", body: `{"model":"forbidden"}`, options: fixtureOptions{client: enabledClient(), key: key}, wantStatus: 403, wantCode: "model_not_allowed"},
		{name: "unsupported endpoint", method: http.MethodPost, path: "/v1/embeddings", body: `{}`, options: fixtureOptions{client: enabledClient(), key: key}, wantStatus: 404, wantCode: "unsupported_endpoint"},
		{name: "no backend", method: http.MethodPost, path: "/v1/completions", body: `{"model":"public-model"}`, options: fixtureOptions{client: enabledClient(), key: key, unhealthy: true}, wantStatus: 503, wantCode: "backend_unavailable"},
		{name: "overloaded", method: http.MethodPost, path: "/v1/completions", body: `{"model":"public-model"}`, options: fixtureOptions{client: backgroundClient(), key: key, poolState: domain.PoolSaturated}, wantStatus: 429, wantCode: "gateway_overloaded"},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			handler, _ := newFixture(t, tt.options)
			request := httptest.NewRequest(tt.method, tt.path, strings.NewReader(tt.body))
			request.Header.Set("Authorization", "Bearer "+raw)
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			if response.Code != tt.wantStatus {
				t.Fatalf("status = %d body=%s", response.Code, response.Body.String())
			}
			assertErrorCode(t, response.Body.Bytes(), tt.wantCode)
			if tt.wantStatus == http.StatusTooManyRequests || tt.wantStatus == http.StatusServiceUnavailable {
				if response.Header().Get("Retry-After") != "2" {
					t.Fatalf("Retry-After = %q", response.Header().Get("Retry-After"))
				}
			}
		})
	}
}

func TestLiveCompletionReservationRefusalReturnsControlledRetryableError(t *testing.T) {
	raw, key := testKey(t)
	observer := &refusingReservationObserver{}
	forwarder := &capturingForwarder{}
	handler, _ := newFixture(t, fixtureOptions{
		client: enabledClient(), key: key, observer: observer, forwarder: forwarder,
	})
	request := httptest.NewRequest(http.MethodPost, "/v1/completions", strings.NewReader(`{"model":"public-model"}`))
	request.Header.Set("Authorization", "Bearer "+raw)
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d body=%s, want 503", response.Code, response.Body.String())
	}
	if got := response.Header().Get("Retry-After"); got != "2" {
		t.Fatalf("Retry-After = %q, want 2", got)
	}
	var envelope httpapi.ErrorEnvelope
	if err := json.Unmarshal(response.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode refusal error: %v; body=%s", err, response.Body.String())
	}
	if envelope.Error.Code != "gateway_unavailable" || envelope.Error.Type != "server_error" ||
		envelope.Error.Message != "The gateway is temporarily unable to accept requests" {
		t.Fatalf("refusal error = %+v", envelope.Error)
	}
	if forwarder.Calls() != 0 {
		t.Fatalf("reservation refusal reached upstream forwarder %d time(s)", forwarder.Calls())
	}
	if got := observer.Snapshot(); got.reservations != 1 || got.terminals != 0 ||
		len(got.events) != 1 || got.events[0].Status != http.StatusServiceUnavailable || got.events[0].Reason != "gateway_unavailable" {
		t.Fatalf("reservation refusal lifecycle = %+v", got)
	}
}

func TestConfiguredRetryAfterIsUsedForAdmissionErrors(t *testing.T) {
	raw, key := testKey(t)
	handler, _ := newFixture(t, fixtureOptions{
		client: backgroundClient(), key: key, poolState: domain.PoolSaturated,
		retryAfter: 6500 * time.Millisecond,
	})
	request := httptest.NewRequest(http.MethodPost, "/v1/completions", strings.NewReader(`{"model":"public-model"}`))
	request.Header.Set("Authorization", "Bearer "+raw)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusTooManyRequests || response.Header().Get("Retry-After") != "7" {
		t.Fatalf("status=%d Retry-After=%q", response.Code, response.Header().Get("Retry-After"))
	}
}

func TestResolvedRejectionBodyReachesEOFBeforeBlockedAnalyticsStoreRelease(t *testing.T) {
	raw, key := testKey(t)
	recorder, store, release := newBlockedAnalyticsRecorder(t)
	gate := newCompletionGate("finalized-429")
	releaseGate := sync.OnceFunc(func() { close(gate.release) })
	observer := observability.Multi(recorder, gate)
	handler, _ := newFixture(t, fixtureOptions{
		client: backgroundClient(), key: key, poolState: domain.PoolSaturated, observer: observer,
		generateID: func() (string, error) { return "finalized-429", nil },
	})
	server := httptest.NewServer(handler)
	defer func() {
		releaseGate()
		release()
		server.Close()
		closeAnalyticsRecorder(t, recorder)
	}()
	request, err := http.NewRequest(http.MethodPost, server.URL+"/v1/completions", strings.NewReader(`{"model":"public-model"}`))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+raw)
	result := make(chan completedHTTPResponse, 1)
	go func() {
		result <- readHTTPResponse(server.Client(), request)
	}()
	awaitSignal(t, gate.entered, "target completion staging")
	filled := fillRecorderBehindReservedRequest(t, recorder, "json-queued")
	releaseGate()

	select {
	case response := <-result:
		if response.err != nil {
			t.Fatalf("read generated response through EOF: %v", response.err)
		}
		if response.status != http.StatusTooManyRequests {
			t.Fatalf("status = %d body=%s", response.status, response.body)
		}
		assertErrorCode(t, response.body, "gateway_overloaded")
	case <-time.After(time.Second):
		t.Fatal("generated response did not reach EOF while the analytics store remained blocked")
	}
	if recorder.Snapshot().QueueFull != 1 || filled != 1024 {
		t.Fatalf("queued completions behind target reservation = %d, want 1024", filled)
	}
	select {
	case <-store.releaseInsert:
		t.Fatal("analytics store was released before JSON response finalization was proved")
	default:
	}
}

func TestStreamingResponseBodyReachesChunkedEOFBeforeBlockedAnalyticsStoreRelease(t *testing.T) {
	raw, key := testKey(t)
	recorder, store, release := newBlockedAnalyticsRecorder(t)
	gate := newCompletionGate("finalized-sse")
	releaseGate := sync.OnceFunc(func() { close(gate.release) })
	observer := observability.Multi(recorder, gate)
	handler, _ := newFixture(t, fixtureOptions{
		client: enabledClient(), key: key, observer: observer, forwarder: streamingForwarder{},
		generateID: func() (string, error) { return "finalized-sse", nil },
	})
	server := httptest.NewServer(handler)
	defer func() {
		releaseGate()
		release()
		server.Close()
		closeAnalyticsRecorder(t, recorder)
	}()
	request, err := http.NewRequest(http.MethodPost, server.URL+"/v1/completions", strings.NewReader(`{"model":"public-model","stream":true}`))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+raw)
	result := make(chan completedHTTPResponse, 1)
	go func() {
		result <- readHTTPResponse(server.Client(), request)
	}()
	awaitSignal(t, gate.entered, "stream completion staging")
	filled := fillRecorderBehindReservedRequest(t, recorder, "sse-queued")
	releaseGate()

	select {
	case response := <-result:
		if response.err != nil {
			t.Fatalf("read streaming response through chunked EOF: %v", response.err)
		}
		if response.status != http.StatusOK {
			t.Fatalf("status = %d body=%s", response.status, response.body)
		}
		if got := strings.Join(response.transferEncoding, ","); got != "chunked" {
			t.Fatalf("stream transfer encoding = %q, want chunked", got)
		}
		if want := "data: {\"choices\":[]}\n\ndata: [DONE]\n\n"; string(response.body) != want {
			t.Fatalf("stream body = %q, want %q", response.body, want)
		}
	case <-time.After(time.Second):
		t.Fatal("streaming response did not reach chunked EOF while the analytics store remained blocked")
	}
	if recorder.Snapshot().QueueFull != 1 || filled != 1024 {
		t.Fatalf("queued completions behind target reservation = %d, want 1024", filled)
	}
	select {
	case <-store.releaseInsert:
		t.Fatal("analytics store was released before chunked EOF was proved")
	default:
	}
}

func TestInferenceReadinessHandlerStatusAndJSONContract(t *testing.T) {
	tests := []struct {
		name       string
		readiness  gateway.InferenceReadiness
		wantStatus int
	}{
		{
			name: "ready", readiness: gateway.InferenceReadiness{
				Status: "ready", Revision: 8, PoolAvailability: 2, BackendAvailability: 3,
			}, wantStatus: http.StatusOK,
		},
		{
			name: "unavailable", readiness: gateway.InferenceReadiness{
				Status: "unavailable", Revision: 9, PoolAvailability: 0, BackendAvailability: 0,
			}, wantStatus: http.StatusServiceUnavailable,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler := httpapi.NewInferenceReadinessHandler(readinessProviderStub{readiness: tt.readiness})
			request := httptest.NewRequest(http.MethodGet, "/inference-readyz", nil)
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			if response.Code != tt.wantStatus {
				t.Fatalf("status = %d body=%s", response.Code, response.Body.String())
			}
			var body map[string]any
			if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if len(body) != 4 || body["status"] != tt.readiness.Status ||
				body["revision"] != float64(tt.readiness.Revision) ||
				body["poolAvailability"] != float64(tt.readiness.PoolAvailability) ||
				body["backendAvailability"] != float64(tt.readiness.BackendAvailability) {
				t.Fatalf("readiness JSON = %#v", body)
			}
		})
	}
}

type readinessProviderStub struct {
	readiness gateway.InferenceReadiness
}

func (s readinessProviderStub) InferenceReadiness() gateway.InferenceReadiness { return s.readiness }

func TestServiceObserverTracksRejectionAndInflightLifecycle(t *testing.T) {
	raw, key := testKey(t)
	observer := &recordingObserver{}
	handler, _ := newFixture(t, fixtureOptions{
		client: backgroundClient(), key: key, poolState: domain.PoolSaturated, observer: observer,
	})
	request := httptest.NewRequest(http.MethodPost, "/v1/completions", strings.NewReader(`{"model":"public-model"}`))
	request.Header.Set("Authorization", "Bearer "+raw)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	events := observer.Events()
	if len(events) != 1 || events[0].Status != http.StatusTooManyRequests || events[0].Reason != "gateway_overloaded" {
		t.Fatalf("rejection events = %+v", events)
	}

	observer = &recordingObserver{}
	handler, _ = newFixture(t, fixtureOptions{client: enabledClient(), key: key, observer: observer})
	request = httptest.NewRequest(http.MethodPost, "/v1/completions", strings.NewReader(`{"model":"public-model"}`))
	request.Header.Set("Authorization", "Bearer "+raw)
	response = httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if got := observer.ClientDeltas(); !equalInts(got, []int{1, -1}) {
		t.Fatalf("client inflight deltas = %v", got)
	}
	if got := observer.BackendDeltas(); !equalInts(got, []int{1, -1}) {
		t.Fatalf("backend inflight deltas = %v", got)
	}
	events = observer.Events()
	if len(events) != 1 || events[0].Status != http.StatusOK || events[0].Client != "client" || events[0].Backend != "gpu" {
		t.Fatalf("completion events = %+v", events)
	}
}

func TestServiceObserverDoesNotRecordAttackerControlledModel(t *testing.T) {
	raw, key := testKey(t)
	observer := &recordingObserver{}
	handler, _ := newFixture(t, fixtureOptions{client: enabledClient(), key: key, observer: observer})

	for _, model := range []string{"attacker-model-one", strings.Repeat("x", 128)} {
		request := httptest.NewRequest(http.MethodPost, "/v1/completions", strings.NewReader(`{"model":`+strconv.Quote(model)+`}`))
		request.Header.Set("Authorization", "Bearer "+raw)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != http.StatusForbidden {
			t.Fatalf("status = %d body=%s", response.Code, response.Body.String())
		}
	}
	for _, event := range observer.Events() {
		if event.Model != "" {
			t.Fatalf("attacker-controlled model reached observability: %q", event.Model)
		}
	}
}

func TestDuplicateRequestIDRefusalCannotConsumeOriginalRecorderLifecycle(t *testing.T) {
	database, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "gateway.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = database.Close() })
	recorder := analytics.NewRecorder(database, 0, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))

	raw, key := testKey(t)
	forwarder := newOriginalLifecycleForwarder()
	releaseForwarder := sync.OnceFunc(func() { close(forwarder.release) })
	handler, _ := newFixture(t, fixtureOptions{
		client: enabledClient(), key: key, forwarder: forwarder,
		observer: observability.Multi(recorder),
		generateID: func() (string, error) {
			return "duplicate-lifecycle-id", nil
		},
	})
	server := httptest.NewServer(handler)
	defer func() {
		releaseForwarder()
		server.Close()
		closeAnalyticsRecorder(t, recorder)
	}()

	firstRequest, err := http.NewRequest(http.MethodPost, server.URL+"/v1/completions", strings.NewReader(`{"model":"public-model"}`))
	if err != nil {
		t.Fatal(err)
	}
	firstRequest.Header.Set("Authorization", "Bearer "+raw)
	firstRequest.Header.Set("X-Request-Id", "original-parent")
	firstResult := make(chan completedHTTPResponse, 1)
	go func() {
		firstResult <- readHTTPResponse(server.Client(), firstRequest)
	}()
	awaitSignal(t, forwarder.started, "original request forwarding")

	secondRequest, err := http.NewRequest(http.MethodPost, server.URL+"/v1/completions", strings.NewReader(`{"model":"public-model"}`))
	if err != nil {
		t.Fatal(err)
	}
	secondRequest.Header.Set("Authorization", "Bearer "+raw)
	secondRequest.Header.Set("X-Request-Id", "rejected-parent")
	second := readHTTPResponse(server.Client(), secondRequest)
	if second.err != nil {
		t.Errorf("read duplicate refusal: %v", second.err)
	} else {
		if second.status != http.StatusServiceUnavailable {
			t.Errorf("duplicate refusal status = %d body=%s, want 503", second.status, second.body)
		}
		var envelope httpapi.ErrorEnvelope
		if err := json.Unmarshal(second.body, &envelope); err != nil {
			t.Errorf("decode duplicate refusal: %v; body=%s", err, second.body)
		} else if envelope.Error.Code != "gateway_unavailable" {
			t.Errorf("duplicate refusal code = %q, want gateway_unavailable", envelope.Error.Code)
		}
	}

	releaseForwarder()
	select {
	case first := <-firstResult:
		if first.err != nil {
			t.Fatalf("read original response: %v", first.err)
		}
		if first.status != http.StatusCreated || string(first.body) != `{"original":true}` {
			t.Fatalf("original response = status %d body=%s", first.status, first.body)
		}
	case <-time.After(time.Second):
		t.Fatal("original request did not finish after release")
	}
	if got := forwarder.Calls(); got != 1 {
		t.Fatalf("upstream forward calls = %d, want original only", got)
	}

	closeAnalyticsRecorder(t, recorder)
	page, err := database.UsageRequests(context.Background(), analytics.Filter{
		From: testNow.Add(-time.Millisecond), To: testNow.Add(time.Millisecond),
	}, 100, 0)
	if err != nil {
		t.Fatalf("UsageRequests() error = %v", err)
	}
	if page.Total != 1 || len(page.Requests) != 1 {
		t.Fatalf("duplicate lifecycle rows = %+v, want exactly the original", page)
	}
	record := page.Requests[0]
	if record.RequestID != "duplicate-lifecycle-id" || record.ParentRequestID != "original-parent" ||
		record.ClientID != 1 || record.ModelPoolID != 10 || record.ClientName != "client" ||
		record.ModelName != "public-model" || record.BackendName != "gpu" ||
		record.HTTPStatus != http.StatusCreated || record.Disconnected {
		t.Fatalf("durable original lifecycle row = %+v", record)
	}
}

func TestKnownModelPolicyDenialsAreDurablyRecordedButUnknownModelsAreNot(t *testing.T) {
	database, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "gateway.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = database.Close() })
	recorder := analytics.NewRecorder(database, 0, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = recorder.Close(ctx)
	})

	raw, key := testKey(t)
	nextID := 0
	handler, _ := newFixture(t, fixtureOptions{
		client: enabledClient(), key: key, extraPools: true,
		observer: observability.Multi(recorder),
		generateID: func() (string, error) {
			nextID++
			return "policy-request-" + strconv.Itoa(nextID), nil
		},
	})
	for _, model := range []string{"disabled-model", "not-allowed", "attacker-controlled-model"} {
		request := httptest.NewRequest(http.MethodPost, "/v1/completions", strings.NewReader(`{"model":`+strconv.Quote(model)+`}`))
		request.Header.Set("Authorization", "Bearer "+raw)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != http.StatusForbidden {
			t.Fatalf("model %q status = %d body=%s", model, response.Code, response.Body.String())
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := recorder.Close(ctx); err != nil {
		t.Fatalf("Recorder.Close() error = %v", err)
	}
	page, err := database.UsageRequests(context.Background(), analytics.Filter{
		From: testNow.Add(-time.Millisecond), To: testNow.Add(time.Millisecond),
	}, 100, 0)
	if err != nil {
		t.Fatalf("UsageRequests() error = %v", err)
	}
	if page.Total != 2 || len(page.Requests) != 2 {
		t.Fatalf("durable policy-denial rows = %+v, want exactly two known models", page)
	}
	wantModels := map[int64]string{11: "disabled-model", 12: "not-allowed"}
	for _, record := range page.Requests {
		if record.ClientID != 1 || record.HTTPStatus != http.StatusForbidden || record.UsageAvailable ||
			wantModels[record.ModelPoolID] != record.ModelName {
			t.Fatalf("policy-denial row = %+v, want resolved 403 unavailable metadata", record)
		}
		delete(wantModels, record.ModelPoolID)
	}
	if len(wantModels) != 0 {
		t.Fatalf("missing known policy-denial models: %+v", wantModels)
	}
}

func TestPublicObserverCoversNonForwardedOutcomes(t *testing.T) {
	raw, key := testKey(t)
	observer := &recordingObserver{}
	handler, _ := newFixture(t, fixtureOptions{client: enabledClient(), key: key, observer: observer})

	requests := []*http.Request{
		httptest.NewRequest(http.MethodGet, "/v1/models", nil),
		httptest.NewRequest(http.MethodPost, "/v1/embeddings", strings.NewReader(`{}`)),
		httptest.NewRequest(http.MethodPost, "/v1/completions", strings.NewReader(strings.Repeat("x", 1024*1024+1))),
		httptest.NewRequest(http.MethodGet, "/v1/models", nil),
	}
	requests[1].Header.Set("Authorization", "Bearer "+raw)
	requests[1].Header.Set("X-Request-Id", "unsupported-parent")
	requests[2].Header.Set("Authorization", "Bearer "+raw)
	requests[3].Header.Set("Authorization", "Bearer "+raw)
	for _, request := range requests {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
	}
	events := observer.Events()
	if len(events) != 4 {
		t.Fatalf("events = %+v", events)
	}
	wantStatuses := []int{http.StatusUnauthorized, http.StatusNotFound, http.StatusBadRequest, http.StatusOK}
	wantReasons := []gateway.DecisionReason{
		gateway.DecisionInvalidAPIKey, gateway.DecisionInvalidRequest, gateway.DecisionInvalidRequest, "",
	}
	for index, want := range wantStatuses {
		if events[index].Status != want {
			t.Fatalf("event %d = %+v, want status %d", index, events[index], want)
		}
		if events[index].DecisionReason != wantReasons[index] {
			t.Fatalf("event %d decision reason = %q, want %q", index, events[index].DecisionReason, wantReasons[index])
		}
	}
	if events[3].Client != "client" || events[3].PriorityClass != domain.PriorityHigh {
		t.Fatalf("models event lacks client policy: %+v", events[3])
	}
	if events[1].ParentRequestID != "unsupported-parent" {
		t.Fatalf("unsupported event parent request ID = %q", events[1].ParentRequestID)
	}
}

type readTrackingBody struct {
	reads int
}

func (b *readTrackingBody) Read([]byte) (int, error) {
	b.reads++
	return 0, errors.New("request body must not be read before authentication")
}

func (*readTrackingBody) Close() error { return nil }

func TestServicePreservesCommittedUpstreamStatusOnBodyFailure(t *testing.T) {
	raw, key := testKey(t)
	observer := &recordingObserver{}
	handler, _ := newFixture(t, fixtureOptions{
		client: enabledClient(), key: key, observer: observer, forwarder: committedErrorForwarder{},
	})
	request := httptest.NewRequest(http.MethodPost, "/v1/completions", strings.NewReader(`{"model":"public-model"}`))
	request.Header.Set("Authorization", "Bearer "+raw)
	response := httptest.NewRecorder()
	func() {
		defer func() {
			if recovered := recover(); recovered != http.ErrAbortHandler {
				t.Fatalf("panic = %v, want http.ErrAbortHandler", recovered)
			}
		}()
		handler.ServeHTTP(response, request)
	}()
	if response.Code != http.StatusServiceUnavailable || strings.Contains(response.Body.String(), "upstream_error") {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	events := observer.Events()
	if len(events) != 1 || events[0].Status != http.StatusServiceUnavailable || events[0].UpstreamFailure != "upstream_body_read_error" {
		t.Fatalf("events = %+v", events)
	}
}

type fixtureOptions struct {
	client                  domain.Client
	key                     domain.APIKey
	forwarder               gateway.Forwarder
	poolState               domain.PoolState
	unhealthy               bool
	extraPools              bool
	poolID                  int64
	sessionAffinityBackends bool
	observer                gateway.Observer
	retryAfter              time.Duration
	generateID              httpapi.IDGenerator
}

func newFixture(t *testing.T, options fixtureOptions) (http.Handler, *runtimeStub) {
	t.Helper()
	poolID := options.poolID
	if poolID == 0 {
		poolID = 10
	}
	pool := domain.ModelPool{ID: poolID, PublicModelName: "public-model", UpstreamModelName: "upstream-model", Enabled: true}
	backend := domain.Backend{ID: 20, ModelPoolID: pool.ID, Name: "gpu", BaseURL: "http://backend.invalid", Enabled: true, CapacityHint: 1, RunningSoftLimit: 8}
	data := registry.Data{
		Revision: 1, Clients: []domain.Client{options.client}, Keys: []domain.APIKey{options.key},
		Pools: []domain.ModelPool{pool}, Access: []domain.ClientModelAccess{{ClientID: options.client.ID, ModelPoolID: pool.ID, Enabled: true}},
		Backends: []domain.Backend{backend},
	}
	backendRuntimes := map[int64]domain.BackendRuntime{
		backend.ID: {
			BackendID: backend.ID, Healthy: !options.unhealthy, MetricsFresh: !options.unhealthy,
			State: domain.BackendHealthy, Pressure: .3, CircuitAvailable: true,
		},
	}
	if options.sessionAffinityBackends {
		data.Backends[0].Name = "gpu-20"
		backendRuntimes[20] = domain.BackendRuntime{BackendID: 20, Healthy: true, MetricsFresh: true, State: domain.BackendHealthy, Pressure: .2, CircuitAvailable: true}
		for _, id := range []int64{21, 22} {
			value := backend
			value.ID = id
			value.Name = "gpu-" + strconv.FormatInt(id, 10)
			data.Backends = append(data.Backends, value)
			pressure := .2
			if id == 22 {
				pressure = .8
			}
			backendRuntimes[id] = domain.BackendRuntime{BackendID: id, Healthy: true, MetricsFresh: true, State: domain.BackendHealthy, Pressure: pressure, CircuitAvailable: true}
		}
	}
	if options.extraPools {
		data.Pools = append(data.Pools,
			domain.ModelPool{ID: 11, PublicModelName: "disabled-model", UpstreamModelName: "disabled", Enabled: false},
			domain.ModelPool{ID: 12, PublicModelName: "not-allowed", UpstreamModelName: "other", Enabled: true},
		)
	}
	loader := staticLoader{data: data}
	reg := registry.New(loader)
	if err := reg.Reload(context.Background()); err != nil {
		t.Fatal(err)
	}
	state := options.poolState
	if state == "" {
		state = domain.PoolNormal
	}
	runtime := &runtimeStub{pool: domain.PoolRuntime{PoolID: pool.ID, State: state, AvailableBackends: len(data.Backends)}, runtimes: backendRuntimes}
	forwarder := options.forwarder
	if forwarder == nil {
		forwarder = &capturingForwarder{}
	}
	service := gateway.New(gateway.Dependencies{
		Registry: reg, HMACSecret: []byte(strings.Repeat("s", 32)),
		Limiter: admission.NewLimiter(), Runtime: runtime,
		Router: routing.NewWithSessionAffinity(.02, 1, routing.FixedSource(0)), Forwarder: forwarder,
		Observer:   options.observer,
		RetryAfter: options.retryAfter,
		Now:        func() time.Time { return testNow }, LookupEnv: func(string) (string, bool) { return "", false },
	})
	generateID := options.generateID
	if generateID == nil {
		generateID = func() (string, error) { return "fixed-gateway-id", nil }
	}
	handler := httpapi.NewPublicHandler(service, 1024*1024, generateID)
	return handler, runtime
}

type staticLoader struct{ data registry.Data }

func (l staticLoader) LoadSnapshot(context.Context) (registry.Data, error) { return l.data, nil }

type runtimeStub struct {
	poolAttempts, backendAttempts int
	mu                            sync.Mutex
	pool                          domain.PoolRuntime
	runtimes                      map[int64]domain.BackendRuntime
	poolInflight                  int
}

func (r *runtimeStub) PoolSnapshot(int64, time.Time) domain.PoolRuntime { return r.pool }
func (r *runtimeStub) AcquirePool(_ int64, maximum int) (func(), bool) {
	r.mu.Lock()
	r.poolAttempts++
	if maximum > 0 && r.poolInflight >= maximum {
		r.mu.Unlock()
		return nil, false
	}
	r.poolInflight++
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
func (r *runtimeStub) Snapshot(backendID int64, _ time.Time) domain.BackendRuntime {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.runtimes[backendID]
}
func (r *runtimeStub) AcquireBackend(expected domain.Backend, _ time.Time) (func(domain.InferenceOutcome), bool) {
	r.mu.Lock()
	r.backendAttempts++
	backendID := expected.ID
	runtime, exists := r.runtimes[backendID]
	if !exists {
		r.mu.Unlock()
		return nil, false
	}
	runtime.GatewayInflight++
	r.runtimes[backendID] = runtime
	r.mu.Unlock()
	var once sync.Once
	return func(domain.InferenceOutcome) {
		once.Do(func() {
			r.mu.Lock()
			value := r.runtimes[backendID]
			value.GatewayInflight--
			r.runtimes[backendID] = value
			r.mu.Unlock()
		})
	}, true
}

type capturingForwarder struct {
	mu      sync.Mutex
	request proxy.Request
}

type committedErrorForwarder struct{}

func (committedErrorForwarder) Forward(_ context.Context, writer http.ResponseWriter, request proxy.Request) proxy.Result {
	request.Target.Complete(domain.InferenceFailure)
	writer.WriteHeader(http.StatusServiceUnavailable)
	return proxy.Result{
		BackendID: request.Target.Backend.ID, Status: http.StatusServiceUnavailable,
		ResponseStarted: true, UpstreamFailure: "upstream_body_read_error", Err: io.ErrUnexpectedEOF,
	}
}

func (f *capturingForwarder) Forward(_ context.Context, writer http.ResponseWriter, request proxy.Request) proxy.Result {
	f.mu.Lock()
	f.request = request
	f.mu.Unlock()
	request.Target.Complete(domain.InferenceSuccess)
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(http.StatusOK)
	written, _ := writer.Write([]byte(`{"ok":true}`))
	return proxy.Result{BackendID: request.Target.Backend.ID, Status: http.StatusOK, BytesSent: int64(written)}
}

func (f *capturingForwarder) Request() proxy.Request {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.request
}

func (f *capturingForwarder) Calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.request.Method == "" {
		return 0
	}
	return 1
}

type blockingForwarder struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

type originalLifecycleForwarder struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
	mu      sync.Mutex
	calls   int
}

func newOriginalLifecycleForwarder() *originalLifecycleForwarder {
	return &originalLifecycleForwarder{started: make(chan struct{}), release: make(chan struct{})}
}

func (f *originalLifecycleForwarder) Forward(ctx context.Context, writer http.ResponseWriter, request proxy.Request) proxy.Result {
	f.mu.Lock()
	f.calls++
	call := f.calls
	f.mu.Unlock()
	if call > 1 {
		writer.WriteHeader(http.StatusAccepted)
		return proxy.Result{BackendID: request.Target.Backend.ID, Status: http.StatusAccepted}
	}
	f.once.Do(func() { close(f.started) })
	select {
	case <-f.release:
		writer.Header().Set("Content-Type", "application/json")
		writer.WriteHeader(http.StatusCreated)
		written, _ := writer.Write([]byte(`{"original":true}`))
		return proxy.Result{BackendID: request.Target.Backend.ID, Status: http.StatusCreated, BytesSent: int64(written)}
	case <-ctx.Done():
		return proxy.Result{BackendID: request.Target.Backend.ID, Cancelled: true, Err: ctx.Err()}
	}
}

func (f *originalLifecycleForwarder) Calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

type recordingObserver struct {
	mu            sync.Mutex
	events        []gateway.RequestEvent
	clientDeltas  []int
	backendDeltas []int
}

type refusingReservationObserver struct {
	mu           sync.Mutex
	reservations int
	terminals    int
	events       []gateway.RequestEvent
}

type refusingReservationSnapshot struct {
	reservations int
	terminals    int
	events       []gateway.RequestEvent
}

func (*refusingReservationObserver) ClientInflight(gateway.InflightEvent, int)  {}
func (*refusingReservationObserver) BackendInflight(gateway.InflightEvent, int) {}

func (o *refusingReservationObserver) Complete(event gateway.RequestEvent) {
	o.mu.Lock()
	o.events = append(o.events, event)
	o.mu.Unlock()
}

func (o *refusingReservationObserver) ReserveResponseComplete(
	context.Context,
	string,
) (gateway.ResponseCompleteReservation, func(), bool) {
	o.mu.Lock()
	o.reservations++
	o.mu.Unlock()
	return nil, nil, false
}

func (o *refusingReservationObserver) ResponseComplete(gateway.ResponseCompleteReservation) {
	o.mu.Lock()
	o.terminals++
	o.mu.Unlock()
}

func (o *refusingReservationObserver) Snapshot() refusingReservationSnapshot {
	o.mu.Lock()
	defer o.mu.Unlock()
	return refusingReservationSnapshot{
		reservations: o.reservations,
		terminals:    o.terminals,
		events:       append([]gateway.RequestEvent(nil), o.events...),
	}
}

type blockingAnalyticsStore struct {
	insertStarted chan struct{}
	releaseInsert chan struct{}
}

func (s *blockingAnalyticsStore) InsertUsageBatch(context.Context, []analytics.RequestRecord) error {
	select {
	case s.insertStarted <- struct{}{}:
	default:
	}
	<-s.releaseInsert
	return nil
}

func (*blockingAnalyticsStore) DeleteUsageBefore(context.Context, time.Time) (int64, error) {
	return 0, nil
}

func resolvedEvent(requestID string) gateway.RequestEvent {
	return gateway.RequestEvent{
		OccurredAt: time.Unix(1_800_000_000, 0).UTC(), RequestID: requestID,
		ClientID: 1, ModelPoolID: 10, Client: "client", Model: "public-model", Status: http.StatusOK,
	}
}

type completionGate struct {
	requestID string
	entered   chan struct{}
	release   chan struct{}
	once      sync.Once
}

func newCompletionGate(requestID string) *completionGate {
	return &completionGate{requestID: requestID, entered: make(chan struct{}), release: make(chan struct{})}
}

func (*completionGate) ClientInflight(gateway.InflightEvent, int)  {}
func (*completionGate) BackendInflight(gateway.InflightEvent, int) {}

func (g *completionGate) Complete(event gateway.RequestEvent) {
	if event.RequestID != g.requestID {
		return
	}
	g.once.Do(func() {
		close(g.entered)
		<-g.release
	})
}

type completedHTTPResponse struct {
	status           int
	transferEncoding []string
	body             []byte
	err              error
}

func readHTTPResponse(client *http.Client, request *http.Request) completedHTTPResponse {
	response, err := client.Do(request)
	if err != nil {
		return completedHTTPResponse{err: err}
	}
	body, readErr := io.ReadAll(response.Body)
	closeErr := response.Body.Close()
	transferEncoding := append([]string(nil), response.TransferEncoding...)
	if readErr != nil {
		return completedHTTPResponse{status: response.StatusCode, transferEncoding: transferEncoding, body: body, err: readErr}
	}
	return completedHTTPResponse{status: response.StatusCode, transferEncoding: transferEncoding, body: body, err: closeErr}
}

func newBlockedAnalyticsRecorder(t *testing.T) (*analytics.Recorder, *blockingAnalyticsStore, func()) {
	t.Helper()
	store := &blockingAnalyticsStore{insertStarted: make(chan struct{}, 1), releaseInsert: make(chan struct{})}
	recorder := analytics.NewRecorder(store, 0, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	release := sync.OnceFunc(func() { close(store.releaseInsert) })
	for index := 0; index < 64; index++ {
		reserveAndCompleteAnalytics(t, recorder, "writer-"+strconv.Itoa(index))
	}
	awaitSignal(t, store.insertStarted, "recorder writer blocked in store")
	return recorder, store, release
}

func fillRecorderBehindReservedRequest(t *testing.T, recorder *analytics.Recorder, prefix string) int {
	t.Helper()
	filled := 0
	for index := 0; index < 1024; index++ {
		requestID := prefix + "-" + strconv.Itoa(index)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		reservation, _, reserved := recorder.ReserveResponseComplete(ctx, requestID)
		cancel()
		if !reserved {
			break
		}
		reservation.StageResponseComplete(resolvedEvent(requestID))
		recorder.ResponseComplete(reservation)
		filled++
	}
	return filled
}

func reserveAndCompleteAnalytics(t *testing.T, recorder *analytics.Recorder, requestID string) {
	t.Helper()
	reservation, _, reserved := recorder.ReserveResponseComplete(context.Background(), requestID)
	if !reserved {
		t.Fatalf("analytics reservation refused for %q", requestID)
	}
	reservation.StageResponseComplete(resolvedEvent(requestID))
	recorder.ResponseComplete(reservation)
}

func closeAnalyticsRecorder(t *testing.T, recorder *analytics.Recorder) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := recorder.Close(ctx); err != nil {
		t.Fatalf("Recorder.Close() error = %v", err)
	}
}

func awaitSignal(t *testing.T, signal <-chan struct{}, description string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for %s", description)
	}
}

type streamingForwarder struct{}

func (streamingForwarder) Forward(_ context.Context, writer http.ResponseWriter, request proxy.Request) proxy.Result {
	const body = "data: {\"choices\":[]}\n\ndata: [DONE]\n\n"
	writer.Header().Set("Content-Type", "text/event-stream")
	writer.WriteHeader(http.StatusOK)
	written, _ := writer.Write([]byte(body))
	if flusher, ok := writer.(http.Flusher); ok {
		flusher.Flush()
	}
	return proxy.Result{
		BackendID: request.Target.Backend.ID, Status: http.StatusOK,
		ResponseStarted: true, BytesSent: int64(written),
	}
}

func (o *recordingObserver) ClientInflight(_ gateway.InflightEvent, delta int) {
	o.mu.Lock()
	o.clientDeltas = append(o.clientDeltas, delta)
	o.mu.Unlock()
}

func (o *recordingObserver) BackendInflight(_ gateway.InflightEvent, delta int) {
	o.mu.Lock()
	o.backendDeltas = append(o.backendDeltas, delta)
	o.mu.Unlock()
}

func (o *recordingObserver) Complete(event gateway.RequestEvent) {
	o.mu.Lock()
	o.events = append(o.events, event)
	o.mu.Unlock()
}

func (o *recordingObserver) Events() []gateway.RequestEvent {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]gateway.RequestEvent(nil), o.events...)
}

func (o *recordingObserver) ClientDeltas() []int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]int(nil), o.clientDeltas...)
}

func (o *recordingObserver) BackendDeltas() []int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]int(nil), o.backendDeltas...)
}

func equalInts(left, right []int) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}

func newBlockingForwarder() *blockingForwarder {
	return &blockingForwarder{started: make(chan struct{}), release: make(chan struct{})}
}

func (f *blockingForwarder) Forward(ctx context.Context, writer http.ResponseWriter, request proxy.Request) proxy.Result {
	f.once.Do(func() { close(f.started) })
	select {
	case <-f.release:
		request.Target.Complete(domain.InferenceSuccess)
		writer.WriteHeader(http.StatusOK)
		written, _ := writer.Write([]byte(`{"ok":true}`))
		return proxy.Result{BackendID: request.Target.Backend.ID, Status: http.StatusOK, BytesSent: int64(written)}
	case <-ctx.Done():
		request.Target.Complete(domain.InferenceNeutral)
		return proxy.Result{BackendID: request.Target.Backend.ID, Cancelled: true, Err: ctx.Err()}
	}
}

func testKey(t *testing.T) (string, domain.APIKey) {
	t.Helper()
	plaintext, err := apikey.Generate(bytes.NewReader(bytes.Repeat([]byte{0x42}, 32)))
	if err != nil {
		t.Fatal(err)
	}
	secret := []byte(strings.Repeat("s", 32))
	return plaintext.Value, domain.APIKey{
		ID: 2, ClientID: 1, Prefix: plaintext.Prefix, SecretHash: apikey.Digest(secret, plaintext.Value), CreatedAt: testNow,
	}
}

func enabledClient() domain.Client {
	return domain.Client{ID: 1, Name: "client", Enabled: true, PriorityClass: domain.PriorityHigh, VLLMPriority: -10, MaxConcurrency: 2}
}

func disabledClient() domain.Client { value := enabledClient(); value.Enabled = false; return value }
func backgroundClient() domain.Client {
	value := enabledClient()
	value.PriorityClass = domain.PriorityBackground
	value.VLLMPriority = 100
	return value
}
func withRevoked(key domain.APIKey) domain.APIKey {
	value := testNow
	key.RevokedAt = &value
	return key
}
func withExpiry(key domain.APIKey, value time.Time) domain.APIKey { key.ExpiresAt = &value; return key }

func post(url, rawKey string) (*http.Response, error) {
	request, err := http.NewRequest(http.MethodPost, url+"/v1/completions", strings.NewReader(`{"model":"public-model"}`))
	if err != nil {
		return nil, err
	}
	request.Header.Set("Authorization", "Bearer "+rawKey)
	return http.DefaultClient.Do(request)
}

func assertErrorCode(t *testing.T, body []byte, want string) {
	t.Helper()
	var envelope struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		t.Fatalf("invalid error JSON %s: %v", body, err)
	}
	if envelope.Error.Code != want {
		t.Fatalf("error code = %q, want %q; body=%s", envelope.Error.Code, want, body)
	}
}

func TestInferenceStreamField(t *testing.T) {
	for _, path := range []string{"/v1/chat/completions", "/v1/completions", "/v1/responses"} {
		for _, value := range []string{"", "true", "false", "null", `"true"`, `"false"`, `"null"`, "0", "1", "[]", "{}"} {
			t.Run(path+"/"+value, func(t *testing.T) {
				raw, key := testKey(t)
				f := &capturingForwarder{}
				h, _ := newFixture(t, fixtureOptions{client: enabledClient(), key: key, forwarder: f})
				field := ""
				if value != "" {
					field = `,"stream":` + value
				}
				req := httptest.NewRequest("POST", path, strings.NewReader(`{"model":"public-model","nested":{"stream":true}`+field+"}"))
				req.Header.Set("Authorization", "Bearer "+raw)
				w := httptest.NewRecorder()
				h.ServeHTTP(w, req)
				switch value {
				case "", "true", "false", "null":
					if w.Code != 200 || f.Request().Streaming != (value == "true") {
						t.Fatalf("status %d mode %t", w.Code, f.Request().Streaming)
					}
					var payload map[string]json.RawMessage
					if err := json.Unmarshal(f.Request().Body, &payload); err != nil {
						t.Fatal(err)
					}
					want := value
					if value == "null" {
						want = "false"
					}
					if string(payload["stream"]) != want || string(payload["nested"]) != `{"stream":true}` {
						t.Fatalf("unexpected upstream payload %s", f.Request().Body)
					}
					if _, ok := payload["stream_options"]; ok && value != "true" {
						t.Fatalf("non-streaming payload gained stream_options")
					}
				default:
					if w.Code != 400 || !strings.Contains(w.Body.String(), "stream must be a boolean or null") || f.Calls() != 0 {
						t.Fatalf("status %d calls %d", w.Code, f.Calls())
					}
				}
			})
		}
	}
}

func TestIdentityNegotiationBeforeAdmission(t *testing.T) {
	raw, key := testKey(t)
	const valid = `{"model":"public-model"}`
	for _, path := range []string{"/v1/completions", "/v1/chat/completions", "/v1/responses"} {
		for _, tc := range []struct {
			lines       []string
			body, token string
			status      int
		}{
			{nil, valid, raw, 200}, {[]string{""}, valid, raw, 200}, {[]string{"gzip"}, valid, raw, 200},
			{[]string{"*;q=0", "IdEnTiTy;Q=0.001"}, valid, raw, 200},
			{[]string{"identity;q=1, *;q=0"}, valid, raw, 200},
			{[]string{"gzip, identity;q=0"}, valid, raw, 406},
			{[]string{"br", "gzip, IdEntitY ; Q=0.000"}, valid, raw, 406},
			{[]string{"*;q=0"}, valid, raw, 406},
			{[]string{"identity;q=0"}, valid, "invalid", 401},
			{[]string{"identity;q=0"}, `{"model":"other"}`, raw, 403},
			{[]string{"identity;q=0"}, `{"model":"public-model","stream":"true"}`, raw, 400},
		} {
			f := &capturingForwarder{}
			h, rt := newFixture(t, fixtureOptions{client: enabledClient(), key: key, forwarder: f})
			req := httptest.NewRequest("POST", path, strings.NewReader(tc.body))
			req.Header.Set("Authorization", "Bearer "+tc.token)
			for _, v := range tc.lines {
				req.Header.Add("Accept-Encoding", v)
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)
			if w.Code != tc.status {
				t.Errorf("%s %q status %d want %d: %s", path, tc.lines, w.Code, tc.status, w.Body)
				continue
			}
			if tc.status != 200 {
				if f.Calls() != 0 || rt.poolAttempts != 0 || rt.backendAttempts != 0 {
					t.Errorf("unexpected admission %s %q", path, tc.lines)
				}
				var envelope httpapi.ErrorEnvelope
				if json.Unmarshal(w.Body.Bytes(), &envelope) != nil || envelope.Error.Code == "" {
					t.Errorf("missing error envelope %s", w.Body)
				}
			}
		}
	}
	h, _ := newFixture(t, fixtureOptions{client: enabledClient(), key: key})
	req := httptest.NewRequest("GET", "/v1/models", nil)
	req.Header.Set("Authorization", "Bearer "+raw)
	req.Header.Set("Accept-Encoding", "identity;q=0")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != 200 {
		t.Fatal(w.Code)
	}
}
