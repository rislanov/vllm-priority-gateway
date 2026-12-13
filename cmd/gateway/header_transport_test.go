package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rislanov/vllm-priority-gateway/internal/config"
	"github.com/rislanov/vllm-priority-gateway/internal/domain"
	"github.com/rislanov/vllm-priority-gateway/internal/observability"
	"github.com/rislanov/vllm-priority-gateway/internal/proxy"
)

func TestInferenceHeaderTransports(t *testing.T) {
	for _, major := range []int{1, 2} {
		t.Run(fmt.Sprintf("HTTP%d", major), func(t *testing.T) {
			const streamTimeout = 200 * time.Millisecond
			const batchTimeout = 4 * streamTimeout
			const chunk = "data: {\"choices\":[]}\n\n"
			const end = "data: [DONE]\n\n"
			const batch = `{"choices":[]}`
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			retryStarted := make(chan struct{})
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.ProtoMajor != major {
					t.Errorf("negotiated %s, want HTTP/%d", r.Proto, major)
				}
				switch r.URL.Path {
				case "/stall":
					select {
					case <-r.Context().Done():
					case <-ctx.Done():
					}
				case "/alternate":
					close(retryStarted)
					w.Header().Set("Content-Type", "text/event-stream")
					io.WriteString(w, chunk)
					w.(http.Flusher).Flush()
					// A gap after the first chunk must not fire the header timer.
					time.Sleep(2 * streamTimeout)
					io.WriteString(w, end)
				case "/batch":
					// Wait past the streaming deadline, but inside the batch deadline.
					select {
					case <-retryStarted:
					case <-ctx.Done():
						return
					}
					w.Header().Set("Content-Type", "application/json")
					w.(http.Flusher).Flush()
					time.Sleep(batchTimeout + 100*time.Millisecond)
					io.WriteString(w, batch)
				default:
					t.Errorf("unexpected path %q", r.URL.Path)
					w.WriteHeader(http.StatusBadRequest)
				}
			}))
			server.EnableHTTP2 = major == 2
			server.StartTLS()
			defer server.Close()
			base := server.Client().Transport.(*http.Transport).Clone()
			base.ResponseHeaderTimeout = time.Minute
			app := &gatewayApplication{transport: base}
			metrics := observability.NewMetrics()
			forwarder := app.inferenceProxy(config.Config{
				Streaming:    config.HeaderPolicy{Timeout: streamTimeout, Retries: 1},
				NonStreaming: config.HeaderPolicy{Timeout: batchTimeout},
			}, metrics, slog.New(slog.NewTextHandler(io.Discard, nil)))
			for _, pool := range app.inferencePools {
				defer pool.CloseIdleConnections()
			}
			if len(app.inferencePools) != 2 || base.ResponseHeaderTimeout != time.Minute {
				t.Fatal("expected two additional pools and unchanged base transport")
			}
			var wg sync.WaitGroup
			for _, tc := range []struct {
				name, path string
				streaming  bool
				body       string
				outcomes   []domain.InferenceOutcome
			}{
				{"stream", "/stall", true, chunk + end, []domain.InferenceOutcome{domain.InferenceFailure, domain.InferenceSuccess}},
				{"batch", "/batch", false, batch, []domain.InferenceOutcome{domain.InferenceSuccess}},
				{"no-retry", "/stall", false, "", []domain.InferenceOutcome{domain.InferenceFailure}},
				{"no-alternate", "/stall", true, "", []domain.InferenceOutcome{domain.InferenceFailure}},
				{"canceled", "/stall", true, "", []domain.InferenceOutcome{domain.InferenceFailure, domain.InferenceNeutral}},
				{"invalid", "/stall", true, "", []domain.InferenceOutcome{domain.InferenceFailure, domain.InferenceNeutral}},
			} {
				wg.Go(func() {
					attemptCtx, stop := context.WithCancel(ctx)
					defer stop()
					var outcomes []domain.InferenceOutcome
					target := func(id int64, url string) proxy.Target {
						return proxy.Target{Backend: domain.Backend{ID: id, BaseURL: url}, Complete: func(o domain.InferenceOutcome) { outcomes = append(outcomes, o) }}
					}
					w := httptest.NewRecorder()
					result := forwarder.Forward(attemptCtx, w, proxy.Request{
						Streaming: tc.streaming, Method: "POST", Target: target(1, server.URL+tc.path),
						SelectAlternate: func(excluded map[int64]struct{}) (proxy.Target, error) {
							if _, ok := excluded[1]; !ok || !tc.streaming {
								t.Errorf("%s unexpected selection %+v", tc.name, excluded)
							}
							switch tc.name {
							case "no-alternate":
								return proxy.Target{}, errors.New("no alternate")
							case "canceled":
								stop()
							case "invalid":
								return target(2, "/relative"), nil
							}
							return target(2, server.URL+"/alternate"), nil
						},
					})
					if !slices.Equal(outcomes, tc.outcomes) || w.Body.String() != tc.body || (result.Err == nil) != (tc.body != "") || result.Cancelled != (tc.name == "canceled") {
						t.Errorf("%s outcomes %v body %q result %+v", tc.name, outcomes, w.Body.String(), result)
					}
					if tc.name == "stream" && (result.BackendID != 2 || result.RetryCount != 1) {
						t.Errorf("stream retry result %+v", result)
					}
				})
			}
			wg.Wait()
			w := httptest.NewRecorder()
			metrics.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
			for _, want := range []string{
				`llmgw_response_header_timeouts_total{mode="streaming"} 4`,
				`llmgw_response_header_timeouts_total{mode="non_streaming"} 1`,
				`llmgw_response_header_timeout_retries_total{mode="streaming"} 1`,
				`llmgw_response_header_timeout_retries_total{mode="non_streaming"} 0`,
			} {
				if !strings.Contains(w.Body.String(), want+"\n") {
					t.Errorf("missing metric %s", want)
				}
			}
		})
	}
}
