package proxy_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/rislanov/vllm-priority-gateway/internal/domain"
	"github.com/rislanov/vllm-priority-gateway/internal/proxy"
)

func TestInferenceEncodingWire(t *testing.T) {
	for _, sse := range []bool{false, true} {
		for _, accept := range []string{"", "identity", "gzip"} {
			t.Run(fmt.Sprintf("sse=%t/accept=%s", sse, accept), func(t *testing.T) { checkEncodingWire(t, sse, accept, false, false) })
		}
		t.Run(fmt.Sprintf("sse=%t/forced", sse), func(t *testing.T) { checkEncodingWire(t, sse, "gzip", true, false) })
	}
	t.Run("cancel", func(t *testing.T) { checkEncodingWire(t, true, "gzip", false, true) })
}

func checkEncodingWire(t *testing.T, sse bool, accept string, forced, cancelEarly bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	content := "application/json"
	const payload = `{"usage":{"prompt_tokens":12,"completion_tokens":2}}`
	first, last := "", payload
	if sse {
		content = "text/event-stream"
		// Flush the prefix while the sole event is still incomplete.
		first = `data: {"output":"` + strings.Repeat("x", 128<<10)
		last = `",` + payload[1:] + "\n\ndata: [DONE]\n\n"
	}
	var compressed bytes.Buffer
	z := gzip.NewWriter(&compressed)
	io.WriteString(z, first+last)
	z.Close()
	release, terminated := make(chan struct{}), make(chan struct{})
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(terminated)
		offered := r.Header.Get("Accept-Encoding")
		if offered != "identity" {
			t.Errorf("upstream Accept-Encoding %q", offered)
		}
		w.Header().Set("Content-Type", content)
		head, tail := first, last
		if forced || strings.Contains(offered, "gzip") {
			w.Header().Set("Content-Encoding", "gzip")
			head, tail = "", compressed.String()
			if sse {
				head, tail = tail[:10], tail[10:]
			}
		}
		if !sse {
			w.Header().Set("Content-Length", strconv.Itoa(len(tail)))
		}
		w.WriteHeader(http.StatusCreated)
		if sse {
			io.WriteString(w, head)
			w.(http.Flusher).Flush()
			select {
			case <-release:
			case <-r.Context().Done():
				return
			case <-time.After(6 * time.Second):
				return
			}
		}
		io.WriteString(w, tail)
	}))
	defer backend.Close()
	result := make(chan proxy.Result, 1)
	forwarder := proxy.New(backend.Client())
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		result <- forwarder.Forward(r.Context(), w, proxy.Request{Method: "POST", Path: "/v1/completions", Headers: r.Header, Streaming: sse, Target: proxy.Target{Backend: domain.Backend{ID: 1, BaseURL: backend.URL}}})
	}))
	defer gateway.Close()
	defer cancel()
	client := gateway.Client()
	client.Transport.(*http.Transport).DisableCompression = true
	req, _ := http.NewRequestWithContext(ctx, "POST", gateway.URL, nil)
	if accept != "" {
		req.Header.Set("Accept-Encoding", accept)
	}
	response, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	want, encoding := first+last, ""
	if forced {
		want, encoding = compressed.String(), "gzip"
	}
	length := int64(len(want))
	if sse {
		length = -1
	}
	if response.StatusCode != 201 || response.Header.Get("Content-Type") != content || response.Header.Get("Content-Encoding") != encoding || response.ContentLength != length || response.Uncompressed {
		t.Fatalf("representation mismatch %d %v", response.StatusCode, response.Header)
	}
	var body bytes.Buffer
	if sse {
		n := len(first)
		if forced {
			n = 10
		}
		if _, err := io.CopyN(&body, response.Body, int64(n)); err != nil || body.String() != want[:n] {
			t.Fatalf("first flush %q %v", body.String(), err)
		}
		if cancelEarly {
			cancel()
			select {
			case <-terminated:
			case <-time.After(time.Second):
				t.Fatal("upstream did not stop")
			}
			select {
			case got := <-result:
				if !got.Cancelled || got.Usage != nil || got.RetryCount != 0 {
					t.Fatal(got)
				}
			case <-time.After(time.Second):
				t.Fatal("proxy did not return")
			}
			return
		}
		close(release)
	}
	if _, err := io.Copy(&body, response.Body); err != nil || body.String() != want {
		t.Fatalf("body mismatch %q %v", body.String(), err)
	}
	got := <-result
	if got.Err != nil || got.RetryCount != 0 || got.UsageParseFailure != "" {
		t.Fatal(got)
	}
	if forced {
		if got.Usage != nil || got.UsageDiagnostic != "unsupported_encoding" {
			t.Fatal(got)
		}
	} else if got.Usage == nil || got.Usage.InputTokens != 12 || got.Usage.OutputTokens != 2 || got.UsageDiagnostic != "" {
		t.Fatal(got)
	}
}

func TestRetryRenegotiatesIdentity(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Values("Accept-Encoding"); len(got) != 1 || got[0] != "identity" {
			t.Errorf("%s offered %q", r.URL.Path, got)
		}
		if r.URL.Path == "/first" {
			w.Header().Set("Content-Length", "50")
			w.WriteHeader(http.StatusOK)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"usage":{"prompt_tokens":12,"completion_tokens":2}}`)
	}))
	defer upstream.Close()
	req := proxy.Request{Method: "POST", Headers: http.Header{"Accept-Encoding": {"gzip"}}, Target: proxy.Target{Backend: domain.Backend{ID: 1, BaseURL: upstream.URL + "/first"}},
		SelectAlternate: func(map[int64]struct{}) (proxy.Target, error) {
			return proxy.Target{Backend: domain.Backend{ID: 2, BaseURL: upstream.URL + "/next"}}, nil
		}}
	got := proxy.New(upstream.Client()).Forward(t.Context(), httptest.NewRecorder(), req)
	if got.Err != nil || got.RetryCount != 1 || got.Usage == nil || got.Usage.InputTokens != 12 || got.Usage.OutputTokens != 2 || req.Headers.Get("Accept-Encoding") != "gzip" {
		t.Fatal(got)
	}
}
