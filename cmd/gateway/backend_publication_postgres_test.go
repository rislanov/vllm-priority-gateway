package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/rislanov/vllm-priority-gateway/internal/config"
	"github.com/rislanov/vllm-priority-gateway/internal/domain"
	"github.com/rislanov/vllm-priority-gateway/internal/httpapi"
	"github.com/rislanov/vllm-priority-gateway/internal/store"
)

func TestGatewayBackendPublicationAcrossPostgresReplicas(t *testing.T) {
	env := validEnvironment("")
	delete(env, "LLMGW_DATABASE_PATH")
	env["LLMGW_DATABASE_DRIVER"] = "postgres"
	env["LLMGW_DATABASE_URL"] = isolatedApplicationPostgresURL(t)
	// A peer must observe the mutation through WatchConfig before the periodic poll.
	env["LLMGW_CONFIG_POLL_INTERVAL"] = "1m"
	env["LLMGW_SHUTDOWN_GRACE_PERIOD"] = "5s"
	cfg, err := config.Load(mapLookup(env))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	start := func() *gatewayApplication {
		t.Helper()
		app, err := newGatewayApplication(ctx, cfg, mapLookup(env), io.Discard)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			shutdown, stop := context.WithTimeout(context.Background(), 5*time.Second)
			defer stop()
			if err := app.Close(shutdown); err != nil {
				t.Error(err)
			}
		})
		return app
	}
	admin, peer := start(), start()
	pool, err := admin.database.CreatePool(ctx, store.CreatePoolParams{PublicModelName: "publication", UpstreamModelName: "upstream", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) }))
	t.Cleanup(upstream.Close)
	input := httpapi.BackendInput{ModelPoolID: pool.ID, Name: "gpu", BaseURL: upstream.URL, Enabled: true, CapacityHint: 1, RunningSoftLimit: 8}
	mutate := func(method, path string, status int) domain.Backend {
		t.Helper()
		body, err := json.Marshal(input)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequestWithContext(ctx, method, "/admin/api/backends"+path, bytes.NewReader(body))
		req.SetBasicAuth(cfg.AdminUsername, cfg.AdminPassword)
		req.Header.Set("Content-Type", "application/json")
		const token = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
		req.AddCookie(&http.Cookie{Name: "llmgw_csrf", Value: token})
		req.Header.Set("X-CSRF-Token", token)
		res := httptest.NewRecorder()
		admin.handler.ServeHTTP(res, req)
		if res.Code != status {
			t.Fatalf("%s %s returned %d: %s", method, path, res.Code, res.Body)
		}
		snapshot, err := admin.database.LoadSnapshot(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if method == http.MethodDelete {
			if len(snapshot.Backends) != 0 {
				t.Fatal("deleted backend still registered")
			}
			return domain.Backend{}
		}
		if len(snapshot.Backends) != 1 {
			t.Fatalf("unexpected backends: %+v", snapshot.Backends)
		}
		return snapshot.Backends[0]
	}
	// BackendHealth checks full local worker identity independently of shared circuit state.
	check := func(label string, previous, current domain.Backend) {
		t.Helper()
		matches := func(app *gatewayApplication) bool {
			_, old := app.manager.BackendHealth(previous, time.Now())
			_, live := app.manager.BackendHealth(current, time.Now())
			return !old && live == current.Enabled
		}
		if !matches(admin) {
			t.Fatalf("%s: Admin returned before worker publication", label)
		}
		deadline := time.Now().Add(5 * time.Second)
		for !matches(peer) {
			if time.Now().After(deadline) {
				t.Fatalf("%s: peer did not reconcile old=%+v new=%+v", label, previous, current)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	created := mutate(http.MethodPost, "", http.StatusCreated)
	check("create", domain.Backend{}, created)
	path := fmt.Sprintf("/%d", created.ID)
	input.Name = "replacement"
	replaced := mutate(http.MethodPut, path, http.StatusOK)
	check("replace", created, replaced)
	if err := peer.Close(ctx); err != nil {
		t.Fatal(err)
	}
	peer = start()
	if _, ok := peer.manager.BackendHealth(replaced, time.Now()); !ok {
		t.Fatal("startup recovery lost replacement worker")
	}
	drained := mutate(http.MethodPost, path+"/drain", http.StatusOK)
	check("drain", replaced, drained)
	input.Enabled = false
	disabled := mutate(http.MethodPut, path, http.StatusOK)
	check("disable", drained, disabled)
	input.Enabled = true
	enabled := mutate(http.MethodPut, path, http.StatusOK)
	check("enable", disabled, enabled)
	check("delete", enabled, mutate(http.MethodDelete, path, http.StatusNoContent))
}
