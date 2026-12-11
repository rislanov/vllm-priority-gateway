package postgres_test

import (
	"crypto/rand"
	"encoding/csv"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/rislanov/vllm-priority-gateway/internal/analytics"
	"github.com/rislanov/vllm-priority-gateway/internal/domain"
	"github.com/rislanov/vllm-priority-gateway/internal/httpapi"
	"github.com/rislanov/vllm-priority-gateway/internal/registry"
	pgstore "github.com/rislanov/vllm-priority-gateway/internal/store/postgres"
	"github.com/rislanov/vllm-priority-gateway/internal/web"
)

const analyticsBenchUser = "analytics-test"
const analyticsBenchPassword = "analytics-test-password"

type analyticsTestRuntime struct{}

func (analyticsTestRuntime) Reconcile([]domain.Backend) error { return nil }

func (analyticsTestRuntime) Snapshot(int64, time.Time) domain.BackendRuntime {
	return domain.BackendRuntime{}
}

func (analyticsTestRuntime) PoolSnapshot(int64, time.Time) domain.PoolRuntime {
	return domain.PoolRuntime{}
}

func analyticsTestHandler(t *testing.T, store *pgstore.Store, now time.Time, retention time.Duration) http.Handler {
	t.Helper()
	service, err := httpapi.NewAdminService(httpapi.AdminDependencies{
		Store: store, Analytics: store, Registry: registry.New(store), Runtime: analyticsTestRuntime{},
		HMACSecret: []byte(strings.Repeat("x", 32)), Now: func() time.Time { return now },
		AnalyticsRetention: retention,
	})
	if err != nil {
		t.Fatal(err)
	}
	webHandler, err := web.New(service)
	if err != nil {
		t.Fatal(err)
	}
	security, err := httpapi.NewAdminSecurity(httpapi.AdminSecurityConfig{
		Username: analyticsBenchUser, Password: analyticsBenchPassword, Random: rand.Reader,
	})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle("/admin/api/", security.Wrap(httpapi.NewAdminAPI(service)))
	mux.Handle("/admin/", security.Wrap(webHandler))
	return mux
}

func TestPostgresAnalyticsRollupRetention(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	cutoff := now.Add(-720 * time.Hour)
	for _, test := range []struct {
		retention time.Duration
		details   int
	}{
		{0, 3}, {48 * time.Hour, 0}, {720 * time.Hour, 2}, {1440 * time.Hour, 3},
	} {
		t.Run(test.retention.String(), func(t *testing.T) {
			store := openTestStore(t, os.Getenv("LLMGW_POSTGRES_TEST_DSN"))
			records := []analytics.RequestRecord{
				postgresAnalyticsRecord("expired", cutoff.Add(-time.Microsecond), 1, "Client", 2, "Model", nil, nil, nil),
				postgresAnalyticsRecord("boundary", cutoff, 1, "Client", 2, "Model", nil, nil, nil),
				postgresAnalyticsRecord("fresh", cutoff.Add(time.Microsecond), 1, "Client", 2, "Model", nil, nil, nil),
			}
			if err := store.InsertUsageBatch(t.Context(), records); err != nil {
				t.Fatal(err)
			}

			// Use a fixed time for the collector's cutoff operation and for all HTTP requests.
			if test.retention > 0 {
				if _, err := store.DeleteUsageBefore(t.Context(), now.Add(-test.retention)); err != nil {
					t.Fatal(err)
				}
			}
			handler := analyticsTestHandler(t, store, now, test.retention)
			get := func(path string) *httptest.ResponseRecorder {
				request := httptest.NewRequest(http.MethodGet, path, nil)
				request.SetBasicAuth(analyticsBenchUser, analyticsBenchPassword)
				response := httptest.NewRecorder()
				handler.ServeHTTP(response, request)
				if response.Code != http.StatusOK {
					t.Fatalf("%s: %d %s", path, response.Code, response.Body.String())
				}
				return response
			}
			var dataset analytics.Dataset
			if err := json.Unmarshal(get("/admin/api/analytics?range=90d").Body.Bytes(), &dataset); err != nil || dataset.Summary.RequestCount != 3 {
				t.Fatalf("history = %+v, err=%v", dataset.Summary, err)
			}
			var page analytics.RequestPage
			if err := json.Unmarshal(get("/admin/api/analytics/requests?range=90d").Body.Bytes(), &page); err != nil || page.Total != int64(test.details) {
				t.Fatalf("page = %+v, err=%v", page, err)
			}
			lines, err := csv.NewReader(get("/admin/api/analytics/export.csv?range=90d").Body).ReadAll()
			if err != nil || len(lines) != 1+test.details {
				t.Fatalf("CSV has %d lines, err=%v", len(lines), err)
			}
			html := get("/admin/analytics?range=90d").Body.String()
			if !strings.Contains(html, "Download CSV") ||
				(test.retention > 0 && !strings.Contains(html, "Historical totals use whole UTC days")) {
				t.Fatal("HTML summary or archive boundary is missing")
			}
			if test.retention == 720*time.Hour && (page.Requests[1].RequestID != "boundary" || !strings.Contains(html, "2026-11-01T12:00:00Z")) {
				t.Fatalf("cutoff row or timestamp missing: %+v", page)
			}

			// A larger retention setting after cleanup does not restore dropped rows.
			if test.retention == 48*time.Hour {
				after := analyticsTestHandler(t, store, now, 1440*time.Hour)
				req := httptest.NewRequest("GET", "/admin/api/analytics?from=2026-11-01T12:00:00Z&to=2026-11-01T12:00:01Z", nil)
				req.SetBasicAuth(analyticsBenchUser, analyticsBenchPassword)
				res := httptest.NewRecorder()
				after.ServeHTTP(res, req)
				if err := json.Unmarshal(res.Body.Bytes(), &dataset); err != nil || dataset.Summary.RequestCount != 3 || dataset.EffectiveFrom == nil {
					t.Fatalf("after increasing retention: status=%d history=%+v err=%v", res.Code, dataset.Summary, err)
				}
			}
		})
	}
}

func analyticsDiscardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}
