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

func (analyticsTestRuntime) ReconcileCurrent(func() []domain.Backend) error { return nil }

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
			var page analytics.RequestPage
			if err := json.Unmarshal(get("/admin/api/analytics/requests?range=90d").Body.Bytes(), &page); err != nil || page.Total != int64(test.details) {
				t.Fatalf("page before physical cleanup = %+v, err=%v", page, err)
			}
			linesBefore, err := csv.NewReader(get("/admin/api/analytics/export.csv?range=90d").Body).ReadAll()
			if err != nil || len(linesBefore) != 1+test.details {
				t.Fatalf("CSV before physical cleanup has %d lines, err=%v", len(linesBefore), err)
			}
			if test.retention > 0 {
				if _, err := store.DeleteUsageBefore(t.Context(), now.Add(-test.retention)); err != nil {
					t.Fatal(err)
				}
			}
			var dataset analytics.Dataset
			if err := json.Unmarshal(get("/admin/api/analytics?range=90d").Body.Bytes(), &dataset); err != nil || dataset.Summary.RequestCount != 3 {
				t.Fatalf("history = %+v, err=%v", dataset.Summary, err)
			}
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
			if test.retention == 720*time.Hour {
				handler = analyticsTestHandler(t, store, now.Add(time.Nanosecond), test.retention)
				html := get("/admin/analytics?range=30d").Body.String()
				if strings.Contains(html, "The request list and CSV include details from") {
					t.Fatal("a range starting exactly at the retention cutoff was reported as clipped")
				}
			}

			// A larger retention setting after cleanup does not restore dropped rows.
			if test.retention == 48*time.Hour {
				handler = analyticsTestHandler(t, store, now, 1440*time.Hour)
				window := "?from=2026-11-01T12:00:00Z&to=2026-11-01T12:00:01Z"
				const warning = "Earlier cleanup may have removed request details"
				html := get("/admin/analytics" + window).Body.String()
				if !strings.Contains(html, warning) || !strings.Contains(html, "No retained request details") {
					t.Fatal("missing notice for a range emptied by earlier retention")
				}
				late := postgresAnalyticsRecord("received-late", cutoff, 1, "Client", 2, "Model", nil, nil, nil)
				if err := store.InsertUsageBatch(t.Context(), []analytics.RequestRecord{late}); err != nil {
					t.Fatal(err)
				}
				dataset = analytics.Dataset{}
				if err := json.Unmarshal(get("/admin/api/analytics"+window).Body.Bytes(), &dataset); err != nil || dataset.Summary.RequestCount != 4 || dataset.EffectiveFrom == nil {
					t.Fatalf("historical summary after increasing retention = %+v err=%v", dataset.Summary, err)
				}
				if !dataset.DetailsPartial || dataset.DetailsCompleteFrom == nil || !dataset.DetailsCompleteFrom.Equal(cutoff.Add(2*time.Microsecond)) ||
					dataset.DetailsFrom == nil || !dataset.DetailsFrom.Equal(now.Add(-1440*time.Hour)) {
					t.Fatalf("unexpected retention boundaries: %+v", dataset)
				}
				csvRows, err := csv.NewReader(get("/admin/api/analytics/export.csv" + window).Body).ReadAll()
				if err != nil || len(csvRows) != 2 || !strings.Contains(strings.Join(csvRows[1], ","), late.RequestID) {
					t.Fatalf("expected only the late detail in CSV: %v, %v", csvRows, err)
				}
				if err := json.Unmarshal(get("/admin/api/analytics/requests"+window).Body.Bytes(), &page); err != nil || page.Total != 1 || page.Requests[0].RequestID != late.RequestID {
					t.Fatalf("details after increasing retention = %+v err=%v", page, err)
				}
				html = get("/admin/analytics" + window).Body.String()
				if !strings.Contains(html, warning) || !strings.Contains(html, "Showing 1–1 of 1") {
					t.Fatal("dashboard must show one of one available detail rows")
				}
				handler = analyticsTestHandler(t, store, now, 0)
				if !strings.Contains(get("/admin/analytics"+window).Body.String(), warning) || strings.Contains(get("/admin/analytics?range=1h").Body.String(), warning) {
					t.Fatal("disabled retention must preserve the warning only for affected ranges")
				}
				if err := json.Unmarshal(get("/admin/api/analytics?from=2020-01-01T00:00:00Z&to=9999-12-31T23:59:59.999999999Z").Body.Bytes(), &dataset); err != nil || dataset.Summary.RequestCount != 4 || dataset.EffectiveTo == nil {
					t.Fatalf("extreme historical summary = %+v and end %v, err=%v", dataset.Summary, dataset.EffectiveTo, err)
				}
			}
		})
	}
}

func analyticsDiscardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}
