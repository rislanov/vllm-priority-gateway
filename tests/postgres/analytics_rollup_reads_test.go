package postgres_test

import (
	"os"
	"testing"
	"time"

	"github.com/rislanov/vllm-priority-gateway/internal/analytics"
)

func TestPostgresAnalyticsCleanupRoundsCutoffUpToMicrosecond(t *testing.T) {
	store := openTestStore(t, os.Getenv("LLMGW_POSTGRES_TEST_DSN"))
	at := time.Date(2026, 10, 21, 0, 0, 0, 0, time.UTC)
	records := []analytics.RequestRecord{
		postgresAnalyticsRecord("expired", at, 1, "Client", 2, "Model", nil, nil, nil),
		postgresAnalyticsRecord("fresh", at.Add(time.Microsecond), 1, "Client", 2, "Model", nil, nil, nil),
	}
	if err := store.InsertUsageBatch(t.Context(), records); err != nil {
		t.Fatal(err)
	}
	if n, err := store.DeleteUsageBefore(t.Context(), at.Add(time.Nanosecond)); err != nil || n != 1 {
		t.Fatalf("deleted=%d, err=%v, want one expired row", n, err)
	}
}

func TestPostgresAnalyticsRollupReads(t *testing.T) {
	store := openTestStore(t, os.Getenv("LLMGW_POSTGRES_TEST_DSN"))
	ctx := t.Context()
	day := time.Date(2026, 10, 21, 0, 0, 0, 0, time.UTC)
	input, output, cache := int64(10), int64(2), int64(4)
	records := []analytics.RequestRecord{
		postgresAnalyticsRecord("excluded", day.Add(-time.Hour), 1, "Other time", 2, "Model", nil, nil, nil),
		postgresAnalyticsRecord("old", day, 1, "Old", 2, "Model", &input, &output, &cache),
		postgresAnalyticsRecord("recent", day.Add(24*time.Hour), 1, "New", 2, "Model", &input, &output, nil),
		postgresAnalyticsRecord("other", day.Add(24*time.Hour), 9, "Other", 9, "Other", nil, nil, nil),
		postgresAnalyticsRecord("excluded-end", day.Add(30*time.Hour), 1, "Outside", 2, "Model", nil, nil, nil),
	}
	if err := store.InsertUsageBatch(ctx, records); err != nil {
		t.Fatal(err)
	}
	if _, err := store.DeleteUsageBefore(ctx, day.Add(24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	client, model, metered := int64(1), int64(2), true
	filter := analytics.Filter{From: day, To: day.Add(30 * time.Hour), ClientID: &client, ModelPoolID: &model, UsageAvailable: &metered}
	dataset, page, err := store.AnalyticsDashboard(ctx, filter, 100, 0)
	if err != nil {
		t.Fatal(err)
	}
	if dataset.Summary.RequestCount != 2 || dataset.Summary.InputTokens != 20 || dataset.Summary.CacheHitRatio == nil || *dataset.Summary.CacheHitRatio != 0.4 {
		t.Fatalf("summary = %+v", dataset.Summary)
	}
	if len(dataset.Breakdown) != 1 || dataset.Breakdown[0].ClientName != "New" || dataset.Clients[0].Name != "Outside" {
		t.Fatalf("breakdown = %+v, dimensions = %+v", dataset.Breakdown, dataset.Clients)
	}
	if len(dataset.Series) != 2 || dataset.Series[0].RequestCount != 1 || dataset.Series[1].RequestCount != 1 {
		t.Fatalf("series = %+v", dataset.Series)
	}
	if page.Total != 1 || len(page.Requests) != 1 || page.Requests[0].RequestID != "recent" {
		t.Fatalf("page = %+v", page)
	}
}
