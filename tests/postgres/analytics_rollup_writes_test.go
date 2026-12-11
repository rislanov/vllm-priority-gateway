package postgres_test

import (
	"os"
	"testing"
	"time"

	"github.com/rislanov/vllm-priority-gateway/internal/analytics"
)

func TestPostgresAnalyticsRollupWrites(t *testing.T) {
	store := openTestStore(t, os.Getenv("LLMGW_POSTGRES_TEST_DSN"))
	ctx := t.Context()
	base := time.Date(2026, 10, 1, 3, 0, 0, 0, time.UTC)
	input, output, cached := int64(10), int64(2), int64(4)
	first := postgresAnalyticsRecord("first", base, 1, "Old", 2, "Old model", &input, &output, &cached)
	renamed := postgresAnalyticsRecord("renamed", base, 1, "New", 2, "New model", &input, &output, nil)
	batch := []analytics.RequestRecord{first, renamed, first}
	if err := store.InsertUsageBatch(ctx, batch); err != nil {
		t.Fatal(err)
	}
	late := postgresAnalyticsRecord("late", base.Add(-time.Hour), 1, "Old", 2, "Old model", &input, &output, nil)
	results := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func() { results <- store.InsertUsageBatch(ctx, []analytics.RequestRecord{first, late}) }()
	}
	for i := 0; i < 2; i++ {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	var journal, count, tokens, cache, known int64
	var client, model, groupName string
	err := store.AnalyticsPool().QueryRow(ctx, `SELECT (SELECT count(*) FROM usage_requests),
		request_count, input_tokens, cache_read_tokens, cache_known_input_tokens,
		(SELECT name FROM usage_clients WHERE client_id = 1),
		(SELECT name FROM usage_models WHERE model_pool_id = 2), last_client_name FROM usage_daily`).
		Scan(&journal, &count, &tokens, &cache, &known, &client, &model, &groupName)
	if err != nil || journal != 3 || count != 3 || tokens != 30 || cache != 4 || known != 10 || client != "New" || model != "New model" || groupName != client {
		t.Fatalf("journal=%d daily=%d tokens=%d cache=%d known=%d names=%q/%q/%q err=%v", journal, count, tokens, cache, known, client, model, groupName, err)
	}

	const reject = "ALTER TABLE usage_models ADD CONSTRAINT reject_model CHECK (model_pool_id <> 99)"
	if _, err := store.AnalyticsPool().Exec(ctx, reject); err != nil {
		t.Fatal(err)
	}
	defer store.AnalyticsPool().Exec(ctx, "ALTER TABLE usage_models DROP CONSTRAINT reject_model")
	rejected := postgresAnalyticsRecord("rejected", base, 99, "Rejected", 99, "Rejected", nil, nil, nil)
	if err := store.InsertUsageBatch(ctx, []analytics.RequestRecord{rejected}); err == nil {
		t.Fatal("expected a rollup write error")
	}
	var partial int64
	err = store.AnalyticsPool().QueryRow(ctx, `SELECT
		(SELECT count(*) FROM usage_requests WHERE request_id = 'rejected')
		+ (SELECT count(*) FROM usage_daily WHERE client_id = 99)
		+ (SELECT count(*) FROM usage_clients WHERE client_id = 99)
		+ (SELECT count(*) FROM usage_models WHERE model_pool_id = 99)`).Scan(&partial)
	if err != nil || partial != 0 {
		t.Fatalf("partial batch = %d, err = %v", partial, err)
	}
}
