package postgres_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/rislanov/vllm-priority-gateway/internal/analytics"
	pgstore "github.com/rislanov/vllm-priority-gateway/internal/store/postgres"
)

func prepareAnalyticsVolume(t *testing.T, dsn string, now time.Time, size int64) {
	t.Helper()
	ctx := t.Context()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	manifest, err := pgstore.MigrationManifest()
	if err != nil {
		t.Fatal(err)
	}
	for _, filename := range manifest {
		if !strings.HasSuffix(filename, ".up.sql") || filename >= "migrations/000008" {
			continue
		}
		sql, err := os.ReadFile(filepath.Join("../../internal/store/postgres", filename))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := conn.Exec(ctx, string(sql)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := conn.Exec(ctx, `CREATE TABLE schema_migrations (version bigint PRIMARY KEY, dirty boolean NOT NULL);
		INSERT INTO schema_migrations VALUES (7, false)`); err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	if _, err := conn.Exec(ctx, `DROP INDEX usage_requests_time_idx, usage_requests_client_time_idx, usage_requests_model_time_idx`); err != nil {
		t.Fatal(err)
	}
	_, err = conn.Exec(ctx, `INSERT INTO usage_requests (
		occurred_at,request_id,client_id,client_name,model_pool_id,model_name,backend_name,
		http_status,duration_ms,retry_count,disconnected,usage_available,input_tokens,output_tokens,cache_read_tokens
	)
	SELECT $1::timestamptz - interval '2160 hours' + (g - 1) * (7776000.0 / $2::bigint) * interval '1 second',
		'volume-' || g, 1 + g % 13, 'Client ' || (1 + g % 13), 1 + g % 4, 'Model ' || (1 + g % 4),
		'fixture', 200, 50, 0, false, g % 7 <> 0,
		CASE WHEN g % 7 <> 0 THEN 128 + g % 128 END,
		CASE WHEN g % 7 <> 0 THEN 32 + g % 32 END,
		CASE WHEN g % 7 <> 0 AND g % 3 <> 0 THEN g % 64 END
	FROM generate_series(1, $2::bigint) AS g`, now, size)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `CREATE INDEX usage_requests_time_idx ON usage_requests(occurred_at DESC, id DESC);
		CREATE INDEX usage_requests_client_time_idx ON usage_requests(client_id, occurred_at DESC);
		CREATE INDEX usage_requests_model_time_idx ON usage_requests(model_pool_id, occurred_at DESC);
		ANALYZE usage_requests`); err != nil {
		t.Fatal(err)
	}
	t.Logf("seed %d rows in %s", size, time.Since(started))
}

func openAnalyticsVolume(t *testing.T, dsn string) *pgstore.Store {
	t.Helper()
	store, err := pgstore.Open(t.Context(), pgstore.Options{
		DatabaseURL: dsn, ConfigMaxConns: 2, AnalyticsMaxConns: 4, CoordinationMaxConns: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func measureAnalyticsVolume(t *testing.T, store *pgstore.Store, now time.Time, phase string, samples int, writes *atomic.Int64) {
	t.Helper()
	server := httptest.NewServer(analyticsTestHandler(t, store, now, 720*time.Hour))
	defer server.Close()
	client := server.Client()
	client.Timeout = 2 * time.Minute
	for _, period := range []string{"24h", "7d", "30d", "90d"} {
		for _, filter := range []string{"", "&client_id=1&model_pool_id=1"} {
			times := make([]time.Duration, 0, samples)
			warmups := 3
			if samples == 1 {
				warmups = 0
			}
			var startBatches int64
			for i := -warmups; i < samples; i++ {
				if i == 0 && writes != nil {
					startBatches = writes.Load()
				}
				path := server.URL + "/admin/analytics?range=" + period + filter
				start := time.Now()
				req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, path, nil)
				if err != nil {
					t.Fatal(err)
				}
				req.SetBasicAuth(analyticsBenchUser, analyticsBenchPassword)
				res, err := client.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				body, err := io.ReadAll(res.Body)
				res.Body.Close()
				elapsed := time.Since(start)
				if err != nil || res.StatusCode != 200 || !strings.Contains(string(body), "Download CSV") || !strings.Contains(string(body), "ID 1</small>") {
					t.Fatalf("%s: HTTP %d, %d bytes, err=%v", path, res.StatusCode, len(body), err)
				}
				if i >= 0 {
					times = append(times, elapsed)
				}
			}
			if writes != nil {
				batches := writes.Load() - startBatches
				if batches == 0 {
					t.Fatalf("no concurrent commits during measured requests for %s%s", period, filter)
				}
				t.Logf("%s%s: %d batches committed during sampling", period, filter, batches)
			}
			slices.Sort(times)
			t.Logf("%s %s filtered=%t samples=%d p50=%s p95=%s", phase, period, filter != "", samples,
				times[(samples+1)/2-1], times[(95*samples+99)/100-1])
		}
	}
}

type analyticsVolumeCollector struct {
	*pgstore.Store
	cutoff time.Time
	stop   chan struct{}
}

func (s analyticsVolumeCollector) DeleteUsageBefore(ctx context.Context, _ time.Time) (int64, error) {
	deleted, err := s.Store.DeleteUsageBefore(ctx, s.cutoff)
	if deleted < 50_000 || err != nil {
		close(s.stop)
	}
	return deleted, err
}

func cleanupAnalyticsVolume(t *testing.T, store *pgstore.Store, cutoff time.Time) {
	t.Helper()
	for pass := 1; ; pass++ {
		ctx, cancel := context.WithTimeout(t.Context(), 125*time.Second)
		start := time.Now()
		stop := make(chan struct{})
		recorder := analytics.NewRecorder(analyticsVolumeCollector{Store: store, cutoff: cutoff, stop: stop}, 720*time.Hour, nil, analyticsDiscardLogger())
		select {
		case <-stop:
		case <-ctx.Done():
		}
		if err := recorder.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
		cancel()
		var remaining int64
		if err := store.AnalyticsPool().QueryRow(t.Context(), "SELECT count(*) FROM usage_requests WHERE occurred_at < $1::timestamptz", cutoff).Scan(&remaining); err != nil {
			t.Fatal(err)
		}
		t.Logf("cleanup pass %d = %s, expired remaining %d", pass, time.Since(start), remaining)
		if remaining == 0 {
			return
		}
		if pass == 10 {
			t.Fatalf("cleanup backlog remains after %d passes", pass)
		}
	}
}

func TestPostgresAnalyticsVolume(t *testing.T) {
	raw := os.Getenv("LLMGW_ANALYTICS_VOLUME_ROWS")
	if raw == "" {
		t.Skip("set LLMGW_ANALYTICS_VOLUME_ROWS to run the large analytics dataset")
	}
	size, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || size < 1000 {
		t.Fatal("LLMGW_ANALYTICS_VOLUME_ROWS must be an integer >= 1000")
	}
	dsn := emptyMigrationSchema(t)
	now := time.Now().UTC().Truncate(time.Hour)
	prepareAnalyticsVolume(t, dsn, now, size)
	start := time.Now()
	store := openAnalyticsVolume(t, dsn)
	t.Logf("startup migration = %s", time.Since(start))
	measureAnalyticsVolume(t, store, now, "before cleanup", 30, nil)
	if os.Getenv("LLMGW_ANALYTICS_VOLUME_BASELINE") != "" {
		return
	}
	var before, after int64
	if err := store.AnalyticsPool().QueryRow(t.Context(), "SELECT sum(request_count) FROM usage_daily").Scan(&before); err != nil || before != size {
		t.Fatalf("backfill count = %d, err=%v, want %d", before, err, size)
	}
	cleanupAnalyticsVolume(t, store, now.Add(-720*time.Hour))
	if err := store.AnalyticsPool().QueryRow(t.Context(), "SELECT sum(request_count) FROM usage_daily").Scan(&after); err != nil || after != before {
		t.Fatalf("count after cleanup = %d, err=%v, want %d", after, err, before)
	}
	measureAnalyticsVolume(t, store, now, "after cleanup", 30, nil)
	inserted := measureAnalyticsWriteLoad(t, store, now)
	if err := store.AnalyticsPool().QueryRow(t.Context(), "SELECT sum(request_count) FROM usage_daily").Scan(&after); err != nil || after != before+inserted {
		t.Fatalf("count after concurrent writes = %d, err=%v, want %d", after, err, before+inserted)
	}
	if os.Getenv("LLMGW_ANALYTICS_EXPLAIN") != "" {
		parsed, err := url.Parse(dsn)
		if err != nil {
			t.Fatal(err)
		}
		query := parsed.Query()
		query.Set("session_preload_libraries", "auto_explain")
		query.Set("auto_explain.log_min_duration", "0")
		query.Set("auto_explain.log_analyze", "on")
		query.Set("auto_explain.log_buffers", "on")
		parsed.RawQuery = query.Encode()
		measureAnalyticsVolume(t, openAnalyticsVolume(t, parsed.String()), now, "explain", 1, nil)
	}
}

// Keep writing until the final measurement. Wait for any in-flight batch
// before checking totals or returning the database to the test cleanup.
func measureAnalyticsWriteLoad(t *testing.T, store *pgstore.Store, now time.Time) (inserted int64) {
	t.Helper()
	const batchSize = 64
	var batches atomic.Int64
	var longest time.Duration
	stop := make(chan struct{})
	done := make(chan error, 1)
	defer func() {
		close(stop)
		if err := <-done; err != nil {
			t.Errorf("concurrent insert: %v", err)
		}
		t.Logf("%d write batches, slowest = %s", batches.Load(), longest)
		inserted = batches.Load() * batchSize
	}()
	go func() {
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()
		for batch := 0; ; batch++ {
			select {
			case <-stop:
				done <- nil
				return
			case <-ticker.C:
			}
			records := make([]analytics.RequestRecord, batchSize)
			for i := range records {
				records[i] = postgresAnalyticsRecord(fmt.Sprintf("measure-%d-%d", batch, i), now.Add(-time.Hour), 1, "Client 1", 1, "Model 1", nil, nil, nil)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			start := time.Now()
			err := store.InsertUsageBatch(ctx, records)
			longest = max(longest, time.Since(start))
			cancel()
			if err != nil {
				done <- err
				return
			}
			batches.Add(1)
		}
	}()
	measureAnalyticsVolume(t, store, now, "write load", 30, &batches)
	return
}
