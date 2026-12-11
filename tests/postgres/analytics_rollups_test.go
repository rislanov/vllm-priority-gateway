package postgres_test

import (
	"net/url"
	"os"
	"path/filepath"
	"testing"

	"github.com/jackc/pgx/v5"
	pgstore "github.com/rislanov/vllm-priority-gateway/internal/store/postgres"
)

func TestPostgresAnalyticsMigration(t *testing.T) {
	dsn := emptyMigrationSchema(t)
	ctx := t.Context()
	connection, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	options := connection.Query()
	options.Set("timezone", "Pacific/Auckland")
	connection.RawQuery = options.Encode()
	dsn = connection.String()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	manifest, err := pgstore.MigrationManifest()
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range manifest {
		if filepath.Ext(path) != ".sql" || path[len(path)-7:] != ".up.sql" || path >= "migrations/000008" {
			continue
		}
		sql, err := os.ReadFile(filepath.Join("../../internal/store/postgres", path))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := conn.Exec(ctx, string(sql)); err != nil {
			t.Fatal(err)
		}
	}
	_, err = conn.Exec(ctx, `
		CREATE TABLE schema_migrations (version bigint PRIMARY KEY, dirty boolean NOT NULL);
		INSERT INTO schema_migrations VALUES (7, false);
		INSERT INTO usage_requests (occurred_at, request_id, client_id, client_name, model_pool_id, model_name,
			backend_name, http_status, duration_ms, retry_count, disconnected, usage_available,
			input_tokens, output_tokens, cache_read_tokens)
		VALUES ('2026-08-03 23:59:00Z','a',1,'Before',2,'Model', '',200,1,0,false,true,10,2,4),
		       ('2026-08-03 23:59:00Z','b',1,'Latest',2,'Model', '',200,1,0,false,true,20,3,NULL),
		       ('2026-08-03 23:59:00Z','c',1,'Latest',2,'Model', '',200,1,0,false,false,NULL,NULL,NULL),
		       ('2026-10-01 23:59:00Z','d',9,'Other',2,'Model', '',200,1,0,false,false,NULL,NULL,NULL),
		       ('2026-10-31 23:59:00Z','e',9,'Other',2,'Model', '',200,1,0,false,false,NULL,NULL,NULL);
		CREATE TABLE original_usage AS TABLE usage_requests;
	`)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		store, err := pgstore.Open(ctx, pgstore.Options{DatabaseURL: dsn, ConfigMaxConns: 2, AnalyticsMaxConns: 2, CoordinationMaxConns: 2})
		if err != nil {
			t.Fatal(err)
		}
		assertCurrentMigrationSchema(t, ctx, store)
		if err := store.Close(); err != nil {
			t.Fatal(err)
		}
		var changed, count int
		if err := conn.QueryRow(ctx, `SELECT
			(SELECT count(*) FROM ((TABLE original_usage EXCEPT TABLE usage_requests)
			UNION ALL (TABLE usage_requests EXCEPT TABLE original_usage)) AS changed),
			(SELECT count(*) FROM usage_daily)`).Scan(&changed, &count); err != nil || changed != 0 || count != 4 {
			t.Fatalf("changed details = %d, daily groups = %d, error = %v", changed, count, err)
		}
		var requests, input, output, cached, known int64
		var name string
		err = conn.QueryRow(ctx, `SELECT request_count,input_tokens,output_tokens,cache_read_tokens,cache_known_input_tokens,last_client_name
			FROM usage_daily WHERE day_utc = '2026-08-03' AND client_id = 1 AND model_pool_id = 2 AND usage_available`).
			Scan(&requests, &input, &output, &cached, &known, &name)
		if err != nil || requests != 2 || input != 30 || output != 5 || cached != 4 || known != 10 || name != "Latest" {
			t.Fatalf("daily group = %d %d %d %d %d %q, error = %v", requests, input, output, cached, known, name, err)
		}
	}
	down, err := os.ReadFile("../../internal/store/postgres/migrations/000008_analytics_rollups.down.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, string(down)); err != nil {
		t.Fatal(err)
	}
	var details int
	var dailyExists bool
	if err := conn.QueryRow(ctx, "SELECT count(*), to_regclass('usage_daily') IS NOT NULL FROM usage_requests").Scan(&details, &dailyExists); err != nil || details != 5 || dailyExists {
		t.Fatalf("down migration left %d details, daily exists = %t, error = %v", details, dailyExists, err)
	}
}
