package postgres_test

import (
	"context"
	"errors"
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4/database"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	pgstore "github.com/rislanov/vllm-priority-gateway/internal/store/postgres"
)

// Startup tests cannot use openTestStore: it applies migrations before returning.
// An isolated search_path starts empty even when other tests migrated the database.
func emptyMigrationSchema(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("LLMGW_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("LLMGW_POSTGRES_TEST_DSN is not set")
	}
	parsed, err := url.Parse(dsn)
	if err != nil {
		t.Fatal("parse PostgreSQL test URL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	schema := "migration_test_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	identifier := pgx.Identifier{schema}.Sanitize()
	if _, err := conn.Exec(ctx, "CREATE SCHEMA "+identifier); err != nil {
		_ = conn.Close(ctx)
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()
		defer conn.Close(cleanupCtx)
		if _, err := conn.Exec(cleanupCtx, "DROP SCHEMA "+identifier+" CASCADE"); err != nil {
			t.Errorf("drop migration test schema: %v", err)
		}
	})
	var relations int
	if err := conn.QueryRow(ctx, "SELECT count(*) FROM pg_class WHERE relnamespace=$1::regnamespace", schema).Scan(&relations); err != nil {
		t.Fatal(err)
	}
	if relations != 0 {
		t.Fatalf("startup schema contains %d relations before migrations", relations)
	}
	query := parsed.Query()
	query.Set("search_path", schema)
	parsed.RawQuery = query.Encode()
	return parsed.String()
}

func assertCurrentMigrationSchema(t *testing.T, ctx context.Context, store *pgstore.Store) {
	t.Helper()
	manifest, err := pgstore.MigrationManifest()
	if err != nil {
		t.Fatal(err)
	}
	var latest int64
	for _, name := range manifest {
		if !strings.HasSuffix(name, ".up.sql") {
			continue
		}
		version, err := strconv.ParseInt(strings.SplitN(strings.TrimPrefix(name, "migrations/"), "_", 2)[0], 10, 64)
		if err != nil {
			t.Fatalf("migration version in %q: %v", name, err)
		}
		if version > latest {
			latest = version
		}
	}
	var version int64
	var dirty bool
	if err := store.ConfigPool().QueryRow(ctx, "SELECT version, dirty FROM schema_migrations").Scan(&version, &dirty); err != nil {
		t.Fatal(err)
	}
	if latest == 0 || version != latest || dirty {
		t.Errorf("migration state = (%d, dirty=%t), want (%d, false)", version, dirty, latest)
	}
}

func TestPostgresFutureMigrationRefusesStartup(t *testing.T) {
	dsn := emptyMigrationSchema(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	options := pgstore.Options{
		DatabaseURL: dsn, MigrationURL: dsn,
		ConfigMaxConns: 2, AnalyticsMaxConns: 2, CoordinationMaxConns: 2,
	}
	store, err := pgstore.Open(ctx, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	assertCurrentMigrationSchema(t, ctx, store)
	var futureVersion int64
	if err := store.ConfigPool().QueryRow(ctx, "UPDATE schema_migrations SET version=version+1 RETURNING version").Scan(&futureVersion); err != nil {
		t.Fatal(err)
	}
	opened, err := pgstore.Open(ctx, options)
	if opened != nil {
		_ = opened.Close()
		t.Error("future migration state returned a usable store")
	}
	if err == nil {
		t.Error("schema newer than the binary allowed startup")
	}
	var version int64
	var dirty bool
	if err := store.ConfigPool().QueryRow(ctx, "SELECT version, dirty FROM schema_migrations").Scan(&version, &dirty); err != nil {
		t.Fatal(err)
	}
	if version != futureVersion || dirty {
		t.Errorf("refused startup changed future migration state to (%d, dirty=%t), want (%d, false)", version, dirty, futureVersion)
	}
}

func TestPostgresSplitMigrationAndVerification(t *testing.T) {
	dsn := emptyMigrationSchema(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	opts := pgstore.Options{
		DatabaseURL: dsn, MigrationURL: "invalid", VerifySchema: true,
		ConfigMaxConns: 2, AnalyticsMaxConns: 2, CoordinationMaxConns: 2,
	}
	refuse := func(want string) {
		t.Helper()
		store, err := pgstore.Open(ctx, opts)
		if store != nil {
			store.Close()
		}
		if store != nil || err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("verify expected %q, got %v", want, err)
		}
	}
	refuse("schema_migrations")
	var empty bool
	if err := conn.QueryRow(ctx, "SELECT to_regclass('schema_migrations') IS NULL").Scan(&empty); err != nil || !empty {
		t.Fatalf("verification initialized migration metadata: %v", err)
	}
	results := make(chan error, 2)
	for range 2 {
		go func() { results <- pgstore.Migrate(ctx, dsn) }()
	}
	for range 2 {
		if err := <-results; err != nil {
			t.Errorf("concurrent migrate: %v", err)
		}
	}
	if err := pgstore.Migrate(ctx, dsn); err != nil {
		t.Fatal(err)
	}
	store, err := pgstore.Open(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	assertCurrentMigrationSchema(t, ctx, store)
	store.Close()
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := conn.Exec(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec("UPDATE schema_migrations SET dirty=true")
	refuse("dirty")
	if err := pgstore.Migrate(ctx, dsn); err == nil || !strings.Contains(err.Error(), "dirty") {
		t.Fatalf("dirty migrate: %v", err)
	}
	exec("UPDATE schema_migrations SET dirty=false,version=$1", pgstore.SchemaVersion+1)
	refuse("expected")
	if err := pgstore.Migrate(ctx, dsn); err == nil || !strings.Contains(err.Error(), "unknown migration version") {
		t.Fatalf("expected future version refusal, got %v", err)
	}
	exec("UPDATE schema_migrations SET version=$1", pgstore.SchemaVersion-1)
	refuse("expected")
	exec("INSERT INTO schema_migrations VALUES ($1,false)", pgstore.SchemaVersion)
	refuse("exactly one")
	if err := pgstore.Migrate(ctx, dsn); err == nil {
		t.Fatal("migrated ambiguous history")
	}
	exec("DELETE FROM schema_migrations")
	refuse("exactly one")
}

// A stopping process must not start the analytics backfill if a competing
// migrator releases the lock while the process is in its termination grace.
func TestPostgresCanceledMigrationWaitLeavesSchemaClean(t *testing.T) {
	dsn := emptyMigrationSchema(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	var db, schema string
	if err := conn.QueryRow(ctx, "SELECT current_database(),current_schema()").Scan(&db, &schema); err != nil {
		t.Fatal(err)
	}
	lock, err := database.GenerateAdvisoryLockId(db, schema, "schema_migrations")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `CREATE TABLE schema_migrations(version bigint PRIMARY KEY, dirty boolean NOT NULL);
        INSERT INTO schema_migrations VALUES (7, false);
        CREATE TABLE coordination_replicas(heartbeat_expires_at timestamptz)`); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, "SELECT pg_advisory_lock($1::text::bigint)", lock); err != nil {
		t.Fatal(err)
	}
	migrationCtx, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() { done <- pgstore.Migrate(migrationCtx, dsn) }()
	for {
		var waiting bool
		if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT FROM pg_locks
            WHERE locktype='advisory' AND NOT granted AND pg_backend_pid()=ANY(pg_blocking_pids(pid)))`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("migration exited before waiting: %v", err)
		case <-time.After(10 * time.Millisecond):
		}
	}
	stop()
	if _, err := conn.Exec(ctx, "SELECT pg_advisory_unlock_all()"); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled migration: %v", err)
	}
	var clean bool
	if err := conn.QueryRow(ctx, "SELECT version=7 AND NOT dirty FROM schema_migrations").Scan(&clean); err != nil || !clean {
		t.Fatalf("canceled migration changed schema: %v", err)
	}
}

func TestPostgresTransactionPoolerVerifySchema(t *testing.T) {
	pooler := os.Getenv("LLMGW_POSTGRES_POOLER_TEST_DSN")
	if pooler == "" {
		t.Skip("LLMGW_POSTGRES_POOLER_TEST_DSN is not set")
	}
	direct := os.Getenv("LLMGW_POSTGRES_TEST_DSN")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := pgstore.Migrate(ctx, direct); err != nil {
		t.Fatal(err)
	}
	store, err := pgstore.Open(ctx, pgstore.Options{
		DatabaseURL: pooler, ListenURL: direct, VerifySchema: true,
		ConfigMaxConns: 2, AnalyticsMaxConns: 2, CoordinationMaxConns: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	assertCurrentMigrationSchema(t, ctx, store)
}
