package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"

	"github.com/golang-migrate/migrate/v4"
	"github.com/golang-migrate/migrate/v4/database"
	pgxmigrate "github.com/golang-migrate/migrate/v4/database/pgx/v5"
	"github.com/golang-migrate/migrate/v4/source/iofs"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
)

// SchemaVersion is checked against the embedded migration manifest in tests.
const SchemaVersion = 8

func checkServer(row pgx.Row) error {
	var version int
	if err := row.Scan(&version); err != nil {
		return errors.New("read PostgreSQL version")
	}
	if version < 160000 {
		return errors.New("PostgreSQL 16 or newer is required")
	}
	return nil
}

// verifySchema never initializes a migration driver (even WithInstance can
// create schema_migrations). Match the driver's current_schema(), so a table
// later in search_path cannot stand in for a missing migration history.
func verifySchema(ctx context.Context, pool *pgxpool.Pool) error {
	if err := checkServer(pool.QueryRow(ctx, "SELECT current_setting('server_version_num')::int")); err != nil {
		return err
	}
	var version, count int
	var dirty bool
	err := pool.QueryRow(ctx, `SELECT version, dirty, count(*) OVER () FROM schema_migrations
        WHERE tableoid = format('%I.schema_migrations', current_schema())::regclass LIMIT 1`).Scan(&version, &dirty, &count)
	if err != nil || count != 1 {
		return migrationError("expected exactly one readable PostgreSQL schema_migrations row", err)
	}
	return checkSchemaVersion(version, dirty)
}

func checkSchemaVersion(version int, dirty bool) error {
	if dirty {
		return fmt.Errorf("PostgreSQL schema version %d is dirty", version)
	}
	if version != SchemaVersion {
		return fmt.Errorf("PostgreSQL schema version %d, expected %d", version, SchemaVersion)
	}
	return nil
}

// Migrate runs the standalone command without any application pools or workers.
func Migrate(ctx context.Context, migrationURL string) error {
	return migrateDatabase(ctx, migrationURL, true)
}

func migrateDatabase(ctx context.Context, migrationURL string, standalone bool) error {
	if migrationURL == "" {
		return errors.New("missing PostgreSQL migration URL")
	}
	cfg, err := pgx.ParseConfig(migrationURL)
	if err != nil {
		return errors.New("invalid PostgreSQL migration URL")
	}
	db := stdlib.OpenDB(*cfg)
	defer db.Close()
	if err := db.PingContext(ctx); err != nil {
		return migrationError("connect to PostgreSQL migration endpoint", err)
	}
	if err := checkServer(db.QueryRowContext(ctx, "SHOW server_version_num")); err != nil {
		return err
	}
	// The driver reads just one row. Reject ambiguous histories before
	// Up can replace them, but leave dirty checks to Up under its lock.
	var exists bool
	if err := db.QueryRowContext(ctx, `SELECT to_regclass(format('%I.schema_migrations', current_schema())) IS NOT NULL`).Scan(&exists); err != nil {
		return migrationError("locate PostgreSQL schema_migrations", err)
	}
	if exists {
		var count int
		var cleanSeven bool
		if err := db.QueryRowContext(ctx, `SELECT count(*), count(*) FILTER (WHERE version=7 AND NOT dirty)=1
            FROM schema_migrations`).Scan(&count, &cleanSeven); err != nil {
			return migrationError("read PostgreSQL schema_migrations", err)
		}
		if count > 1 {
			return errors.New("multiple PostgreSQL schema_migrations rows")
		}
		// Check for an early Job before changing schema 7.
		// Operators must still stop all writers and prevent new registrations.
		if standalone && cleanSeven {
			var live bool
			if err := db.QueryRowContext(ctx, `SELECT EXISTS (SELECT FROM coordination_replicas
                WHERE heartbeat_expires_at > clock_timestamp())`).Scan(&live); err != nil {
				return migrationError("check schema 7 gateway registrations", err)
			}
			if live {
				return errors.New("schema 7 has live gateway registrations: drain and stop all gateways before migration")
			}
		}
	}
	return runMigrations(ctx, db)
}

// The driver waits for advisory locks independently of ctx. Never begin
// another migration after shutdown was requested. Once marked dirty, let
// that migration finish its SQL and clean version write during the grace period.
type migrationDriver struct {
	database.Driver
	ctx context.Context
}

func (d migrationDriver) SetVersion(version int, dirty bool) error {
	if dirty && d.ctx.Err() != nil {
		return d.ctx.Err()
	}
	return d.Driver.SetVersion(version, dirty)
}

// Before adding a migration, verify restart/rollback of supported older
// binaries: migrate.Up requires the current DB version in their embedded
// source, even for additive changes. See docs/coordination-compatibility.md.
func runMigrations(ctx context.Context, db *sql.DB) error {
	source, err := iofs.New(migrationFS, "migrations")
	if err != nil {
		return fmt.Errorf("open embedded migrations: %w", err)
	}
	driver, err := pgxmigrate.WithInstance(db, &pgxmigrate.Config{})
	if err != nil {
		return migrationError("initialize PostgreSQL migration driver", err)
	}
	if err := ctx.Err(); err != nil {
		_ = driver.Close()
		return err
	}
	m, err := migrate.NewWithInstance("iofs", source, "pgx5", migrationDriver{driver, ctx})
	if err != nil {
		_ = driver.Close()
		return errors.New("initialize PostgreSQL migrations")
	}
	defer m.Close()
	if err := m.Up(); err != nil && !errors.Is(err, migrate.ErrNoChange) {
		if errors.Is(err, fs.ErrNotExist) {
			return errors.New("apply PostgreSQL migrations: unknown migration version")
		}
		return migrationError("apply PostgreSQL migrations", err)
	}
	version, dirty, err := m.Version()
	if err != nil {
		return migrationError("read PostgreSQL migration result", err)
	}
	return checkSchemaVersion(int(version), dirty)
}

// Never log raw driver errors: they may include credentials, SQL or row data.
func migrationError(stage string, err error) error {
	var dirty migrate.ErrDirty
	switch {
	case errors.Is(err, context.Canceled):
		return fmt.Errorf("%s: %w", stage, context.Canceled)
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("%s: %w", stage, context.DeadlineExceeded)
	case errors.As(err, &dirty):
		return fmt.Errorf("%s: schema version %d is dirty", stage, dirty.Version)
	case errors.Is(err, migrate.ErrLockTimeout):
		return fmt.Errorf("%s: migration lock timeout", stage)
	}
	// golang-migrate returns both value and pointer errors without Unwrap.
	var value database.Error
	var pointer *database.Error
	switch {
	case errors.As(err, &value):
		err = value.OrigErr
	case errors.As(err, &pointer):
		err = pointer.OrigErr
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return fmt.Errorf("%s (SQLSTATE %s)", stage, pgErr.Code)
	}
	return errors.New(stage)
}
