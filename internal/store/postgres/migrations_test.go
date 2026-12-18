package postgres

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/golang-migrate/migrate/v4/database"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestEmbeddedMigrationManifestHasContiguousUpDownPairs(t *testing.T) {
	manifest, err := MigrationManifest()
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"migrations/000001_configuration.up.sql",
		"migrations/000001_configuration.down.sql",
		"migrations/000002_analytics.up.sql",
		"migrations/000002_analytics.down.sql",
		"migrations/000003_coordination.up.sql",
		"migrations/000003_coordination.down.sql",
		"migrations/000004_admission_decision_scope.up.sql",
		"migrations/000004_admission_decision_scope.down.sql",
		"migrations/000005_priority_capacity_reserve.up.sql",
		"migrations/000005_priority_capacity_reserve.down.sql",
		"migrations/000006_tokenization.up.sql",
		"migrations/000006_tokenization.down.sql",
		"migrations/000007_request_size_admission.up.sql",
		"migrations/000007_request_size_admission.down.sql",
		"migrations/000008_analytics_rollups.up.sql",
		"migrations/000008_analytics_rollups.down.sql",
	}
	if len(manifest) != 2*SchemaVersion {
		t.Fatalf("schema version %d does not match embedded migrations", SchemaVersion)
	}
	if !reflect.DeepEqual(manifest, want) {
		t.Fatalf("MigrationManifest() = %v, want %v", manifest, want)
	}
}

func TestMigrationDiagnosticsRedactSQLAndDriverDetails(t *testing.T) {
	for _, cause := range []error{context.Canceled, context.DeadlineExceeded} {
		if !errors.Is(migrationError("migrate", cause), cause) {
			t.Errorf("lost %v", cause)
		}
	}
	cause := &pgconn.PgError{Code: "55P03", Message: "secret"}
	wrapped := database.Error{OrigErr: cause, Query: []byte("secret")}
	for _, err := range []error{cause, wrapped, &wrapped} {
		if got := migrationError("migrate", err).Error(); got != "migrate (SQLSTATE 55P03)" {
			t.Errorf("unexpected migration diagnostic %q", got)
		}
	}
}

type versionRecorder struct {
	database.Driver
	writes []bool
}

func (r *versionRecorder) SetVersion(_ int, dirty bool) error {
	r.writes = append(r.writes, dirty)
	return nil
}

func TestShutdownFinishesStartedMigrationButDoesNotMarkNextDirty(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	recorder := &versionRecorder{}
	driver := migrationDriver{Driver: recorder, ctx: ctx}
	if err := driver.SetVersion(7, true); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := driver.SetVersion(7, false); err != nil {
		t.Fatal(err)
	}
	if err := driver.SetVersion(8, true); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation, got %v", err)
	}
	if !reflect.DeepEqual(recorder.writes, []bool{true, false}) {
		t.Fatalf("dirty writes: %v", recorder.writes)
	}
}
