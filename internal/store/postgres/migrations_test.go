package postgres

import (
	"reflect"
	"testing"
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
	if !reflect.DeepEqual(manifest, want) {
		t.Fatalf("MigrationManifest() = %v, want %v", manifest, want)
	}
}
