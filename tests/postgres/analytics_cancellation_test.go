package postgres_test

import (
	"testing"

	"github.com/rislanov/vllm-priority-gateway/internal/store/contracttest"
	pgstore "github.com/rislanov/vllm-priority-gateway/internal/store/postgres"
)

func TestPostgresAnalyticsCancellation(t *testing.T) {
	s, err := pgstore.Open(t.Context(), pgstore.Options{DatabaseURL: emptyMigrationSchema(t), ConfigMaxConns: 1, AnalyticsMaxConns: 1, CoordinationMaxConns: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	contracttest.AnalyticsCancellation(t, s)
}
