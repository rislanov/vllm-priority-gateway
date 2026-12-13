package store

import (
	"testing"

	"github.com/rislanov/vllm-priority-gateway/internal/store/contracttest"
)

func TestSQLiteAnalyticsCancellation(t *testing.T) {
	db := openUsageSnapshotTestDB(t)
	db.db.SetMaxOpenConns(1)
	contracttest.AnalyticsCancellation(t, db)
}
