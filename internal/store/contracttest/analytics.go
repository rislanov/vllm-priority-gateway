// Package contracttest checks behavior shared by the SQLite and PostgreSQL stores.
package contracttest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/rislanov/vllm-priority-gateway/internal/analytics"
)

// AnalyticsCancellation exercises a single-connection pool. Keep a CSV row
// callback stalled while other readers time out waiting for a connection.
func AnalyticsCancellation(t *testing.T, db interface {
	analytics.QueryStore
	analytics.RecordStore
}) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	at := time.Now().UTC().Truncate(time.Second)
	filter := analytics.Filter{From: at.Add(-time.Minute), To: at.Add(time.Minute)}
	write := func(id string) {
		t.Helper()
		if err := db.InsertUsageBatch(ctx, []analytics.RequestRecord{{RequestID: id, OccurredAt: at, ClientID: 1, ClientName: "client", ModelPoolID: 2, ModelName: "model", BackendName: "backend", HTTPStatus: 200}}); err != nil {
			t.Fatal(err)
		}
	}
	write("seed")
	export, stop := context.WithCancel(ctx)
	defer stop()
	entered := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- db.StreamUsageRequests(export, filter, func(analytics.RequestRecord) error {
			close(entered)
			<-export.Done()
			return export.Err()
		})
	}()
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("export finished before yielding a record: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	for _, tc := range []struct {
		name string
		read func(context.Context) error
	}{
		{"summary", func(ctx context.Context) error { _, err := db.Analytics(ctx, filter); return err }},
		{"page", func(ctx context.Context) error { _, err := db.UsageRequests(ctx, filter, 10, 0); return err }},
		{"dashboard", func(ctx context.Context) error { _, _, err := db.AnalyticsDashboard(ctx, filter, 10, 0); return err }},
		{"csv", func(ctx context.Context) error {
			return db.StreamUsageRequests(ctx, filter, func(analytics.RequestRecord) error { return nil })
		}},
	} {
		wait, release := context.WithTimeout(ctx, 50*time.Millisecond)
		err := tc.read(wait)
		release()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("%s waiting for export: got %v, want deadline exceeded", tc.name, err)
		}
	}
	stop()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("export cancellation: %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	write("after-cancellation")
	dataset, page, err := db.AnalyticsDashboard(ctx, filter, 10, 0)
	if err != nil || dataset.Summary.RequestCount != 2 || page.Total != 2 {
		t.Fatalf("after recovery: summary=%d page=%d err=%v", dataset.Summary.RequestCount, page.Total, err)
	}
}
