package postgres_test

import (
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/rislanov/vllm-priority-gateway/internal/analytics"
)

func TestPostgresAnalyticsRollupsMatchLedger(t *testing.T) {
	store := openTestStore(t, os.Getenv("LLMGW_POSTGRES_TEST_DSN"))
	ctx := t.Context()
	end := time.Date(2026, 11, 5, 15, 13, 7, 123456000, time.UTC)
	widths := []time.Duration{time.Hour, 24 * time.Hour, 7 * 24 * time.Hour, 30 * 24 * time.Hour, 90 * 24 * time.Hour}
	boundaries := []time.Time{end, end.Truncate(24 * time.Hour)}
	for _, width := range widths {
		boundaries = append(boundaries, end.Add(-width))
	}
	var records []analytics.RequestRecord
	input, output, cache, zero := int64(10), int64(2), int64(4), int64(0)
	for i, at := range boundaries {
		cacheRead := &cache
		if i == 2 {
			cacheRead = &zero
		}
		records = append(records,
			postgresAnalyticsRecord(fmt.Sprintf("%d-a", i), at.Add(-time.Microsecond), 1, "Client", 2, "Model", &input, &output, nil),
			postgresAnalyticsRecord(fmt.Sprintf("%d-b", i), at, 1, "Client", 2, "Model", &input, &output, cacheRead),
			postgresAnalyticsRecord(fmt.Sprintf("%d-c", i), at.Add(time.Microsecond), 1, "Client", 3, "Other", nil, nil, nil),
			postgresAnalyticsRecord(fmt.Sprintf("%d-d", i), at.Add(2*time.Microsecond), 4, "Other", 2, "Model", nil, nil, nil))
	}
	if err := store.InsertUsageBatch(ctx, records); err != nil {
		t.Fatal(err)
	}
	client, model, metered, unmetered := int64(1), int64(2), true, false
	filters := []analytics.Filter{
		{}, {ClientID: &client}, {ModelPoolID: &model}, {UsageAvailable: &metered},
		{UsageAvailable: &unmetered}, {ClientID: &client, ModelPoolID: &model, UsageAvailable: &metered},
	}
	for _, width := range widths {
		for i, filter := range filters {
			t.Run(fmt.Sprintf("%s/filter-%d", width, i), func(t *testing.T) {
				filter.From, filter.To = end.Add(-width), end
				var count, measured, tokens, generated, cached, cacheKnownInput int64
				bucketWidth, origin := 5*time.Minute, filter.From
				switch {
				case width > 7*24*time.Hour:
					bucketWidth, origin = 24*time.Hour, filter.From.Truncate(24*time.Hour)
				case width > 24*time.Hour:
					bucketWidth = time.Hour
				}
				type bucketTotals struct{ requests, input, output int64 }
				buckets := make(map[time.Time]bucketTotals)
				for _, r := range records {
					if r.OccurredAt.Before(filter.From) || !r.OccurredAt.Before(filter.To) ||
						(filter.ClientID != nil && r.ClientID != *filter.ClientID) ||
						(filter.ModelPoolID != nil && r.ModelPoolID != *filter.ModelPoolID) ||
						(filter.UsageAvailable != nil && r.UsageAvailable != *filter.UsageAvailable) {
						continue
					}
					count++
					start := origin.Add(r.OccurredAt.Sub(origin).Truncate(bucketWidth))
					if start.Before(filter.From) {
						start = filter.From
					}
					bucket := buckets[start]
					bucket.requests++
					if r.UsageAvailable {
						measured++
						tokens += *r.InputTokens
						generated += *r.OutputTokens
						bucket.input += *r.InputTokens
						bucket.output += *r.OutputTokens
					}
					buckets[start] = bucket
					if r.CacheReadTokens != nil {
						cached += *r.CacheReadTokens
						cacheKnownInput += *r.InputTokens
					}
				}
				got, page, err := store.AnalyticsDashboard(ctx, filter, 100, 0)
				if err != nil {
					t.Fatal(err)
				}
				s := got.Summary
				if s.RequestCount != count || s.MeteredRequestCount != measured || s.InputTokens != tokens || s.OutputTokens != generated || page.Total != count {
					t.Fatalf("summary=%+v details=%d, want count=%d metered=%d input=%d output=%d", s, page.Total, count, measured, tokens, generated)
				}
				if (cacheKnownInput == 0 && s.CacheReadTokens != nil) || (cacheKnownInput > 0 && (s.CacheReadTokens == nil || *s.CacheReadTokens != cached)) {
					t.Fatalf("cache=%v, want %d reported tokens or nil for unknown", s.CacheReadTokens, cached)
				}
				if cacheKnownInput > 0 && (s.CacheHitRatio == nil || *s.CacheHitRatio != float64(cached)/float64(cacheKnownInput) ||
					s.UncachedInputTokens == nil || *s.UncachedInputTokens != cacheKnownInput-cached) {
					t.Fatalf("cache totals use the wrong input subset: %+v, want cached=%d known=%d", s, cached, cacheKnownInput)
				}
				var series, breakdown int64
				at := origin
				for _, point := range got.Series {
					wantStart := at
					if wantStart.Before(filter.From) {
						wantStart = filter.From
					}
					want := buckets[wantStart]
					if !point.BucketStart.Equal(wantStart) || point.RequestCount != want.requests ||
						point.InputTokens != want.input || point.OutputTokens != want.output {
						t.Fatalf("point=%+v, want start=%v totals=%+v", point, wantStart, want)
					}
					series += point.RequestCount
					at = at.Add(bucketWidth)
				}
				if count != 0 && at.Before(filter.To) {
					t.Fatalf("chart ended at %v before range end %v", at, filter.To)
				}
				for _, row := range got.Breakdown {
					breakdown += row.RequestCount
				}
				if series != count || breakdown != count {
					t.Fatalf("series=%d and breakdown=%d, want %d requests", series, breakdown, count)
				}
			})
		}
	}
}
