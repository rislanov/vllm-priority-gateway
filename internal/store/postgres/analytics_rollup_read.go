package postgres

import (
	"cmp"
	"context"
	"slices"
	"strings"
	"time"

	"github.com/rislanov/vllm-priority-gateway/internal/analytics"
)

const usageDay = 24 * time.Hour

func analyticsArchiveFrom(ctx context.Context, q pgQuerier, configured *time.Time) (*time.Time, error) {
	var removed *time.Time
	err := q.QueryRow(ctx, "SELECT (SELECT details_from FROM usage_detail_retention WHERE singleton)").Scan(&removed)
	if err != nil {
		return nil, err
	}
	if removed != nil && (configured == nil || removed.After(*configured)) {
		utc := removed.UTC()
		return &utc, nil
	}
	return configured, nil
}

func detailFilter(f analytics.Filter) analytics.Filter {
	if f.DetailsFrom != nil && f.From.Before(*f.DetailsFrom) {
		f.From = *f.DetailsFrom
	}
	return f
}

func dayStart(t time.Time) time.Time {
	return t.UTC().Truncate(usageDay)
}

func followingDay(t time.Time) time.Time {
	start := dayStart(t)
	if start.Equal(t) {
		return start
	}
	return start.Add(usageDay)
}

// usageWindows returns disjoint, nonempty ranges. Whole UTC days come from rollups.
func usageWindows(f analytics.Filter, query func(analytics.Filter, bool) error) error {
	if !f.From.Before(f.To) {
		return nil
	}
	firstDay, lastDay := followingDay(f.From), dayStart(f.To)
	if !firstDay.After(lastDay) {
		if f.From.Before(firstDay) {
			head := f
			head.To = firstDay
			if err := query(head, false); err != nil {
				return err
			}
		}
		if firstDay.Before(lastDay) {
			days := f
			days.From, days.To = firstDay, lastDay
			if err := query(days, true); err != nil {
				return err
			}
		}
		f.From = lastDay
	}
	if f.From.Before(f.To) {
		return query(f, false)
	}
	return nil
}

func usageDaysPredicate(f analytics.Filter) (string, []any) {
	predicate, args := usagePredicate(f)
	return strings.Replace(predicate, usageTimePredicate,
		"day_utc >= ($1::timestamptz AT TIME ZONE 'UTC')::date AND day_utc < ($2::timestamptz AT TIME ZONE 'UTC')::date", 1), args
}

func countAvailableDetails(ctx context.Context, q pgQuerier, f analytics.Filter) (int64, error) {
	var total int64
	err := usageWindows(f, func(window analytics.Filter, daily bool) error {
		predicate, args := usagePredicate(window)
		sql := "SELECT count(*) FROM usage_requests WHERE " + predicate
		if daily {
			predicate, args = usageDaysPredicate(window)
			sql = "SELECT coalesce(sum(request_count), 0) FROM usage_daily WHERE " + predicate
		}
		var count int64
		err := q.QueryRow(ctx, sql, args...).Scan(&count)
		total += count
		return err
	})
	return total, err
}

type usagePair struct {
	client, model int64
}

type usageTotals struct {
	count, metered, input, output int64
	cacheRead, cacheInput         int64
	cacheKnown                    bool
}

func (t *usageTotals) add(other usageTotals) {
	t.count += other.count
	t.metered += other.metered
	t.input += other.input
	t.output += other.output
	t.cacheRead += other.cacheRead
	t.cacheInput += other.cacheInput
	t.cacheKnown = t.cacheKnown || other.cacheKnown
}

func (t usageTotals) cache() (read, uncached *int64, hitRatio *float64) {
	if t.cacheKnown {
		read = ptr(t.cacheRead)
		uncached = ptr(t.cacheInput - t.cacheRead)
		if t.cacheInput > 0 {
			hitRatio = ptr(ratio(t.cacheRead, t.cacheInput))
		}
	}
	return
}

type usageGroup struct {
	pair                  usagePair
	day, lastAt           time.Time
	lastID                int64
	clientName, modelName string
	totals                usageTotals
}

func (g *usageGroup) add(other usageGroup) {
	g.totals.add(other.totals)
	if other.lastAt.After(g.lastAt) || (other.lastAt.Equal(g.lastAt) && other.lastID > g.lastID) || g.lastID == 0 {
		g.lastAt, g.lastID = other.lastAt, other.lastID
		g.clientName, g.modelName = other.clientName, other.modelName
	}
}

func queryUsageGroups(ctx context.Context, q pgQuerier, f analytics.Filter, daily bool, consume func(usageGroup)) error {
	predicate, args := usagePredicate(f)
	sql := `WITH grouped AS (
		SELECT (occurred_at AT TIME ZONE 'UTC')::date AS day_utc, client_id, model_pool_id, usage_available,
			count(*) AS request_count, coalesce(sum(input_tokens), 0) AS input_tokens,
			coalesce(sum(output_tokens), 0) AS output_tokens, sum(cache_read_tokens) AS cache_read_tokens,
			sum(input_tokens) FILTER (WHERE cache_read_tokens IS NOT NULL) AS cache_known_input_tokens,
			(array_agg(id ORDER BY occurred_at DESC, id DESC))[1] AS last_id
		FROM usage_requests WHERE ` + predicate + ` GROUP BY 1, 2, 3, 4
	)
	SELECT g.day_utc, g.client_id, g.model_pool_id, g.usage_available,
		g.request_count, g.input_tokens, g.output_tokens, g.cache_read_tokens, g.cache_known_input_tokens,
		r.occurred_at, r.id, r.client_name, r.model_name
	FROM grouped g JOIN usage_requests r ON r.id = g.last_id`
	if daily {
		predicate, args = usageDaysPredicate(f)
		sql = `SELECT day_utc, client_id, model_pool_id, usage_available,
			request_count, input_tokens, output_tokens, cache_read_tokens, cache_known_input_tokens,
			last_occurred_at, last_id, last_client_name, last_model_name
			FROM usage_daily WHERE ` + predicate
	}
	rows, err := q.Query(ctx, sql, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var g usageGroup
		var available bool
		var cached, knownInput *int64
		if err := rows.Scan(&g.day, &g.pair.client, &g.pair.model, &available, &g.totals.count, &g.totals.input, &g.totals.output,
			&cached, &knownInput, &g.lastAt, &g.lastID, &g.clientName, &g.modelName); err != nil {
			return err
		}
		if available {
			g.totals.metered = g.totals.count
		}
		if cached != nil {
			g.totals.cacheKnown, g.totals.cacheRead = true, *cached
		}
		if knownInput != nil {
			g.totals.cacheInput = *knownInput
		}
		consume(g)
	}
	return rows.Err()
}

func analyticsDataset(ctx context.Context, q pgQuerier, f analytics.Filter, archiveFrom *time.Time) (analytics.Dataset, error) {
	out := analytics.Dataset{
		Series: []analytics.SeriesPoint{}, Breakdown: []analytics.BreakdownRow{}, Clients: []analytics.Dimension{}, Models: []analytics.Dimension{},
		DetailsFrom: f.DetailsFrom, DetailsCompleteFrom: archiveFrom,
		DetailsClipped: f.DetailsFrom != nil && f.From.Before(*f.DetailsFrom),
	}
	if !f.From.Before(f.To) {
		return out, nil
	}
	out.DetailsPartial = archiveFrom != nil && f.From.Before(*archiveFrom)
	if out.DetailsPartial {
		f.From = dayStart(f.From)
		if dayStart(f.To).Before(*archiveFrom) {
			f.To = followingDay(f.To)
		}
		out.EffectiveFrom, out.EffectiveTo = &f.From, &f.To
		// The PostgreSQL microsecond ceiling can round the largest RFC3339
		// timestamp into year 10000. The largest representable endpoint
		// still selects the same rows on the wire.
		if f.To.Year() == 10000 {
			out.EffectiveTo = ptr(time.Date(9999, 12, 31, 23, 59, 59, 999_999_999, time.UTC))
		}
	}

	var totals usageTotals
	pairs := make(map[usagePair]usageGroup)
	buckets := make(map[int64]usageTotals)
	fine := !out.DetailsPartial && f.To.Sub(f.From) <= 7*usageDay
	origin := dayStart(f.From)
	dayCount := ceilDividePositive(f.To.UnixMicro()-origin.UnixMicro(), usageDay.Microseconds())
	width := ceilDividePositive(dayCount, 366)
	err := usageWindows(f, func(window analytics.Filter, daily bool) error {
		return queryUsageGroups(ctx, q, window, daily, func(group usageGroup) {
			totals.add(group.totals)
			pair := pairs[group.pair]
			pair.add(group)
			pairs[group.pair] = pair
			if !fine {
				index := (group.day.UnixMicro() - origin.UnixMicro()) / usageDay.Microseconds() / width
				bucket := buckets[index]
				bucket.add(group.totals)
				buckets[index] = bucket
			}
		})
	})
	if err != nil {
		return out, err
	}
	out.Summary = analytics.Summary{
		RequestCount: totals.count, MeteredRequestCount: totals.metered, UsageCoverage: ratio(totals.metered, totals.count),
		InputTokens: totals.input, OutputTokens: totals.output,
	}
	out.Summary.CacheReadTokens, out.Summary.UncachedInputTokens, out.Summary.CacheHitRatio = totals.cache()
	for key, group := range pairs {
		row := analytics.BreakdownRow{
			ClientID: key.client, ModelPoolID: key.model, ClientName: group.clientName, ModelName: group.modelName,
			RequestCount: group.totals.count, MeteredRequestCount: group.totals.metered, InputTokens: group.totals.input, OutputTokens: group.totals.output,
		}
		row.CacheReadTokens, row.UncachedInputTokens, row.CacheHitRatio = group.totals.cache()
		out.Breakdown = append(out.Breakdown, row)
	}
	slices.SortFunc(out.Breakdown, func(a, b analytics.BreakdownRow) int {
		if c := cmp.Compare(a.ClientID, b.ClientID); c != 0 {
			return c
		}
		return cmp.Compare(a.ModelPoolID, b.ModelPoolID)
	})
	if fine && totals.count > 0 {
		predicate, args := usagePredicate(f)
		out.Series, err = queryAnalyticsSeries(ctx, q, f, predicate, args)
		if err != nil {
			return out, err
		}
	}
	if !fine && len(buckets) > 0 {
		for index := int64(0); index*width < dayCount; index++ {
			at := origin.AddDate(0, 0, int(index*width))
			if at.Before(f.From) {
				at = f.From
			}
			bucket := buckets[index]
			read, _, hit := bucket.cache()
			out.Series = append(out.Series, analytics.SeriesPoint{
				BucketStart: at, RequestCount: bucket.count, InputTokens: bucket.input, OutputTokens: bucket.output,
				CacheReadTokens: read, CacheHitRatio: hit,
			})
		}
	}
	out.Clients, err = queryDimensions(ctx, q, "SELECT client_id, name FROM usage_clients ORDER BY client_id")
	if err == nil {
		out.Models, err = queryDimensions(ctx, q, "SELECT model_pool_id, name FROM usage_models ORDER BY model_pool_id")
	}
	return out, err
}
