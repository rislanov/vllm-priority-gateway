package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/rislanov/vllm-priority-gateway/internal/analytics"
)

const pgUsageColumns = "id,occurred_at,request_id,parent_request_id,client_id,client_name,model_pool_id,model_name,backend_name,http_status,duration_ms,ttft_ms,retry_count,disconnected,usage_available,input_tokens,output_tokens,cache_read_tokens"

func (s *Store) InsertUsageBatch(ctx context.Context, records []analytics.RequestRecord) error {
	if len(records) == 0 {
		return nil
	}
	tx, err := s.analytics.Begin(ctx)
	if err != nil {
		return errors.New("begin PostgreSQL analytics batch")
	}
	defer tx.Rollback(ctx)
	batch := &pgx.Batch{}
	for _, r := range records {
		batch.Queue(`INSERT INTO usage_requests(occurred_at,request_id,parent_request_id,client_id,client_name,model_pool_id,model_name,backend_name,http_status,duration_ms,ttft_ms,retry_count,disconnected,usage_available,input_tokens,output_tokens,cache_read_tokens) VALUES($1::timestamptz,$2::text,$3::text,$4::bigint,$5::text,$6::bigint,$7::text,$8::text,$9::integer,$10::bigint,$11::bigint,$12::integer,$13::boolean,$14::boolean,$15::bigint,$16::bigint,$17::bigint) ON CONFLICT(request_id) DO NOTHING RETURNING id`, r.OccurredAt.UTC(), r.RequestID, r.ParentRequestID, r.ClientID, r.ClientName, r.ModelPoolID, r.ModelName, r.BackendName, r.HTTPStatus, r.DurationMS, r.TTFTMS, r.RetryCount, r.Disconnected, r.UsageAvailable, r.InputTokens, r.OutputTokens, r.CacheReadTokens)
	}
	results := tx.SendBatch(ctx, batch)
	inserted := make([]int64, 0, len(records))
	for range records {
		var id int64
		err := results.QueryRow().Scan(&id)
		if errors.Is(err, pgx.ErrNoRows) {
			continue
		}
		if err != nil {
			_ = results.Close()
			return fmt.Errorf("insert PostgreSQL usage request: %w", err)
		}
		inserted = append(inserted, id)
	}
	if err := results.Close(); err != nil {
		return fmt.Errorf("finish PostgreSQL usage batch: %w", err)
	}
	if len(inserted) > 0 {
		if err := updateUsageRollups(ctx, tx, inserted); err != nil {
			return err
		}
	}
	if err = tx.Commit(ctx); err != nil {
		return errors.New("commit PostgreSQL analytics batch")
	}
	return nil
}

func (*Store) UsageRetentionPolicy() analytics.RetentionPolicy {
	return analytics.RetentionPolicy{
		BatchSize: 50_000,
		Budget:    2 * time.Minute,
		Pause:     100 * time.Millisecond,
	}
}

func (s *Store) DeleteUsageBefore(ctx context.Context, cutoff time.Time) (int64, error) {
	// A single batch shares the analytics pool with the five-second writer.
	// Bound other waits (e.g. the retention row) even when the pass has
	// minutes left. Locked request rows are eligible again on the next pass.
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var deleted int64
	err := s.analytics.QueryRow(ctx, `WITH removed AS (
		DELETE FROM usage_requests WHERE id IN (
			SELECT id FROM usage_requests WHERE occurred_at < $1::timestamptz
			ORDER BY occurred_at, id LIMIT $2::bigint FOR UPDATE SKIP LOCKED
		)
		RETURNING occurred_at
	), horizon AS (
		INSERT INTO usage_detail_retention
		SELECT true, max(occurred_at) + interval '1 microsecond' FROM removed HAVING count(*) > 0
		ON CONFLICT (singleton) DO UPDATE SET details_from = greatest(usage_detail_retention.details_from, excluded.details_from)
	)
	SELECT count(*) FROM removed`, postgresTimestampCeiling(cutoff), s.UsageRetentionPolicy().BatchSize).Scan(&deleted)
	if err != nil {
		return 0, errors.New("delete PostgreSQL usage retention batch")
	}
	return deleted, nil
}

type pgQuerier interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
	QueryRow(context.Context, string, ...any) pgx.Row
}

const usageTimePredicate = "occurred_at >= $1::timestamptz AND occurred_at < $2::timestamptz"

func usagePredicate(f analytics.Filter) (string, []any) {
	parts := []string{usageTimePredicate}
	args := []any{f.From.UTC(), f.To.UTC()}
	if f.ClientID != nil {
		args = append(args, *f.ClientID)
		parts = append(parts, fmt.Sprintf("client_id=$%d::bigint", len(args)))
	}
	if f.ModelPoolID != nil {
		args = append(args, *f.ModelPoolID)
		parts = append(parts, fmt.Sprintf("model_pool_id=$%d::bigint", len(args)))
	}
	if f.UsageAvailable != nil {
		args = append(args, *f.UsageAvailable)
		parts = append(parts, fmt.Sprintf("usage_available=$%d::boolean", len(args)))
	}
	return strings.Join(parts, " AND "), args
}
func queryRecords(ctx context.Context, q pgQuerier, f analytics.Filter, order string, limit, offset int) ([]analytics.RequestRecord, error) {
	if !f.From.Before(f.To) {
		return []analytics.RequestRecord{}, nil
	}
	pred, args := usagePredicate(f)
	sqlText := "SELECT " + pgUsageColumns + " FROM usage_requests WHERE " + pred + " ORDER BY occurred_at " + order + ",id " + order
	if limit > 0 {
		args = append(args, limit, offset)
		sqlText += fmt.Sprintf(" LIMIT $%d::integer OFFSET $%d::integer", len(args)-1, len(args))
	}
	rows, err := q.Query(ctx, sqlText, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return pgx.CollectRows(rows, scanPGUsage)
}
func scanPGUsage(r pgx.CollectableRow) (v analytics.RequestRecord, err error) {
	err = r.Scan(&v.ID, &v.OccurredAt, &v.RequestID, &v.ParentRequestID, &v.ClientID, &v.ClientName, &v.ModelPoolID, &v.ModelName, &v.BackendName, &v.HTTPStatus, &v.DurationMS, &v.TTFTMS, &v.RetryCount, &v.Disconnected, &v.UsageAvailable, &v.InputTokens, &v.OutputTokens, &v.CacheReadTokens)
	v.OccurredAt = v.OccurredAt.UTC()
	return
}

func (s *Store) Analytics(ctx context.Context, f analytics.Filter) (analytics.Dataset, error) {
	f = canonicalPostgresAnalyticsFilter(f)
	tx, err := s.analytics.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return analytics.Dataset{}, err
	}
	defer tx.Rollback(ctx)
	archiveFrom, err := analyticsArchiveFrom(ctx, tx, f.DetailsFrom)
	if err != nil {
		return analytics.Dataset{}, err
	}
	out, err := analyticsDataset(ctx, tx, f, archiveFrom)
	if err == nil {
		err = tx.Commit(ctx)
	}
	return out, err
}
func (s *Store) AnalyticsDashboard(ctx context.Context, f analytics.Filter, limit, offset int) (analytics.Dataset, analytics.RequestPage, error) {
	f = canonicalPostgresAnalyticsFilter(f)
	tx, err := s.analytics.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return analytics.Dataset{}, analytics.RequestPage{}, err
	}
	defer tx.Rollback(ctx)
	archiveFrom, err := analyticsArchiveFrom(ctx, tx, f.DetailsFrom)
	if err != nil {
		return analytics.Dataset{}, analytics.RequestPage{}, err
	}
	d, err := analyticsDataset(ctx, tx, f, archiveFrom)
	if err != nil {
		return d, analytics.RequestPage{}, err
	}
	details := detailFilter(f)
	total := d.Summary.RequestCount
	var pageTotal *int64
	switch {
	case d.EffectiveFrom == nil:
		pageTotal = &total
	case archiveFrom != nil && !details.From.Before(*archiveFrom):
		total, err = countAvailableDetails(ctx, tx, details)
		if err != nil {
			return d, analytics.RequestPage{}, err
		}
		pageTotal = &total
	}
	p, err := usagePage(ctx, tx, details, limit, offset, pageTotal)
	if err == nil {
		err = tx.Commit(ctx)
	}
	return d, p, err
}
func (s *Store) UsageRequests(ctx context.Context, f analytics.Filter, limit, offset int) (analytics.RequestPage, error) {
	f = canonicalPostgresAnalyticsFilter(f)
	tx, err := s.analytics.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return analytics.RequestPage{}, err
	}
	defer tx.Rollback(ctx)
	page, err := usagePage(ctx, tx, detailFilter(f), limit, offset, nil)
	if err == nil {
		err = tx.Commit(ctx)
	}
	return page, err
}
func usagePage(ctx context.Context, q pgQuerier, f analytics.Filter, limit, offset int, total *int64) (analytics.RequestPage, error) {
	if limit <= 0 {
		limit = 100
	}
	if limit > 500 {
		limit = 500
	}
	if offset < 0 {
		offset = 0
	}
	out := analytics.RequestPage{Limit: limit, Offset: offset, Requests: []analytics.RequestRecord{}}
	if !f.From.Before(f.To) {
		return out, nil
	}
	if total == nil {
		pred, args := usagePredicate(f)
		if err := q.QueryRow(ctx, "SELECT count(*) FROM usage_requests WHERE "+pred, args...).Scan(&out.Total); err != nil {
			return out, err
		}
	} else {
		out.Total = *total
	}
	rows, err := queryRecords(ctx, q, f, "DESC", limit, offset)
	out.Requests = rows
	return out, err
}
func (s *Store) StreamUsageRequests(ctx context.Context, f analytics.Filter, yield func(analytics.RequestRecord) error) error {
	f = canonicalPostgresAnalyticsFilter(f)
	tx, err := s.analytics.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	f = detailFilter(f)
	if !f.From.Before(f.To) {
		return tx.Commit(ctx)
	}
	pred, args := usagePredicate(f)
	rows, err := tx.Query(ctx, "SELECT "+pgUsageColumns+" FROM usage_requests WHERE "+pred+" ORDER BY occurred_at ASC,id ASC", args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		r, err := scanPGUsage(rows)
		if err != nil {
			return err
		}
		if err := yield(r); err != nil {
			return err
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func queryAnalyticsSeries(ctx context.Context, q pgQuerier, f analytics.Filter, predicate string, arguments []any) ([]analytics.SeriesPoint, error) {
	stepSeconds := int64(5 * 60)
	if f.To.Sub(f.From) > usageDay {
		stepSeconds = 60 * 60
	}
	arguments = append(append([]any(nil), arguments...), stepSeconds)
	step := fmt.Sprintf(`($%d::bigint * interval '1 second')`, len(arguments))
	// Bound each scan by a single bucket so a fine series can use the time
	// index without sorting every request in the selected week.
	predicate = strings.Replace(predicate, usageTimePredicate,
		"occurred_at >= b.bucket_start AND occurred_at < least(b.bucket_start + "+step+", $2::timestamptz)", 1)
	rows, err := q.Query(ctx, `SELECT b.bucket_start, current.*
		FROM generate_series($1::timestamptz, $2::timestamptz - interval '1 microsecond', `+step+`) AS b(bucket_start)
		CROSS JOIN LATERAL (
			SELECT count(*), coalesce(sum(input_tokens), 0), coalesce(sum(output_tokens), 0),
				sum(cache_read_tokens), sum(input_tokens) FILTER (WHERE cache_read_tokens IS NOT NULL)
			FROM usage_requests WHERE `+predicate+`
		) AS current
		ORDER BY b.bucket_start`, arguments...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	points := make([]analytics.SeriesPoint, 0)
	for rows.Next() {
		var point analytics.SeriesPoint
		var cacheKnownInput *int64
		if err := rows.Scan(&point.BucketStart, &point.RequestCount, &point.InputTokens, &point.OutputTokens, &point.CacheReadTokens, &cacheKnownInput); err != nil {
			return nil, err
		}
		point.BucketStart = point.BucketStart.UTC()
		if point.CacheReadTokens != nil && cacheKnownInput != nil && *cacheKnownInput > 0 {
			point.CacheHitRatio = ptr(ratio(*point.CacheReadTokens, *cacheKnownInput))
		}
		points = append(points, point)
	}
	return points, rows.Err()
}

func ratio(numerator, denominator int64) float64 {
	if denominator == 0 {
		return 0
	}
	return float64(numerator) / float64(denominator)
}
func queryDimensions(ctx context.Context, q pgQuerier, sql string) ([]analytics.Dimension, error) {
	rows, err := q.Query(ctx, sql)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (v analytics.Dimension, err error) { err = r.Scan(&v.ID, &v.Name); return })
}
func canonicalPostgresAnalyticsFilter(f analytics.Filter) analytics.Filter {
	f.From = postgresTimestampCeiling(f.From)
	f.To = postgresTimestampCeiling(f.To)
	if f.DetailsFrom != nil {
		f.DetailsFrom = ptr(postgresTimestampCeiling(*f.DetailsFrom))
	}
	return f
}

func postgresTimestampCeiling(value time.Time) time.Time {
	value = value.UTC()
	result := value.Truncate(time.Microsecond)
	if result.Before(value) {
		result = result.Add(time.Microsecond)
	}
	return result
}

func ceilDividePositive(dividend, divisor int64) int64 {
	quotient := dividend / divisor
	if dividend%divisor != 0 {
		quotient++
	}
	return quotient
}
func ptr[T any](v T) *T { return &v }
