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
	var deleted int64
	err := s.analytics.QueryRow(ctx, `WITH removed AS (
		DELETE FROM usage_requests WHERE id IN (
			SELECT id FROM usage_requests WHERE occurred_at < $1::timestamptz
			ORDER BY occurred_at, id LIMIT $2::bigint
		)
		RETURNING occurred_at
	), horizon AS (
		INSERT INTO usage_detail_retention
		SELECT true, max(occurred_at) + interval '1 microsecond' FROM removed HAVING count(*) > 0
		ON CONFLICT (singleton) DO UPDATE SET details_from = greatest(usage_detail_retention.details_from, excluded.details_from)
	)
	SELECT count(*) FROM removed`, cutoff.UTC(), s.UsageRetentionPolicy().BatchSize).Scan(&deleted)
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
	f.DetailsFrom, err = analyticsDetailFrom(ctx, tx, f.DetailsFrom)
	if err != nil {
		return analytics.Dataset{}, err
	}
	out, err := analyticsDataset(ctx, tx, f)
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
	f.DetailsFrom, err = analyticsDetailFrom(ctx, tx, f.DetailsFrom)
	if err != nil {
		return analytics.Dataset{}, analytics.RequestPage{}, err
	}
	d, err := analyticsDataset(ctx, tx, f)
	if err != nil {
		return d, analytics.RequestPage{}, err
	}
	details := detailFilter(f)
	total := d.Summary.RequestCount
	if !details.From.Equal(f.From) {
		total, err = countAvailableDetails(ctx, tx, details)
		if err != nil {
			return d, analytics.RequestPage{}, err
		}
	}
	p, err := usagePage(ctx, tx, details, limit, offset, &total)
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
	f.DetailsFrom, err = analyticsDetailFrom(ctx, tx, f.DetailsFrom)
	if err != nil {
		return analytics.RequestPage{}, err
	}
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
	f.DetailsFrom, err = analyticsDetailFrom(ctx, tx, f.DetailsFrom)
	if err != nil {
		return err
	}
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
	widthSeconds := analyticsBucketWidthSeconds(f.From, f.To)
	arguments = append(append([]any(nil), arguments...), widthSeconds)
	widthArg := len(arguments)
	bucket := fmt.Sprintf(`$1::timestamptz + floor(extract(epoch FROM (occurred_at-$1::timestamptz))/$%d::numeric)::bigint*$%d::bigint*interval '1 second'`, widthArg, widthArg)
	rows, err := q.Query(ctx, `SELECT `+bucket+` AS bucket_start,
		COUNT(*),COALESCE(SUM(input_tokens),0),COALESCE(SUM(output_tokens),0),
		SUM(cache_read_tokens),SUM(CASE WHEN cache_read_tokens IS NOT NULL THEN input_tokens END)
		FROM usage_requests WHERE `+predicate+` GROUP BY bucket_start ORDER BY bucket_start ASC`, arguments...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	points := make([]analytics.SeriesPoint, 0)
	for rows.Next() {
		var point analytics.SeriesPoint
		var cacheRead, cacheKnownInput *int64
		if err := rows.Scan(&point.BucketStart, &point.RequestCount, &point.InputTokens, &point.OutputTokens, &cacheRead, &cacheKnownInput); err != nil {
			return nil, err
		}
		point.BucketStart = point.BucketStart.UTC()
		point.CacheReadTokens = cacheRead
		if cacheRead != nil && cacheKnownInput != nil && *cacheKnownInput > 0 {
			point.CacheHitRatio = ptr(float64(*cacheRead) / float64(*cacheKnownInput))
		}
		points = append(points, point)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(points) == 0 {
		return points, nil
	}
	byBucket := make(map[int64]analytics.SeriesPoint, len(points))
	for _, point := range points {
		byBucket[point.BucketStart.UnixMicro()] = point
	}
	fromMicros := f.From.UnixMicro()
	toMicros := f.To.UnixMicro()
	widthMicros := widthSeconds * int64(time.Second/time.Microsecond)
	bucketCount := ceilDividePositive(toMicros-fromMicros, widthMicros)
	dense := make([]analytics.SeriesPoint, 0, int(bucketCount))
	for atMicros := fromMicros; atMicros < toMicros; atMicros += widthMicros {
		at := time.UnixMicro(atMicros).UTC()
		if point, exists := byBucket[atMicros]; exists {
			dense = append(dense, point)
		} else {
			dense = append(dense, analytics.SeriesPoint{BucketStart: at})
		}
	}
	return dense, nil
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

func analyticsBucketWidthSeconds(from, to time.Time) int64 {
	const (
		fiveMinutesSeconds = int64((5 * time.Minute) / time.Second)
		hourSeconds        = int64(time.Hour / time.Second)
		daySeconds         = int64((24 * time.Hour) / time.Second)
		microsPerSecond    = int64(time.Second / time.Microsecond)
		maxPoints          = int64(366)
	)
	rangeWidthMicros := to.UnixMicro() - from.UnixMicro()
	switch {
	case rangeWidthMicros <= 24*hourSeconds*microsPerSecond:
		return fiveMinutesSeconds
	case rangeWidthMicros <= 7*24*hourSeconds*microsPerSecond:
		return hourSeconds
	default:
		wholeDays := ceilDividePositive(rangeWidthMicros, daySeconds*microsPerSecond)
		return ceilDividePositive(wholeDays, maxPoints) * daySeconds
	}
}

func ceilDividePositive(dividend, divisor int64) int64 {
	quotient := dividend / divisor
	if dividend%divisor != 0 {
		quotient++
	}
	return quotient
}
func ptr[T any](v T) *T { return &v }
