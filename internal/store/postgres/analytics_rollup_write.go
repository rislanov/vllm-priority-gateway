package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

const upsertUsageDays = `WITH grouped AS (
	SELECT (occurred_at AT TIME ZONE 'UTC')::date AS day_utc,
		client_id, model_pool_id, usage_available,
		count(*) AS request_count,
		coalesce(sum(input_tokens), 0) AS input_tokens,
		coalesce(sum(output_tokens), 0) AS output_tokens,
		sum(cache_read_tokens) AS cache_read_tokens,
		sum(input_tokens) FILTER (WHERE cache_read_tokens IS NOT NULL) AS cache_known_input_tokens,
		(array_agg(id ORDER BY occurred_at DESC, id DESC))[1] AS last_id
	FROM usage_requests WHERE id = ANY($1::bigint[])
	GROUP BY 1, 2, 3, 4
)
INSERT INTO usage_daily AS daily
SELECT g.day_utc, g.client_id, g.model_pool_id, g.usage_available, g.request_count,
	g.input_tokens, g.output_tokens, g.cache_read_tokens, g.cache_known_input_tokens,
	r.occurred_at, r.id, r.client_name, r.model_name
FROM grouped g JOIN usage_requests r ON r.id = g.last_id
ORDER BY 1, 2, 3, 4
ON CONFLICT (day_utc, client_id, model_pool_id, usage_available) DO UPDATE SET
	request_count = daily.request_count + excluded.request_count,
	input_tokens = daily.input_tokens + excluded.input_tokens,
	output_tokens = daily.output_tokens + excluded.output_tokens,
	cache_read_tokens = CASE WHEN daily.cache_read_tokens IS NULL THEN excluded.cache_read_tokens
		ELSE daily.cache_read_tokens + coalesce(excluded.cache_read_tokens, 0) END,
	cache_known_input_tokens = CASE WHEN daily.cache_known_input_tokens IS NULL THEN excluded.cache_known_input_tokens
		ELSE daily.cache_known_input_tokens + coalesce(excluded.cache_known_input_tokens, 0) END,
	(last_occurred_at, last_id, last_client_name, last_model_name) = (
		SELECT next.occurred_at, next.id, next.client_name, next.model_name
		FROM (VALUES
			(daily.last_occurred_at, daily.last_id, daily.last_client_name, daily.last_model_name),
			(excluded.last_occurred_at, excluded.last_id, excluded.last_client_name, excluded.last_model_name)
		) AS next(occurred_at, id, client_name, model_name)
		ORDER BY next.occurred_at DESC, next.id DESC LIMIT 1
	)`

// These identifiers come from the two static calls in updateUsageRollups.
func upsertUsageDimension(table, id, name string) string {
	return fmt.Sprintf(`INSERT INTO %[1]s AS dimension (%[2]s, name, last_occurred_at, last_id)
	SELECT DISTINCT ON (%[2]s) %[2]s, %[3]s, occurred_at, id
	FROM usage_requests WHERE id = ANY($1::bigint[])
	ORDER BY %[2]s, occurred_at DESC, id DESC
	ON CONFLICT (%[2]s) DO UPDATE SET name = excluded.name,
		last_occurred_at = excluded.last_occurred_at, last_id = excluded.last_id
	WHERE (excluded.last_occurred_at, excluded.last_id) > (dimension.last_occurred_at, dimension.last_id)`,
		table, id, name)
}

func updateUsageRollups(ctx context.Context, tx pgx.Tx, ids []int64) error {
	batch := &pgx.Batch{}
	batch.Queue(upsertUsageDays, ids)
	batch.Queue(upsertUsageDimension("usage_clients", "client_id", "client_name"), ids)
	batch.Queue(upsertUsageDimension("usage_models", "model_pool_id", "model_name"), ids)
	if err := tx.SendBatch(ctx, batch).Close(); err != nil {
		return fmt.Errorf("update PostgreSQL usage rollups: %w", err)
	}
	return nil
}
