-- Run with psql before admitting traffic or enabling schema 8 detail cleanup.
\set ON_ERROR_STOP on
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
DO $$
BEGIN
    IF (SELECT count(*) FROM schema_migrations WHERE version = 8 AND NOT dirty) <> 1 THEN
        RAISE EXCEPTION 'expected clean schema 8';
    END IF;
    IF EXISTS (SELECT FROM usage_detail_retention) THEN
        RAISE EXCEPTION 'expected clean schema 8 before detail cleanup';
    END IF;

    IF EXISTS (
        WITH expected AS (
            SELECT (occurred_at AT TIME ZONE 'UTC')::date AS day_utc,
                   client_id, model_pool_id, usage_available,
                   count(*) AS request_count,
                   coalesce(sum(input_tokens), 0) AS input_tokens,
                   coalesce(sum(output_tokens), 0) AS output_tokens,
                   sum(cache_read_tokens) AS cache_read_tokens,
                   sum(input_tokens) FILTER (WHERE cache_read_tokens IS NOT NULL) AS cache_known_input_tokens,
                   (array_agg(id ORDER BY occurred_at DESC, id DESC))[1] AS last_id
            FROM usage_requests GROUP BY 1, 2, 3, 4
        )
        SELECT FROM expected e JOIN usage_requests r ON r.id = e.last_id FULL JOIN usage_daily d
            ON (e.day_utc,e.client_id,e.model_pool_id,e.usage_available) =
               (d.day_utc,d.client_id,d.model_pool_id,d.usage_available)
        WHERE (e.request_count, e.input_tokens, e.output_tokens, e.cache_read_tokens,
               e.cache_known_input_tokens, r.occurred_at, r.id, r.client_name, r.model_name)
           IS DISTINCT FROM
              (d.request_count, d.input_tokens, d.output_tokens, d.cache_read_tokens,
               d.cache_known_input_tokens, d.last_occurred_at, d.last_id, d.last_client_name, d.last_model_name)
    ) THEN
        RAISE EXCEPTION 'daily totals differ from journal';
    END IF;

    IF EXISTS (
        SELECT FROM (
            SELECT DISTINCT ON (client_id) client_id, client_name, occurred_at, id
            FROM usage_requests ORDER BY client_id, occurred_at DESC, id DESC
        ) r FULL JOIN usage_clients c USING (client_id)
        WHERE (r.client_name, r.occurred_at, r.id) IS DISTINCT FROM (c.name, c.last_occurred_at, c.last_id)
    ) OR EXISTS (
        SELECT FROM (
            SELECT DISTINCT ON (model_pool_id) model_pool_id, model_name, occurred_at, id
            FROM usage_requests ORDER BY model_pool_id, occurred_at DESC, id DESC
        ) r FULL JOIN usage_models m USING (model_pool_id)
        WHERE (r.model_name, r.occurred_at, r.id) IS DISTINCT FROM (m.name, m.last_occurred_at, m.last_id)
    ) THEN
        RAISE EXCEPTION 'dimensions differ from journal';
    END IF;
END $$;
COMMIT;
