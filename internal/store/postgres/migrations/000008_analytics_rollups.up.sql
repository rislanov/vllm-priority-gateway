CREATE TABLE usage_daily (
	day_utc DATE NOT NULL,
	client_id BIGINT NOT NULL,
	model_pool_id BIGINT NOT NULL,
	usage_available BOOLEAN NOT NULL,
	request_count BIGINT NOT NULL,
	input_tokens BIGINT NOT NULL,
	output_tokens BIGINT NOT NULL,
	cache_read_tokens BIGINT,
	cache_known_input_tokens BIGINT,
	last_occurred_at TIMESTAMPTZ NOT NULL,
	last_id BIGINT NOT NULL,
	last_client_name TEXT NOT NULL,
	last_model_name TEXT NOT NULL,
	PRIMARY KEY (day_utc, client_id, model_pool_id, usage_available)
);

CREATE TABLE usage_clients (
	client_id BIGINT PRIMARY KEY,
	name TEXT NOT NULL,
	last_occurred_at TIMESTAMPTZ NOT NULL,
	last_id BIGINT NOT NULL
);

CREATE TABLE usage_models (
	model_pool_id BIGINT PRIMARY KEY,
	name TEXT NOT NULL,
	last_occurred_at TIMESTAMPTZ NOT NULL,
	last_id BIGINT NOT NULL
);

CREATE TABLE usage_detail_retention (
	singleton BOOLEAN PRIMARY KEY CHECK (singleton),
	details_from TIMESTAMPTZ NOT NULL
);

LOCK TABLE usage_requests IN SHARE MODE;

WITH grouped AS (
	SELECT (occurred_at AT TIME ZONE 'UTC')::date AS day_utc,
		client_id, model_pool_id, usage_available,
		count(*) AS request_count,
		coalesce(sum(input_tokens), 0) AS input_tokens,
		coalesce(sum(output_tokens), 0) AS output_tokens,
		sum(cache_read_tokens) AS cache_read_tokens,
		sum(input_tokens) FILTER (WHERE cache_read_tokens IS NOT NULL) AS cache_known_input_tokens,
		(array_agg(id ORDER BY occurred_at DESC, id DESC))[1] AS last_id
	FROM usage_requests
	GROUP BY 1, 2, 3, 4
)
INSERT INTO usage_daily
SELECT g.day_utc, g.client_id, g.model_pool_id, g.usage_available, g.request_count,
	g.input_tokens, g.output_tokens, g.cache_read_tokens, g.cache_known_input_tokens,
	r.occurred_at, r.id, r.client_name, r.model_name
FROM grouped g JOIN usage_requests r ON r.id = g.last_id;

INSERT INTO usage_clients
SELECT DISTINCT ON (client_id) client_id, last_client_name, last_occurred_at, last_id
FROM usage_daily ORDER BY client_id, last_occurred_at DESC, last_id DESC;

INSERT INTO usage_models
SELECT DISTINCT ON (model_pool_id) model_pool_id, last_model_name, last_occurred_at, last_id
FROM usage_daily ORDER BY model_pool_id, last_occurred_at DESC, last_id DESC;
