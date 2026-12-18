#!/bin/sh
# Exercise the same published entrypoint in both modes against an isolated DB.
set -eu
image=${1:?usage: test-postgres-image.sh IMAGE}
network="llmgw-split-$$"
db="$network-db"
gateway="$network-gateway"
cleanup() {
  docker rm -fv "$gateway" "$db" >/dev/null 2>&1 || true
  docker network rm "$network" >/dev/null 2>&1 || true
}
trap cleanup EXIT
trap 'exit 130' INT TERM

docker network create "$network" >/dev/null
docker run -d --network "$network" --name "$db" -e POSTGRES_PASSWORD=test postgres:16-alpine >/dev/null
attempt=0
until docker exec "$db" pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1; do
  attempt=$((attempt+1))
  [ "$attempt" -lt 60 ] || exit 1
  sleep 1
done

for attempt in 1 2; do
  docker run --rm --network "$network" --no-healthcheck \
    -e "LLMGW_DATABASE_MIGRATION_URL=postgres://postgres:test@$db/postgres?sslmode=disable" \
    "$image" migrate
done

docker exec -i "$db" psql -X -v ON_ERROR_STOP=1 -U postgres <<'SQL'
DO $$ BEGIN
  IF EXISTS (SELECT FROM coordination_replicas) THEN
    RAISE EXCEPTION 'migrator registered as a gateway';
  END IF;
END $$;
CREATE ROLE runtime LOGIN PASSWORD 'test';
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO runtime;
REVOKE INSERT, UPDATE, DELETE ON schema_migrations FROM runtime;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO runtime;
SQL

docker run -d --network "$network" --name "$gateway" \
  -e LLMGW_DATABASE_DRIVER=postgres \
  -e "LLMGW_DATABASE_URL=postgres://runtime:test@$db/postgres?sslmode=disable" \
  -e LLMGW_ADMIN_USERNAME=operator -e LLMGW_ADMIN_PASSWORD=local-test-password \
  -e LLMGW_API_KEY_HMAC_SECRET=01234567890123456789012345678901 \
  "$image" serve --schema=verify >/dev/null
attempt=0
until docker exec "$gateway" /gateway healthcheck >/dev/null 2>&1; do
  attempt=$((attempt+1))
  if [ "$attempt" -ge 30 ] || [ "$(docker inspect -f '{{.State.Running}}' "$gateway")" != true ]; then
    docker logs "$gateway"
    exit 1
  fi
  sleep 1
done
docker stop -t 45 "$gateway" >/dev/null
test "$(docker inspect -f '{{.State.ExitCode}}' "$gateway")" = 0
