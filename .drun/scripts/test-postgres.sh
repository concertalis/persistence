#!/usr/bin/env bash
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
name="persistence-postgres-$$-$(date +%s)"
cleanup() {
  docker rm -f "$name" >/dev/null 2>&1 || true
}
trap cleanup EXIT

password="persistence-test-password"
docker run \
  --detach \
  --name "$name" \
  --env POSTGRES_PASSWORD="$password" \
  --env POSTGRES_DB=persistence \
  --publish 127.0.0.1::5432 \
  postgres:18-alpine >/dev/null

ready=0
for _ in $(seq 1 120); do
  # Over TCP: the image first runs a setup server that listens only on a socket.
  if docker exec "$name" pg_isready -h 127.0.0.1 -U postgres -d persistence >/dev/null 2>&1; then
    ready=1
    break
  fi
  sleep 0.25
done
if [ "$ready" -ne 1 ]; then
  echo "PostgreSQL container did not become ready in time" >&2
  exit 1
fi

published="$(docker port "$name" 5432/tcp | head -n 1)"
port="${published##*:}"
if [ -z "$port" ]; then
  echo "could not determine the published PostgreSQL port" >&2
  exit 1
fi

dsn="postgres://postgres:${password}@127.0.0.1:${port}/persistence?sslmode=disable"
cd "$root/postgres"
PERSISTENCE_POSTGRES_DSN="$dsn" PERSISTENCE_REQUIRE_POSTGRES=1 go test "$@" ./...
