#!/usr/bin/env bash
set -euo pipefail

: "${PRIMARY_HOST:?PRIMARY_HOST is required}"
: "${PRIMARY_PORT:=5432}"
: "${POSTGRES_USER:?POSTGRES_USER is required}"
: "${POSTGRES_PASSWORD:?POSTGRES_PASSWORD is required}"
: "${POSTGRES_DB:?POSTGRES_DB is required}"
: "${REPLICATION_USER:?REPLICATION_USER is required}"
: "${REPLICATION_PASSWORD:?REPLICATION_PASSWORD is required}"

if [ -z "$(ls -A "$PGDATA" 2>/dev/null || true)" ]; then
  echo "Replica PGDATA is empty. Bootstrapping from primary ${PRIMARY_HOST}:${PRIMARY_PORT}"
  export PGPASSWORD="${REPLICATION_PASSWORD}"

  until pg_isready -h "${PRIMARY_HOST}" -p "${PRIMARY_PORT}" -U "${POSTGRES_USER}" >/dev/null 2>&1; do
    echo "Waiting for primary ${PRIMARY_HOST}:${PRIMARY_PORT}..."
    sleep 2
  done

  pg_basebackup \
    --pgdata="$PGDATA" \
    --host="${PRIMARY_HOST}" \
    --port="${PRIMARY_PORT}" \
    --username="${REPLICATION_USER}" \
    --verbose \
    --progress \
    --wal-method=stream

  cat >> "$PGDATA/postgresql.auto.conf" <<CONFIG
primary_conninfo = 'host=${PRIMARY_HOST} port=${PRIMARY_PORT} user=${REPLICATION_USER} password=${REPLICATION_PASSWORD} application_name=${HOSTNAME}'
CONFIG

  touch "$PGDATA/standby.signal"
  chown -R postgres:postgres "$PGDATA"
  chmod 700 "$PGDATA"
fi

exec docker-entrypoint.sh postgres
