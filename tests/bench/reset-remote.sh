#!/bin/bash
# reset-remote.sh : run on the Blnk server host before each round.
# Stops Blnk, recreates the blnk database, flushes Redis/Valkey, and starts the server and workers again.
#
# Required environment or files next to this script:
#   PGURI_ADMIN  PostgreSQL URI of a maintenance database (e.g. defaultdb) with rights to drop/create "blnk"
#   REDIS_URI    Redis/Valkey URI (rediss:// for TLS)
#   BLNK_ENV     env file sourced before starting Blnk (default ./blnk.env)
#   BLNK_BIN     Blnk binary (default ./blnk)
set -e
cd "$(dirname "$0")"
BLNK_BIN=${BLNK_BIN:-./blnk}
BLNK_ENV=${BLNK_ENV:-./blnk.env}
: "${PGURI_ADMIN:?set PGURI_ADMIN}"
: "${REDIS_URI:?set REDIS_URI}"

pkill -f "^(./)?blnk (start|workers)" || true
sleep 1
pkill -9 -f "^(./)?blnk (start|workers)" || true
sleep 2
psql "$PGURI_ADMIN" -q -v ON_ERROR_STOP=1 -c "drop database if exists blnk with (force)" -c "create database blnk"
set -a; . "$BLNK_ENV"; set +a
"$BLNK_BIN" migrate up > migrate.log 2>&1
redis-cli -u "$REDIS_URI" --tls flushall > /dev/null 2>&1 || redis-cli -u "$REDIS_URI" flushall > /dev/null
mkdir -p logs
TS=$(date +%H%M%S)
nohup "$BLNK_BIN" start > "logs/server-$TS.log" 2>&1 &
nohup "$BLNK_BIN" workers > "logs/workers-$TS.log" 2>&1 &
for i in $(seq 1 100); do curl -sf "localhost:${BLNK_SERVER_PORT:-5001}/" > /dev/null 2>&1 && break; sleep 0.2; done
echo "reset done $TS"
