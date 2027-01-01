#!/usr/bin/env bash
# Rotates /mosquitto/log/mosquitto.log when it exceeds THRESHOLD_BYTES (default 120MB).
# mosquitto closes+reopens its log file on SIGHUP (verified 2026-09-13), so:
#   mv log -> archive; HUP; confirm reopen; gzip archive; keep newest KEEP archives.
# Silent when no rotation is due; prints one line on rotation/failure (cron logs it).
#
# Run hourly under flock on the Docker host.
set -uo pipefail

LOG=/mosquitto/log/mosquitto.log
THRESHOLD_BYTES=${THRESHOLD_BYTES:-$((120 * 1024 * 1024))}
KEEP=${KEEP:-4}
CONTAINER=${MOSQUITTO_CONTAINER:-meshcore-infra-mosquitto-1}

SIZE=$(docker exec -u 0 "$CONTAINER" stat -c %s "$LOG" 2>/dev/null | tr -dc '0-9')
if [[ -z $SIZE ]]; then
  echo "ukmesh-mosq-rotate: could not stat $LOG (container not running?)"
  exit 1
fi
if (( SIZE < THRESHOLD_BYTES )); then
  exit 0
fi

TS=$(date -u +%Y%m%dT%H%M%SZ)
if ! docker exec -u 0 "$CONTAINER" sh -c "mv $LOG $LOG.$TS && kill -HUP 1"; then
  echo "ukmesh-mosq-rotate: mv+HUP failed for archive $TS"
  exit 1
fi
sleep 2
if ! docker exec -u 0 "$CONTAINER" test -f "$LOG"; then
  echo "ukmesh-mosq-rotate: mosquitto did not reopen $LOG after HUP (archive $TS kept uncompressed)"
  exit 1
fi
if ! docker exec -u 0 "$CONTAINER" sh -c "gzip -f $LOG.$TS && ls -1t $LOG.*.gz 2>/dev/null | tail -n +$((KEEP + 1)) | xargs -r rm -f"; then
  echo "ukmesh-mosq-rotate: gzip/prune failed for archive $TS"
  exit 1
fi
echo "ukmesh-mosq-rotate: rotated $((SIZE / 1024 / 1024))MB -> mosquitto.log.$TS.gz"
exit 0
