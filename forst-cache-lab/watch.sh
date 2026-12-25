#!/bin/sh
set -u
apk add --no-cache curl jq >/dev/null 2>&1

JM=http://jobmanager:8081
OUT=/out/${RUN_LABEL}.csv
NAMES=/out/${RUN_LABEL}.metric-names.txt

echo "ts,elapsed,cache_bytes,cache_files,hit,miss,loadback,evict,usedBytes,job_state,restarts" > "$OUT"

wait_for_job() {
  while :; do
    jid=$(curl -s $JM/jobs 2>/dev/null | jq -r '.jobs[]? | select(.status=="RUNNING") | .id' | head -1)
    [ -n "$jid" ] && { echo "$jid"; return; }
    sleep 2
  done
}

JID=$(wait_for_job)
echo "watching job $JID" >&2

VID=$(curl -s $JM/jobs/$JID | jq -r '.vertices[] | select(.name | test("GroupAggregate|Aggregate")) | .id' | head -1)
[ -z "$VID" ] && VID=$(curl -s $JM/jobs/$JID | jq -r '.vertices[-1].id')
echo "vertex $VID" >&2

SUB=$JM/jobs/$JID/vertices/$VID/subtasks/0/metrics
until curl -s "$SUB" | jq -r '.[].id' | grep -q forst_fileCache; do sleep 3; done
curl -s "$SUB" | jq -r '.[].id' | sort > "$NAMES"
PREFIX=$(grep -m1 "forst_fileCache_hit" "$NAMES" | sed 's/\.forst_fileCache_hit$//')
echo "metric prefix: $PREFIX" >&2

GET="$PREFIX.forst_fileCache_hit,$PREFIX.forst_fileCache_miss,$PREFIX.forst_fileCache_lru_loadback,$PREFIX.forst_fileCache_lru_evict,$PREFIX.forst_fileCache_usedBytes"
T0=$(date +%s)
RESTARTS=0

while :; do
  NOW=$(date +%s)
  BYTES=$(du -sb /lab/cache 2>/dev/null | cut -f1)
  FILES=$(find /lab/cache -type f 2>/dev/null | wc -l | tr -d ' ')
  JSTATE=$(curl -s $JM/jobs/$JID | jq -r '.state // "GONE"')
  if [ "$JSTATE" != "RUNNING" ]; then
    NEWJ=$(curl -s $JM/jobs 2>/dev/null | jq -r '.jobs[]? | select(.status=="RUNNING") | .id' | head -1)
    if [ -n "$NEWJ" ] && [ "$NEWJ" != "$JID" ]; then JID=$NEWJ; fi
    RESTARTS=$((RESTARTS+1))
  fi
  SUB=$JM/jobs/$JID/vertices/$VID/subtasks/0/metrics
  M=$(curl -s -G "$SUB" --data-urlencode "get=$GET" 2>/dev/null)
  v() { echo "$M" | jq -r --arg n "$1" '(.[] | select(.id|endswith($n)) | .value) // ""' 2>/dev/null | head -1; }
  printf '%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s\n' \
    "$(date -u +%H:%M:%S)" "$((NOW-T0))" "${BYTES:-}" "${FILES:-}" \
    "$(v forst_fileCache_hit)" "$(v forst_fileCache_miss)" \
    "$(v forst_fileCache_lru_loadback)" "$(v forst_fileCache_lru_evict)" \
    "$(v forst_fileCache_usedBytes)" "$JSTATE" "$RESTARTS" >> "$OUT"
  sleep "$SAMPLE_SECONDS"
done
