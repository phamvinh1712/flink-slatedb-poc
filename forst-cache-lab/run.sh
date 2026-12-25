#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

LABEL=${1:-A-defaults}
ACCESS_BEFORE_PROMOTE=${2:-6}
PROMOTE_LIMIT=${3:-3}
DURATION=${4:-600}
CACHE_LIMIT=${CACHE_LIMIT:-16mb}

mkdir -p conf out

cat > conf/config.yaml <<EOF
jobmanager.rpc.address: jobmanager
jobmanager.memory.process.size: 1600m
taskmanager.numberOfTaskSlots: 1
taskmanager.memory.process.size: 3g
taskmanager.memory.managed.size: 512m
parallelism.default: 1
rest.address: 0.0.0.0
rest.bind-address: 0.0.0.0
rest.port: 8081

state.backend.type: forst
execution.checkpointing.incremental: true
execution.checkpointing.dir: s3://flink/checkpoints
execution.checkpointing.interval: 60s
execution.checkpointing.num-retained: 1

s3.endpoint: http://minio:9000
s3.path.style.access: true
s3.access-key: minioadmin
s3.secret-key: minioadmin
s3.connection.maximum: 1024
s3.threads.max: 256
s3.connection.timeout: 60000
s3.attempts.maximum: 20
fs.s3a.connection.maximum: 1024
fs.s3a.threads.max: 256

state.backend.forst.primary-dir: s3://flink/forst
state.backend.forst.local-dir: /lab/local
state.backend.forst.cache.dir: /lab/cache
state.backend.forst.cache.size-based-limit: ${CACHE_LIMIT}
state.backend.forst.cache.reserve-size: 0b
state.backend.forst.sync.enforce-local: false
state.backend.forst.cache.lru.access-before-promote: ${ACCESS_BEFORE_PROMOTE}
state.backend.forst.cache.lru.promote-limit: ${PROMOTE_LIMIT}

state.backend.forst.memory.managed: false
state.backend.forst.writebuffer.size: 2mb
state.backend.forst.writebuffer.count: 2
state.backend.forst.writebuffer.number-to-merge: 1
state.backend.forst.compaction.level.target-file-size-base: 2mb
state.backend.forst.compaction.level.max-size-level-base: 8mb
state.backend.forst.block.cache-size: 1mb
state.backend.forst.block.blocksize: 4kb
EOF

export RUN_LABEL=$LABEL
echo "== run $LABEL : access-before-promote=$ACCESS_BEFORE_PROMOTE promote-limit=$PROMOTE_LIMIT cache=$CACHE_LIMIT for ${DURATION}s"

docker compose down -v --remove-orphans >/dev/null 2>&1 || true
docker compose up -d minio minio-init jobmanager taskmanager

for i in $(seq 1 60); do
  curl -sf http://localhost:8081/overview >/dev/null 2>&1 && break
  sleep 2
done
until [ "$(curl -sf http://localhost:8081/overview | sed -n 's/.*"taskmanagers":\([0-9]*\).*/\1/p')" = "1" ]; do sleep 2; done
echo "cluster up"

docker compose exec -T jobmanager ./bin/sql-client.sh -f /lab/job.sql 2>&1 | tail -20
docker compose up -d watcher
echo "job submitted, sampling for ${DURATION}s"

sleep "$DURATION"

docker compose logs taskmanager --no-log-prefix > "out/${LABEL}.taskmanager.log" 2>&1 || true
docker compose stop watcher >/dev/null 2>&1 || true
docker compose down -v --remove-orphans >/dev/null 2>&1 || true
echo "== done, samples in out/${LABEL}.csv"
tail -3 "out/${LABEL}.csv" || true
