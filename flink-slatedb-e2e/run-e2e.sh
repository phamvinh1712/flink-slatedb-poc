#!/usr/bin/env bash
# MANUAL-KEYED-FUNCTION-PLAN.md 5c: runs the manual-keyed-function route's probes in order,
# failing on the first non-zero exit. Classpath/native-lib setup matches the top-level
# README's documented JDK 22+ run recipe. Requires JAVA_HOME pointed at JDK 22+ (Flink on 25).
set -euo pipefail
cd "$(dirname "$0")"

JAVA_BIN="${JAVA_HOME:+$JAVA_HOME/bin/}java"

mvn -q compile
mvn -q dependency:build-classpath -Dmdep.outputFile=cp.txt

if [ ! -f native/libslatedb_uniffi.dylib ]; then
  mkdir -p native
  (cd native && unzip -oj \
    ~/.m2/repository/io/slatedb/slatedb-uniffi/0.14.1/slatedb-uniffi-0.14.1.jar \
    'darwin-aarch64/libslatedb_uniffi.dylib')
fi

JAVA_FLAGS=(--enable-native-access=ALL-UNNAMED -Djava.library.path=native
  --add-opens java.base/java.util=ALL-UNNAMED
  --add-opens java.base/java.lang=ALL-UNNAMED
  --add-opens java.base/java.time=ALL-UNNAMED
  -cp "target/classes:src/main/resources:$(cat cp.txt)")

run() {
  echo "==== $1 ===="
  "$JAVA_BIN" "${JAVA_FLAGS[@]}" "io.slatedb.flink.poc.$1"
}

run SlateDbManualBootstrapProbe   # no args → self-test (Phase 2)
run FlinkSlateDbRecoveryE2E
# Covers both the 5a three-job lineage leg and the 5b bounded-pin-retention +
# restore-from-oldest-retained-checkpoint leg in the same run.
run FlinkManualBootstrapRecoveryE2E

echo
echo "ALL E2E PROBES PASSED ✅"
