#!/usr/bin/env bash
# Native image smoke test of the notifications service: the Quarkus application on one SQLite file.
# Builds the native binary, starts it on an empty directory against RabbitMQ, and probes it:
#   1. the binary starts on an empty file and creates it;
#   2. GET /health answers 200;
#   3. one integration event is published through RabbitMQ's management HTTP API, as the e-shop's
#      outbox publisher sends it (the entry id in messageId and in X-Outbox-Entry-Id);
#   4. GET /received, as an ADMIN, shows it, and a second binary on the same file refuses to start
#      (the instance guard, a flock(2) through the Foreign Function and Memory API);
#   5. the binary is stopped and started again on the same file, and the row is still there;
#   6. the same entry id is published again, and GET /received still shows one row for it.
# It prints the start time Quarkus reports and the binary's resident memory, for information. It
# fails when the binary's output holds a GraalVM UnsupportedFeatureError or a line at ERROR.
#
# Usage:
#   ./scripts/notifications-native-smoke-test.sh
#
# Requires: Docker (for RabbitMQ), a GraalVM JDK 25 for the build (GRAALVM_HOME or on the PATH),
# curl. The binary's output goes to build/notifications-native-smoke-<run>.log.
#
# SMOKE_RABBIT_CONTAINER=<name-or-id> uses an already-running RabbitMQ with the management plugin,
# published on localhost:5672 and localhost:15672 (CI passes its `rabbitmq` service container),
# instead of starting and removing its own.
# SMOKE_SKIP_BUILD=1 smoke-tests the binary an earlier step already built.

set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BINARY="$ROOT/notifications-service/build/notifications-service-0.1.0-SNAPSHOT-runner"
RABBIT_CONTAINER="${SMOKE_RABBIT_CONTAINER:-sr-smoke-notifications-rabbit}"
RABBIT_EXTERNAL="${SMOKE_RABBIT_CONTAINER:+1}"
RABBIT_STARTED=""
MANAGEMENT="http://localhost:15672/api"
BASE="http://localhost:8090"
DATA_DIR=""
PID=""
LOGS=()

cleanup() {
  if [ -n "$PID" ]; then
    kill "$PID" 2>/dev/null || true
  fi
  if [ -n "$RABBIT_STARTED" ]; then
    docker rm -f "$RABBIT_CONTAINER" >/dev/null 2>&1 || true
  fi
  if [ -n "$DATA_DIR" ]; then
    rm -rf "$DATA_DIR"
  fi
}
trap cleanup EXIT

fail() {
  echo "  ✗ $1"
  for log in "${LOGS[@]}"; do
    echo "── $log ──"
    cat "$log"
  done
  exit 1
}

build() {
  if [ "${SMOKE_SKIP_BUILD:-}" = "1" ]; then
    echo "▶ Using the binary an earlier step built."
  else
    echo "▶ Building the native image …"
    (cd "$ROOT" && ./gradlew :notifications-service:build \
      -Dquarkus.native.enabled=true -Dquarkus.package.jar.enabled=false \
      -x test -x spotlessCheck --console=plain)
  fi
  [ -x "$BINARY" ] || fail "No binary at $BINARY."
}

start_rabbitmq() {
  if [ -n "$RABBIT_EXTERNAL" ]; then
    echo "▶ Using the running RabbitMQ container $RABBIT_CONTAINER …"
  else
    echo "▶ Starting RabbitMQ on ports 5672 and 15672 …"
    docker rm -f "$RABBIT_CONTAINER" >/dev/null 2>&1 || true
    docker run -d --name "$RABBIT_CONTAINER" -p 5672:5672 -p 15672:15672 \
      rabbitmq:4-management-alpine >/dev/null
    RABBIT_STARTED=1
  fi
  # Readiness from the broker's own log, not `docker exec rabbitmq-diagnostics`: run as root before
  # the broker has written its Erlang cookie, the CLI creates a root-owned cookie the broker can
  # then not read, and the broker crashes on start.
  for _ in $(seq 1 90); do
    if docker logs "$RABBIT_CONTAINER" 2>&1 | grep -q 'Server startup complete' \
        && curl -sf -u guest:guest "$MANAGEMENT/overview" >/dev/null; then
      echo "  RabbitMQ and its management API ready."
      return 0
    fi
    sleep 1
  done
  fail "RabbitMQ failed to start."
}

start_binary() {
  local run="$1"
  local log="$ROOT/build/notifications-native-smoke-$run.log"
  LOGS+=("$log")
  echo "▶ Starting the binary ($run) on $DATA_DIR/notifications.db …"
  APP_SQLITE_PATH="$DATA_DIR/notifications.db" "$BINARY" > "$log" 2>&1 &
  PID=$!
  for i in $(seq 1 60); do
    if [ "$(curl -s -o /dev/null -w '%{http_code}' "$BASE/health")" = "200" ]; then
      echo "  ✓ GET /health answered 200 (${i}s); $(grep -o 'started in [0-9.]*s' "$log" || true)."
      break
    fi
    kill -0 "$PID" 2>/dev/null || fail "The binary exited during its start."
    sleep 1
  done
  [ "$(curl -s -o /dev/null -w '%{http_code}' "$BASE/health")" = "200" ] \
    || fail "GET /health did not answer 200 within 60 s."
  # The binary declares the queue and consumes it once it is connected: a message published
  # before that would not be routed.
  for _ in $(seq 1 30); do
    if curl -sf -u guest:guest "$MANAGEMENT/queues/%2F/streamrune.integration" \
        | grep -q '"consumers":1'; then
      echo "  ✓ The binary consumes streamrune.integration."
      report_memory "after start ($run)"
      return 0
    fi
    sleep 1
  done
  fail "The binary does not consume streamrune.integration."
}

second_instance_refused() {
  # The instance guard: one process per SQLite file. A second binary on the file, on another port,
  # fails its start naming the file as in use; its expected ERROR stays out of check_output.
  local log="$ROOT/build/notifications-native-smoke-second-instance.log"
  echo "▶ Starting a second binary on the same file …"
  APP_SQLITE_PATH="$DATA_DIR/notifications.db" QUARKUS_HTTP_PORT=8095 "$BINARY" > "$log" 2>&1 &
  local second=$!
  for _ in $(seq 1 30); do
    if ! kill -0 "$second" 2>/dev/null; then
      if wait "$second"; then
        fail "The second binary exited with status 0."
      fi
      grep -q 'is in use by another process' "$log" \
        || fail "The second binary exited without naming the file as in use: see $log."
      echo "  ✓ The second binary refused the file the first one holds."
      return 0
    fi
    sleep 1
  done
  kill "$second" 2>/dev/null || true
  fail "A second binary started on the file the first one holds."
}

stop_binary() {
  # SIGTERM, then at most 30 s for the binary to exit: a binary that hangs on shutdown fails the run
  # instead of holding it.
  echo "▶ Stopping the binary (SIGTERM) …"
  kill -TERM "$PID"
  for _ in $(seq 1 30); do
    if ! kill -0 "$PID" 2>/dev/null; then
      wait "$PID" || true
      PID=""
      return 0
    fi
    sleep 1
  done
  kill -KILL "$PID" 2>/dev/null || true
  PID=""
  fail "The binary did not exit within 30 s of SIGTERM."
}

report_memory() {
  # For information only: it never fails the run.
  local line
  if [ -r "/proc/$PID/status" ]; then
    line=$(awk '/^(VmRSS|RssAnon):/ { kb[$1] = $2 }
      END { printf "%.0f MiB resident, %.0f MiB private", kb["VmRSS:"] / 1024, kb["RssAnon:"] / 1024 }' \
      "/proc/$PID/status" 2>/dev/null) || return 0
  else
    line=$(ps -o rss= -p "$PID" 2>/dev/null | awk '{ printf "%.0f MiB resident", $1 / 1024 }') || return 0
  fi
  echo "  ℹ memory $1: $line"
  if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
    echo "- notifications memory $1: $line" >> "$GITHUB_STEP_SUMMARY" || true
  fi
}

publish() {
  # As the e-shop's outbox publisher sends an entry: the id in messageId and in the header.
  local entry="$1" routed
  routed=$(curl -s -u guest:guest -H 'Content-Type: application/json' \
    -X POST "$MANAGEMENT/exchanges/%2F/streamrune.events/publish" \
    -d "{\"properties\":{\"message_id\":\"$entry\",\"type\":\"OrderConfirmed\",
         \"content_type\":\"application/json\",\"headers\":{\"X-Outbox-Entry-Id\":\"$entry\"}},
         \"routing_key\":\"integration.event\",
         \"payload\":\"{\\\"orderId\\\":\\\"order-$entry\\\"}\",\"payload_encoding\":\"string\"}")
  echo "$routed" | grep -q '"routed":true' || fail "Publishing $entry was not routed: $routed"
}

rows_of() {
  curl -s -H 'X-User-Id: smoke' -H 'X-User-Role: ADMIN' "$BASE/received" \
    | grep -o "\"entryId\":\"$1\"" | wc -l | tr -d ' '
}

await_row() {
  for _ in $(seq 1 20); do
    [ "$(rows_of "$1")" -ge 1 ] && return 0
    sleep 1
  done
  fail "GET /received does not show $1."
}

check_output() {
  for log in "${LOGS[@]}"; do
    if grep -q 'UnsupportedFeatureError' "$log"; then
      fail "$log holds an UnsupportedFeatureError."
    fi
    if grep -q ' ERROR ' "$log"; then
      fail "$log holds a line at ERROR."
    fi
  done
  echo "  ✓ No UnsupportedFeatureError and no ERROR in the binary's output."
}

build
mkdir -p "$ROOT/build"
DATA_DIR="$(mktemp -d)"
start_rabbitmq

start_binary first
[ -f "$DATA_DIR/notifications.db" ] || fail "The binary did not create its SQLite file."
echo "  ✓ The binary created $DATA_DIR/notifications.db."

entry="smoke-$$-$(date +%s)"
publish "$entry"
await_row "$entry"
echo "  ✓ GET /received shows $entry."
second_instance_refused
stop_binary

start_binary second
[ "$(rows_of "$entry")" = "1" ] || fail "After the restart GET /received does not show $entry once."
echo "  ✓ After the restart GET /received still shows $entry."

publish "$entry"
# Published after the duplicate: once it shows, the binary has handled the duplicate before it.
publish "$entry-after"
await_row "$entry-after"
[ "$(rows_of "$entry")" = "1" ] || fail "The same entry id published again shows twice."
echo "  ✓ The same entry id published again still shows once."
report_memory "after the probes"
stop_binary

check_output
echo "✓ Notifications native smoke test passed."
