#!/usr/bin/env bash
# Native image smoke test for StreamRune e-commerce demo.
# Builds a native binary for the chosen framework, starts it against an empty Postgres database and
# RabbitMQ, and probes it: health, the schema the binary created at startup, a command-to-read-model
# round trip, a dead-lettered command replayed through its sealed root, a read model larger than
# 1 MiB written and read back, an order fulfilled by its saga from OrderPlaced to COMPLETED, the
# inventory and storefront views that follow its reservation, and an order for more units than the
# inventory holds, which its saga cancels with the stock reason.
# It prints the binary's resident memory after startup and after the probes, for information.
# It then stops the binary with SIGTERM, waits for it to exit, prints its output, and fails the run
# when that output (startup, requests and shutdown) holds a GraalVM UnsupportedFeatureError or a class
# that did not initialize (ExceptionInInitializerError, NoClassDefFoundError).
#
# Usage:
#   ./scripts/native-image-smoke-test.sh [spring|quarkus|micronaut|all]
#
# Requires: Docker (for Postgres), a GraalVM based on JDK 25.0.3 or later on PATH (README, "GraalVM
# Native Image"), curl.
# The binary's output goes to build/native-smoke-<framework>-app.log and is printed after it stops.
#
# SMOKE_PG_CONTAINER=<name-or-id> reuses an already-running Postgres container published on
# localhost:5433 (CI passes its `postgres` service container) instead of starting and removing
# its own. Its streamrune_ecommerce database must be empty: every binary has to create the schema
# itself, so a reused container supports one framework per run (`all` is refused).
# SMOKE_RABBIT_CONTAINER=<name-or-id> does the same for the RabbitMQ broker on localhost:5672
# that all three binaries need.
# SMOKE_SKIP_BUILD=1 smoke-tests the binary an earlier step already built instead of building the
# native image again.

set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
RESULTS=()
FAILED=0
PG_CONTAINER="${SMOKE_PG_CONTAINER:-sr-smoke-pg}"
PG_EXTERNAL="${SMOKE_PG_CONTAINER:+1}"  # set when the caller owns the container (never removed)
PG_PORT=5433  # non-standard to avoid clashing with local Postgres
RABBIT_CONTAINER="${SMOKE_RABBIT_CONTAINER:-sr-smoke-rabbit}"
RABBIT_EXTERNAL="${SMOKE_RABBIT_CONTAINER:+1}"
RABBIT_STARTED=""

# ── helpers ──────────────────────────────────────────────────────────────────

cleanup() {
  local pid_file="$ROOT/build/native-smoke-pid"
  if [ -f "$pid_file" ]; then
    local pid
    pid=$(<"$pid_file")
    kill "$pid" 2>/dev/null || true
    rm -f "$pid_file"
  fi
  if [ -z "$PG_EXTERNAL" ]; then
    docker rm -f "$PG_CONTAINER" 2>/dev/null || true
  fi
  if [ -n "$RABBIT_STARTED" ]; then
    docker rm -f "$RABBIT_CONTAINER" 2>/dev/null || true
    RABBIT_STARTED=""
  fi
}
trap cleanup EXIT

start_rabbitmq() {
  # The apps start without a broker: each app's outbox publisher (LazyRabbitMqOutboxPublisher, wired
  # by RabbitMqConfig#outboxPublisher, RabbitMqProducer#outboxPublisher and
  # RabbitMqFactory#outboxPublisher) connects on its first publish. The smoke test starts one on
  # localhost:5672 so that the binary's publisher connects and publishes the outbox entries its
  # checks write: the run fails on any UnsupportedFeatureError in the binary's output, the
  # amqp-client's included.
  if [ -n "$RABBIT_EXTERNAL" ]; then
    echo "▶ Using the running RabbitMQ container $RABBIT_CONTAINER (port 5672) …"
  else
    echo "▶ Starting RabbitMQ on port 5672 …"
    docker rm -f "$RABBIT_CONTAINER" 2>/dev/null || true
    docker run -d --name "$RABBIT_CONTAINER" -p 5672:5672 rabbitmq:4-management-alpine >/dev/null
    RABBIT_STARTED=1
  fi
  # Readiness from the broker's own log, not `docker exec rabbitmq-diagnostics`: run as root before
  # the broker has written its Erlang cookie, the CLI creates a root-owned cookie the broker can
  # then not read (eacces), and the broker crashes on start.
  for i in $(seq 1 90); do
    if docker logs "$RABBIT_CONTAINER" 2>&1 | grep -q 'Server startup complete'; then
      echo "  RabbitMQ ready."
      return 0
    fi
    sleep 1
  done
  echo "  ✗ RabbitMQ failed to start."
  return 1
}

start_postgres() {
  if [ -n "$PG_EXTERNAL" ]; then
    echo "▶ Using the running Postgres container $PG_CONTAINER (port $PG_PORT) …"
  else
    echo "▶ Starting Postgres on port $PG_PORT …"
    docker rm -f "$PG_CONTAINER" 2>/dev/null || true
    docker run -d --name "$PG_CONTAINER" \
      -e POSTGRES_DB=streamrune_ecommerce \
      -e POSTGRES_USER=postgres \
      -e POSTGRES_PASSWORD=postgres \
      -p "$PG_PORT":5432 \
      postgres:17 >/dev/null
  fi

  # Wait for the server on TCP. The postgres image first runs a temporary server for its init
  # phase, on the Unix socket only, and then restarts; a readiness check over the socket could
  # answer during that phase and let the binary connect into the restart.
  for i in $(seq 1 30); do
    if docker exec "$PG_CONTAINER" pg_isready -h 127.0.0.1 -U postgres >/dev/null 2>&1; then
      echo "  Postgres ready."
      # The binary must find an empty database: it creates the schema itself at startup, and
      # schema_smoke below requires that it did.
      local tables
      if ! tables=$(pg_sql "SELECT count(*) FROM pg_tables WHERE schemaname = 'public'"); then
        echo "  ✗ Could not query the streamrune_ecommerce database."
        return 1
      fi
      if [ "$tables" != "0" ]; then
        echo "  ✗ The streamrune_ecommerce database already holds $tables table(s); it must be empty."
        return 1
      fi
      return 0
    fi
    sleep 1
  done
  echo "  ✗ Postgres failed to start."
  return 1
}

wait_for_health() {
  local url="$1"
  local timeout="${2:-60}"
  echo "  Waiting for $url (${timeout}s timeout) …"
  for i in $(seq 1 "$timeout"); do
    if curl -sf "$url" >/dev/null 2>&1; then
      echo "  ✓ Health check passed (${i}s)."
      return 0
    fi
    sleep 1
  done
  echo "  ✗ Health check timed out after ${timeout}s."
  return 1
}

schema_smoke() {
  # The database was empty when the binary started, so every table it now holds was created by the
  # binary: the framework's event store factory applies its event-store and crypto migration series
  # at startup (streamrune.event-store.schema.auto-initialize=true), and the default read-model
  # store applies the read-model series (streamrune.read-model.schema.auto-initialize, which
  # follows the event-store switch when unset). In a native image that only works when the
  # migration scripts were registered as resources at build time. Each series records its baseline
  # in its own Flyway history table; one table of each series is checked too.
  echo "  Checking the schema the binary created …"
  local applied
  for history in flyway_schema_history_streamrune flyway_schema_history_crypto \
      flyway_schema_history_readmodel; do
    if ! applied=$(pg_sql "SELECT count(*) FROM $history WHERE success AND script LIKE 'V001%'" 2>/dev/null) \
        || [ "$applied" != "1" ]; then
      echo "  ✗ $history does not record the applied baseline (got: ${applied:-no such table})."
      return 1
    fi
  done
  local present
  present=$(pg_sql "SELECT count(*) FROM pg_tables WHERE schemaname = 'public'
      AND tablename IN ('event_stream', 'encryption_keys', 'readmodel_checkpoint')")
  if [ "$present" != "3" ]; then
    echo "  ✗ event_stream, encryption_keys and readmodel_checkpoint are not all present (found $present of 3)."
    return 1
  fi
  echo "  ✓ The binary created the event-store, crypto and read-model schema on the empty database."
  return 0
}

functional_smoke() {
  # Full CQRS round-trip against the running native binary: POST a product command,
  # then poll the read model until the projection exposes it. Proves the whole path
  # works in the native image — HTTP dispatch, JSON codec, event-store append,
  # projection runner, query read, response serialization — not just that the
  # process is alive (which is all the health check proves).
  local base="$1"
  local pid="smoke-$$-$(date +%s)"
  echo "  Running CQRS round-trip (product $pid) …"

  local code
  code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$base/api/products" \
    -H 'Content-Type: application/json' \
    -H 'X-User-Role: ADMIN' -H 'X-User-Id: smoke' \
    -d "{\"productId\":\"$pid\",\"name\":\"SmokeWidget\",\"description\":\"smoke\",\"category\":\"Smoke\",\"price\":9.99}")
  if [[ ! "$code" =~ ^2 ]]; then
    echo "  ✗ POST /api/products returned $code"
    return 1
  fi

  for i in $(seq 1 20); do
    if curl -s "$base/api/products/$pid" | grep -q "SmokeWidget"; then
      echo "  ✓ Read model exposed the product after POST (${i}s)."
      return 0
    fi
    sleep 1
  done
  echo "  ✗ Read model never exposed product $pid (projection path broken)."
  return 1
}

pg_sql() {
  # One SQL statement against the smoke database; prints unaligned, tuples-only output.
  docker exec -i "$PG_CONTAINER" psql -v ON_ERROR_STOP=1 -U postgres -d streamrune_ecommerce \
    -tAq -c "$1"
}

dlq_sealed_root_replay_smoke() {
  # Sealed command-root probe. The command bus names every command of its deciders' sealed ROOTS
  # (InventoryCommand, ...) when it is built, expanding each with Class#getPermittedSubclasses(),
  # and the dead-letter retry runner reads an entry's command name (ReceiveShipment) back through
  # the bus's names. A native image answers that call only for a root registered for reflection;
  # for any other sealed root it reports isSealed() == true with NO permitted subclasses, and the
  # framework refuses such a root at startup. This proves the expansion in the binary: dead-letter
  # a ReceiveShipment (named only through its root, InventoryCommand), replay it through the admin
  # endpoint, and require the replay to have run — the entry is discarded and the inventory stream
  # holds the ShipmentReceived event. An unknown name would answer 503 UNKNOWN_COMMAND_TYPE and
  # leave the entry in place; a root the image cannot walk stops the binary at startup. The entry
  # carries an idempotency key, as one the bus writes for a keyed request does: the inbox
  # deduplicates its replay, so a plain retry replays it (an unkeyed entry answers 409 until the
  # operator adds ?force=true).
  local base="$1"
  local pid="dlq-smoke-$$-$(date +%s)"
  local cid="$pid-cmd"
  echo "  Running sealed-root DLQ replay probe (command $cid) …"

  if ! pg_sql "INSERT INTO dead_letter_queue (command_id, command_type, payload, aggregate_type,
        aggregate_id, error_type, error_message, attempts, first_attempt_at, user_id,
        idempotency_key)
      VALUES ('$cid',
        'ReceiveShipment',
        '{\"productId\":\"$pid\",\"quantity\":7}', 'inventory', '$pid',
        'java.lang.IllegalStateException', 'native smoke probe', 3, NOW(), 'smoke',
        'smoke|$cid')" >/dev/null; then
    echo "  ✗ Could not insert the dead-letter entry."
    return 1
  fi

  # The retry endpoint is a mutating admin endpoint: it answers 403 unless the caller is an ADMIN,
  # an identity (X-User-Id) together with the ADMIN role (X-User-Role), both of which the demo
  # reads from the request headers (its trusted-gateway stand-in, see AdminController).
  local code
  code=$(curl -s -o /dev/null -w '%{http_code}' -X POST -H 'X-User-Id: smoke' -H 'X-User-Role: ADMIN' \
    "$base/api/admin/dead-letters/$cid/retry")
  if [ "$code" != "200" ]; then
    echo "  ✗ POST /api/admin/dead-letters/$cid/retry returned $code"
    return 1
  fi

  local left events
  left=$(pg_sql "SELECT count(*) FROM dead_letter_queue WHERE command_id = '$cid'")
  events=$(pg_sql "SELECT count(*) FROM event_stream
      WHERE aggregate_type = 'inventory' AND aggregate_id = '$pid'
        AND event_type = 'ShipmentReceived'")
  if [ "$left" != "0" ] || [ "$events" != "1" ]; then
    echo "  ✗ Replay did not run: entry left=$left, ShipmentReceived events=$events."
    pg_sql "SELECT 'dlq_attempts=' || dlq_attempts FROM dead_letter_queue
        WHERE command_id = '$cid'" || true
    return 1
  fi

  # The event explorer reads the same stream by its two key parts. It returns event payloads, so
  # it answers only to an ADMIN.
  local body
  body=$(curl -s -H 'X-User-Id: smoke' -H 'X-User-Role: ADMIN' "$base/api/events/inventory/$pid")
  if ! printf '%s' "$body" | grep -q '"aggregateType":"inventory"'; then
    echo "  ✗ GET /api/events/inventory/$pid did not return the typed stream: $body"
    return 1
  fi
  echo "  ✓ Dead-lettered ReceiveShipment resolved through its sealed root and replayed."
  return 0
}

large_read_model_smoke() {
  # A read model larger than 1 MiB, written over HTTP and read back. Netty 4.2 (the Micronaut
  # server) does not pool a buffer above 1 MiB: it allocates it on its own and frees it as soon as
  # the request or response is done with it, and on Java 25 it frees it through
  # Arena.ofShared().close(). A GraalVM native image supports that call only when built with
  # -H:+SharedArenaSupport; without it the free throws UnsupportedFeatureError on the event loop and
  # the memory is never returned. Without the option the Micronaut binary answered this POST with
  # 500 (Micronaut's request-body composition hid the arena error behind an
  # IllegalReferenceCountException). Where such an exchange still succeeds, the output scan after
  # the binary stops catches the error. Either way the path runs while the application serves
  # requests, not only when its event loops free their buffers at shutdown.
  local base="$1"
  local pid="big-smoke-$$-$(date +%s)"
  local body="$ROOT/build/native-smoke-big-body.json"
  local min_bytes=1572864  # 1.5 MiB of description
  echo "  Running large read-model probe (product $pid, 1.5 MiB description) …"
  {
    printf '{"productId":"%s","name":"BigWidget","description":"' "$pid"
    head -c "$min_bytes" /dev/zero | tr '\0' 'x'
    printf '","category":"Smoke","price":1.00}'
  } > "$body"

  local code
  code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$base/api/products" \
    -H 'Content-Type: application/json' \
    -H 'X-User-Role: ADMIN' -H 'X-User-Id: smoke' \
    --data-binary "@$body")
  rm -f "$body"
  if [[ ! "$code" =~ ^2 ]]; then
    echo "  ✗ POST /api/products (1.5 MiB body) returned $code"
    return 1
  fi

  local size
  for i in $(seq 1 20); do
    size=$(curl -s -o /dev/null -w '%{size_download}' "$base/api/products/$pid")
    if [ "${size%.*}" -gt "$min_bytes" ]; then
      echo "  ✓ Read model returned the product, ${size%.*} bytes (${i}s)."
      return 0
    fi
    sleep 1
  done
  echo "  ✗ Read model never returned the 1.5 MiB product $pid (last size: ${size:-none})."
  return 1
}

saga_origin_smoke() {
  # A fulfillment from the placed order to its confirmation. The command bus stores a saga origin
  # (saga type, saga id, hop) in the metadata of every event a saga's command produced; the saga
  # subscription reads it back and routes the event by it; the payment process manager carries it
  # onto its capture command with StreamRuneContext.continuing. In a native image the origin is a
  # record Jackson writes and reads by reflection (the framework registers it): if it were not
  # written or not read, the replies would reach no saga and the saga would stay where its first
  # command left it. COMPLETED proves the whole chain, and the stored PaymentCaptured shows the
  # origin one hop from the saga. The last check sends a correlation id in the form saga dispatch
  # binds, which the request filter answers with 400.
  local base="$1"
  local pid="saga-smoke-$$-$(date +%s)"
  local oid="$pid-order"
  echo "  Running fulfillment saga probe (order $oid) …"

  local code
  # The catalogue prices the order: the product is created first, then stocked.
  code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$base/api/products" \
    -H 'Content-Type: application/json' \
    -H 'X-User-Role: ADMIN' -H 'X-User-Id: smoke' \
    -d "{\"productId\":\"$pid\",\"name\":\"SagaWidget\",\"description\":\"smoke\",\"category\":\"Smoke\",\"price\":9.99}")
  if [[ ! "$code" =~ ^2 ]]; then
    echo "  ✗ POST /api/products returned $code"
    return 1
  fi
  code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$base/api/inventory/$pid/receive" \
    -H 'Content-Type: application/json' \
    -H 'X-User-Role: ADMIN' -H 'X-User-Id: smoke' \
    -d '{"quantity":5}')
  if [[ ! "$code" =~ ^2 ]]; then
    echo "  ✗ POST /api/inventory/$pid/receive returned $code"
    return 1
  fi
  code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$base/api/orders" \
    -H 'Content-Type: application/json' \
    -H 'X-User-Role: CUSTOMER' -H 'X-User-Id: smoke-customer' \
    -d "{\"orderId\":\"$oid\",\"customerId\":\"smoke-customer\",\"lines\":[{\"productId\":\"$pid\",\"quantity\":1}]}")
  if [[ ! "$code" =~ ^2 ]]; then
    echo "  ✗ POST /api/orders returned $code"
    return 1
  fi

  local saga=""
  for i in $(seq 1 30); do
    saga=$(curl -s -H 'X-User-Id: smoke' -H 'X-User-Role: ADMIN' \
      "$base/api/saga/fulfillments/fulfillment-$oid")
    if printf '%s' "$saga" | grep -q '"fulfillmentStatus":"COMPLETED"'; then
      break
    fi
    saga=""
    sleep 1
  done
  if [ -z "$saga" ]; then
    echo "  ✗ The saga fulfillment-$oid did not reach COMPLETED within 30s."
    pg_sql "SELECT aggregate_type || ':' || event_type || ' origin=' || coalesce(metadata->>'sagaOrigin', 'none')
        FROM event_stream WHERE aggregate_id IN ('$oid', 'pay-$oid', '$pid') ORDER BY global_offset" || true
    return 1
  fi

  local origin
  origin=$(pg_sql "SELECT (metadata->'sagaOrigin'->>'sagaId') || ' hop ' || (metadata->'sagaOrigin'->>'hop')
      || ' ' || (metadata->>'correlationId')
      FROM event_stream WHERE aggregate_type = 'payment' AND aggregate_id = 'pay-$oid'
        AND event_type = 'PaymentCaptured'")
  if [ "$origin" != "fulfillment-$oid hop 1 streamrune:saga:order-fulfillment:fulfillment-$oid" ]; then
    echo "  ✗ PaymentCaptured does not carry the saga's origin one hop on (got: ${origin:-none})."
    return 1
  fi

  code=$(curl -s -o /dev/null -w '%{http_code}' -H "X-Correlation-Id: streamrune:saga:order-fulfillment:fulfillment-$oid" \
    "$base/api/products")
  if [ "$code" != "400" ]; then
    echo "  ✗ A request with a reserved X-Correlation-Id was answered $code, not 400."
    return 1
  fi
  echo "  ✓ Saga fulfillment-$oid completed (${i}s); PaymentCaptured carries its origin; a reserved correlation id is refused."

  # The inventory read model and the storefront follow the order's reservation: 5 received, 1
  # reserved. Both views are records the binary serializes by reflection.
  local inventory="" product=""
  for i in $(seq 1 20); do
    inventory=$(curl -s -H 'X-User-Id: smoke' -H 'X-User-Role: ADMIN' "$base/api/inventory/$pid")
    product=$(curl -s "$base/api/products/$pid")
    if printf '%s' "$inventory" | grep -q '"productName":"SagaWidget"' \
        && printf '%s' "$inventory" | grep -Eq '"available":4[,}]' \
        && printf '%s' "$inventory" | grep -Eq '"reserved":1[,}]' \
        && printf '%s' "$product" | grep -q '"availability":"LOW_STOCK"'; then
      break
    fi
    inventory=""
    sleep 1
  done
  if [ -z "$inventory" ]; then
    echo "  ✗ The inventory or the storefront of $pid did not follow the reservation within 20s."
    echo "    inventory: $(curl -s -H 'X-User-Id: smoke' -H 'X-User-Role: ADMIN' "$base/api/inventory/$pid")"
    echo "    product:   $product"
    return 1
  fi
  echo "  ✓ The inventory of $pid shows the reservation and the storefront shows it low in stock."

  # The customer's order list is one page, an OrderPage the binary serializes by reflection. The
  # order read model follows the saga by a poll of its projection.
  local orders=""
  for i in $(seq 1 20); do
    orders=$(curl -s -H 'X-User-Role: CUSTOMER' -H 'X-User-Id: smoke-customer' \
      "$base/api/orders?page=0&size=1")
    if printf '%s' "$orders" | grep -qF "\"orderId\":\"$oid\"" \
        && printf '%s' "$orders" | grep -q '"page":0' \
        && printf '%s' "$orders" | grep -q '"size":1' \
        && printf '%s' "$orders" | grep -Eq '"total":[1-9]' \
        && printf '%s' "$orders" | grep -q '"hasNext":'; then
      break
    fi
    orders=""
    sleep 1
  done
  if [ -z "$orders" ]; then
    echo "  ✗ GET /api/orders?page=0&size=1 did not answer a page holding $oid within 20s."
    echo "    orders: $(curl -s -H 'X-User-Role: CUSTOMER' -H 'X-User-Id: smoke-customer' "$base/api/orders?page=0&size=1")"
    return 1
  fi
  code=$(curl -s -o /dev/null -w '%{http_code}' -H 'X-User-Role: CUSTOMER' -H 'X-User-Id: smoke-customer' \
    "$base/api/orders?size=101")
  if [ "$code" != "400" ]; then
    echo "  ✗ GET /api/orders?size=101 was answered $code, not 400."
    return 1
  fi
  echo "  ✓ The customer's order list is a page holding $oid; a size over 100 is refused."

  # The cancellation of the completed order is undone by the order cancellation process manager:
  # its stock is released and its payment refunded. In a native image the process manager's
  # commands and the events they store are records Jackson writes and reads by reflection. The
  # customer's access is checked against the order's read-model row, which may follow the saga by
  # a poll: until it is there, the cancellation is answered 403.
  for i in $(seq 1 20); do
    code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$base/api/orders/$oid/cancel" \
      -H 'Content-Type: application/json' \
      -H 'X-User-Role: CUSTOMER' -H 'X-User-Id: smoke-customer' \
      -d '{"reason":"smoke cancel"}')
    if [ "$code" != "403" ]; then
      break
    fi
    sleep 1
  done
  if [[ ! "$code" =~ ^2 ]]; then
    echo "  ✗ POST /api/orders/$oid/cancel returned $code"
    return 1
  fi
  local undone=""
  for i in $(seq 1 30); do
    undone=$(pg_sql "SELECT count(*) FROM event_stream
        WHERE (aggregate_type = 'payment' AND aggregate_id = 'pay-$oid' AND event_type = 'PaymentRefunded')
           OR (aggregate_type = 'inventory' AND aggregate_id = '$pid' AND event_type = 'StockReleased')")
    if [ "$undone" = "2" ]; then
      break
    fi
    sleep 1
  done
  if [ "$undone" != "2" ]; then
    echo "  ✗ The cancellation of $oid was not undone within 30s (PaymentRefunded and StockReleased)."
    pg_sql "SELECT aggregate_type || ':' || event_type FROM event_stream
        WHERE aggregate_id IN ('$oid', 'pay-$oid', '$pid') ORDER BY global_offset" || true
    return 1
  fi
  echo "  ✓ The cancellation of $oid refunded its payment and released its stock (${i}s)."
  return 0
}

over_order_smoke() {
  # An order for more units than the inventory holds is accepted and then cancelled by its saga:
  # the inventory records StockReservationRefused instead of a reservation, the saga moves to
  # CANCELLING with the refusal's reason, its CancelOrder stores OrderCancelled, and the saga ends
  # FAILED. In a native image the new event, the saga state's cancellationReason and the order
  # view's reason are records Jackson writes and reads by reflection: a missing registration leaves
  # the saga waiting at its reservation step or the reason empty. The order's customer reads the
  # reason, which names the units asked for and not the units the inventory holds.
  local base="$1"
  local pid="over-smoke-$$-$(date +%s)"
  local oid="$pid-order"
  local reason="Insufficient stock for $pid: requested 3"
  echo "  Running over-order probe (order $oid, 3 units of 2) …"

  local code
  code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$base/api/products" \
    -H 'Content-Type: application/json' \
    -H 'X-User-Role: ADMIN' -H 'X-User-Id: smoke' \
    -d "{\"productId\":\"$pid\",\"name\":\"ScarceWidget\",\"description\":\"smoke\",\"category\":\"Smoke\",\"price\":4.99}")
  if [[ ! "$code" =~ ^2 ]]; then
    echo "  ✗ POST /api/products returned $code"
    return 1
  fi
  code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$base/api/inventory/$pid/receive" \
    -H 'Content-Type: application/json' \
    -H 'X-User-Role: ADMIN' -H 'X-User-Id: smoke' \
    -d '{"quantity":2}')
  if [[ ! "$code" =~ ^2 ]]; then
    echo "  ✗ POST /api/inventory/$pid/receive returned $code"
    return 1
  fi
  code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$base/api/orders" \
    -H 'Content-Type: application/json' \
    -H 'X-User-Role: CUSTOMER' -H 'X-User-Id: smoke-customer' \
    -d "{\"orderId\":\"$oid\",\"customerId\":\"smoke-customer\",\"lines\":[{\"productId\":\"$pid\",\"quantity\":3}]}")
  if [[ ! "$code" =~ ^2 ]]; then
    echo "  ✗ POST /api/orders returned $code (an over-order is accepted, then cancelled by its saga)"
    return 1
  fi

  # The saga captures the payment first and reserves afterwards, and the cancellation is one hop
  # more than a completion: it gets longer than the completed saga of the probe before.
  local saga=""
  for i in $(seq 1 45); do
    saga=$(curl -s -H 'X-User-Id: smoke' -H 'X-User-Role: ADMIN' \
      "$base/api/saga/fulfillments/fulfillment-$oid")
    if printf '%s' "$saga" | grep -q '"fulfillmentStatus":"FAILED"' \
        && printf '%s' "$saga" | grep -qF "\"cancellationReason\":\"$reason\""; then
      break
    fi
    saga=""
    sleep 1
  done
  if [ -z "$saga" ]; then
    echo "  ✗ The saga fulfillment-$oid did not end FAILED with the stock reason within 45s."
    echo "    saga: $(curl -s -H 'X-User-Id: smoke' -H 'X-User-Role: ADMIN' "$base/api/saga/fulfillments/fulfillment-$oid")"
    pg_sql "SELECT aggregate_type || ':' || event_type FROM event_stream
        WHERE aggregate_id IN ('$oid', 'pay-$oid', '$pid') ORDER BY global_offset" || true
    return 1
  fi

  local stored
  stored=$(pg_sql "SELECT count(*) FILTER (WHERE event_type = 'StockReservationRefused') || '/'
        || count(*) FILTER (WHERE event_type = 'StockReserved')
      FROM event_stream WHERE aggregate_type = 'inventory' AND aggregate_id = '$pid'")
  if [ "$stored" != "1/0" ]; then
    echo "  ✗ The inventory of $pid holds refusals/reservations $stored, not 1/0."
    return 1
  fi

  # The customer's read of the order follows the saga by a poll of the orders projection; until
  # the row is there, the read is answered 403.
  local order=""
  for i in $(seq 1 20); do
    order=$(curl -s -H 'X-User-Role: CUSTOMER' -H 'X-User-Id: smoke-customer' "$base/api/orders/$oid")
    if printf '%s' "$order" | grep -q '"status":"CANCELLED"' \
        && printf '%s' "$order" | grep -qF "\"reason\":\"$reason\""; then
      break
    fi
    order=""
    sleep 1
  done
  if [ -z "$order" ]; then
    echo "  ✗ The order $oid did not read CANCELLED with the stock reason within 20s."
    echo "    order: $(curl -s -H 'X-User-Role: CUSTOMER' -H 'X-User-Id: smoke-customer' "$base/api/orders/$oid")"
    return 1
  fi
  echo "  ✓ The over-order $oid was cancelled by its saga (FAILED) with \"$reason\"; nothing was reserved."
  return 0
}

stop_binary() {
  # SIGTERM, then wait for the process to exit, so its shutdown runs and logs before the output is
  # scanned (the Micronaut binary's Netty event loops free their pooled direct buffers there); after
  # 30 s, SIGKILL.
  local pid_file="$ROOT/build/native-smoke-pid"
  [ -f "$pid_file" ] || return 0
  local pid
  pid=$(<"$pid_file")
  kill "$pid" 2>/dev/null || true
  for i in $(seq 1 30); do
    kill -0 "$pid" 2>/dev/null || break
    sleep 1
  done
  if kill -0 "$pid" 2>/dev/null; then
    echo "  ✗ The binary did not exit 30s after SIGTERM; killing it."
    kill -9 "$pid" 2>/dev/null || true
  fi
  wait "$pid" 2>/dev/null || true
  rm -f "$pid_file"
}

report_memory() {
  # Prints the running binary's resident memory, for information only: it never fails the run. On
  # Linux "private" is the anonymous part (heap, stacks, native allocations); the rest of the
  # resident memory is the binary's file, which the kernel shares and can drop.
  local fw="$1" moment="$2" pid line
  pid=$(cat "$ROOT/build/native-smoke-pid" 2>/dev/null) || return 0
  if [ -r "/proc/$pid/status" ]; then
    line=$(awk '/^(VmRSS|RssAnon|VmHWM):/ { kb[$1] = $2 }
      END { printf "%.0f MiB resident, %.0f MiB private, %.0f MiB peak",
              kb["VmRSS:"] / 1024, kb["RssAnon:"] / 1024, kb["VmHWM:"] / 1024 }' "/proc/$pid/status" 2>/dev/null) || return 0
  else
    line=$(ps -o rss= -p "$pid" 2>/dev/null | awk '{ printf "%.0f MiB resident", $1 / 1024 }') || return 0
  fi
  echo "  ℹ $fw memory $moment: $line"
  if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
    echo "- $fw memory $moment: $line" >> "$GITHUB_STEP_SUMMARY" || true
  fi
  return 0
}

probe_and_stop() {
  # Runs every probe against the started binary, stops it, prints and scans its output, and
  # records the framework's result.
  local fw="$1" health_url="$2" base="$3" app_log="$4"
  local outcome="PASS"
  local detail="health + schema created at startup + CQRS round-trip + sealed-root DLQ replay + 1.5 MiB read model + fulfillment saga + over-order cancelled + clean output"
  if ! wait_for_health "$health_url"; then
    outcome="FAIL"; detail="health check timeout"
  elif report_memory "$fw" "after startup" && ! schema_smoke; then  # report_memory returns 0
    outcome="FAIL"; detail="the binary did not create the schema"
  elif ! functional_smoke "$base"; then
    outcome="FAIL"; detail="CQRS round-trip failed"
  elif ! dlq_sealed_root_replay_smoke "$base"; then
    outcome="FAIL"; detail="sealed-root DLQ replay failed"
  elif ! large_read_model_smoke "$base"; then
    outcome="FAIL"; detail="large read-model probe failed"
  elif ! saga_origin_smoke "$base"; then
    outcome="FAIL"; detail="fulfillment saga probe failed"
  elif ! over_order_smoke "$base"; then
    outcome="FAIL"; detail="over-order probe failed"
  else
    report_memory "$fw" "after the probes"
  fi

  stop_binary
  echo "  ── $fw binary output ($app_log) ──"
  sed 's/^/  | /' "$app_log"
  echo "  ── end of $fw binary output ──"

  # Each of these errors is a native-image gap a request or the shutdown ran into, even when every
  # probe above answered as expected: a GraalVM feature the image lacks, or a class whose static
  # initializer fails, for example on a reflective read the image has no metadata for.
  local gap='UnsupportedFeatureError|ExceptionInInitializerError|NoClassDefFoundError'
  if grep -qE "$gap" "$app_log"; then
    echo "  ✗ The binary's output holds a native-image error:"
    grep -m 3 -E "$gap|^Caused by" "$app_log" | sed 's/^/    /'
    if [ "$outcome" = "PASS" ]; then
      detail="native-image error in the binary's output"
    else
      detail="$detail; native-image error in the binary's output"
    fi
    outcome="FAIL"
  else
    echo "  ✓ No native-image error in the binary's output (startup, requests, shutdown)."
  fi
  record "$fw" "$outcome" "$detail"
}

record() {
  local fw="$1" status="$2" detail="${3:-}"
  if [ "$status" = "PASS" ]; then
    RESULTS+=("✓ $fw: PASS${detail:+ ($detail)}")
  else
    RESULTS+=("✗ $fw: FAIL${detail:+ — $detail}")
    FAILED=$((FAILED + 1))
  fi
}

# ── framework runners ────────────────────────────────────────────────────────

smoke_spring() {
  echo ""
  echo "═══════════════════════════════════════════════"
  echo " Spring Boot native image"
  echo "═══════════════════════════════════════════════"

  start_postgres
  if ! start_rabbitmq; then
    record "spring" "FAIL" "RabbitMQ did not start"
    cleanup
    return
  fi

  if [ "${SMOKE_SKIP_BUILD:-}" = "1" ]; then
    echo "▶ Reusing the native image built by an earlier step (SMOKE_SKIP_BUILD=1) …"
  else
    echo "▶ Building native image (this takes a few minutes) …"
    if ! "$ROOT/gradlew" -p "$ROOT" \
        :spring-app:nativeCompile \
        -x test -x spotlessCheck --no-daemon; then
      record "spring" "FAIL" "nativeCompile failed"
      return
    fi
  fi

  local binary="$ROOT/spring-app/build/native/nativeCompile/spring-app"
  if [ ! -f "$binary" ]; then
    record "spring" "FAIL" "binary not found at $binary"
    return
  fi

  local app_log="$ROOT/build/native-smoke-spring-app.log"
  echo "▶ Starting native binary (output: $app_log) …"
  SPRING_DATASOURCE_URL="jdbc:postgresql://localhost:$PG_PORT/streamrune_ecommerce?socketTimeout=32" \
  SPRING_DATASOURCE_USERNAME=postgres \
  SPRING_DATASOURCE_PASSWORD=postgres \
    "$binary" > "$app_log" 2>&1 &
  echo $! > "$ROOT/build/native-smoke-pid"

  probe_and_stop "spring" "http://localhost:8080/actuator/health" "http://localhost:8080" "$app_log"
  cleanup
}

smoke_quarkus() {
  echo ""
  echo "═══════════════════════════════════════════════"
  echo " Quarkus native image"
  echo "═══════════════════════════════════════════════"

  start_postgres
  if ! start_rabbitmq; then
    record "quarkus" "FAIL" "RabbitMQ did not start"
    cleanup
    return
  fi

  if [ "${SMOKE_SKIP_BUILD:-}" = "1" ]; then
    echo "▶ Reusing the native image built by an earlier step (SMOKE_SKIP_BUILD=1) …"
  else
    echo "▶ Building native image (this takes a few minutes) …"
    if ! "$ROOT/gradlew" -p "$ROOT" \
        :quarkus-app:build \
        -Dquarkus.native.enabled=true \
        -Dquarkus.package.jar.enabled=false \
        -x test -x spotlessCheck --no-daemon; then
      record "quarkus" "FAIL" "native build failed"
      return
    fi
  fi

  local binary
  binary=$(find "$ROOT/quarkus-app/build" -name "*-runner" -type f 2>/dev/null | head -1)
  if [ -z "$binary" ]; then
    record "quarkus" "FAIL" "native runner binary not found"
    return
  fi

  local app_log="$ROOT/build/native-smoke-quarkus-app.log"
  echo "▶ Starting native binary (output: $app_log) …"
  QUARKUS_DATASOURCE_JDBC_URL="jdbc:postgresql://localhost:$PG_PORT/streamrune_ecommerce?socketTimeout=32" \
  QUARKUS_DATASOURCE_USERNAME=postgres \
  QUARKUS_DATASOURCE_PASSWORD=postgres \
    "$binary" > "$app_log" 2>&1 &
  echo $! > "$ROOT/build/native-smoke-pid"

  probe_and_stop "quarkus" "http://localhost:8082/q/health" "http://localhost:8082" "$app_log"
  cleanup
}

smoke_micronaut() {
  echo ""
  echo "═══════════════════════════════════════════════"
  echo " Micronaut native image"
  echo "═══════════════════════════════════════════════"

  start_postgres
  if ! start_rabbitmq; then
    record "micronaut" "FAIL" "RabbitMQ did not start"
    cleanup
    return
  fi

  if [ "${SMOKE_SKIP_BUILD:-}" = "1" ]; then
    echo "▶ Reusing the native image built by an earlier step (SMOKE_SKIP_BUILD=1) …"
  else
    echo "▶ Building native image (this takes a few minutes) …"
    if ! "$ROOT/gradlew" -p "$ROOT" \
        :micronaut-app:nativeCompile \
        -x test -x spotlessCheck --no-daemon; then
      record "micronaut" "FAIL" "nativeCompile failed"
      return
    fi
  fi

  local binary="$ROOT/micronaut-app/build/native/nativeCompile/micronaut-app"
  if [ ! -f "$binary" ]; then
    record "micronaut" "FAIL" "binary not found at $binary"
    return
  fi

  local app_log="$ROOT/build/native-smoke-micronaut-app.log"
  echo "▶ Starting native binary (output: $app_log) …"
  DATASOURCES_DEFAULT_URL="jdbc:postgresql://localhost:$PG_PORT/streamrune_ecommerce?socketTimeout=32" \
  DATASOURCES_DEFAULT_USERNAME=postgres \
  DATASOURCES_DEFAULT_PASSWORD=postgres \
    "$binary" > "$app_log" 2>&1 &
  echo $! > "$ROOT/build/native-smoke-pid"

  probe_and_stop "micronaut" "http://localhost:8081/health" "http://localhost:8081" "$app_log"
  cleanup
}

# ── main ─────────────────────────────────────────────────────────────────────

TARGET="${1:-all}"

mkdir -p "$ROOT/build"

case "$TARGET" in
  spring)    smoke_spring ;;
  quarkus)   smoke_quarkus ;;
  micronaut) smoke_micronaut ;;
  all)
    if [ -n "$PG_EXTERNAL" ]; then
      echo "SMOKE_PG_CONTAINER supports one framework per run (each binary needs an empty database); pass spring, quarkus or micronaut."
      exit 1
    fi
    smoke_spring
    smoke_quarkus
    smoke_micronaut
    ;;
  *)
    echo "Usage: $0 [spring|quarkus|micronaut|all]"
    exit 1
    ;;
esac

echo ""
echo "═══════════════════════════════════════════════"
echo " Results"
echo "═══════════════════════════════════════════════"
for r in "${RESULTS[@]}"; do
  echo "  $r"
done

if [ "$FAILED" -gt 0 ]; then
  echo ""
  echo "  $FAILED framework(s) failed."
  exit 1
else
  echo ""
  echo "  All passed."
  exit 0
fi
