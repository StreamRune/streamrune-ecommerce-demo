# StreamRune E-Commerce Demo

A complete CQRS/ES e-commerce application built with StreamRune, demonstrating the framework across three runtimes: Spring Boot, Micronaut, and Quarkus. It implements five aggregates (Product, Order, Customer, Payment, Inventory) with full command handling, event sourcing, projections, sagas, and 17+ infrastructure features.

## Architecture

The demo follows a strict CQRS/ES (Command Query Responsibility Segregation / Event Sourcing) architecture. Write operations flow through Deciders that validate commands against aggregate state and emit domain events. Events are persisted to a PostgreSQL-backed event store and projected into read-model views for queries.

```
Command ──► Decider ──► Events ──► Event Store
                                       │
                                       ▼
                                  Projection ──► Read Model (Views)
                                       │
                                       ▼
                                  Query API
```

All domain logic is framework-agnostic. The three application modules (Spring Boot, Micronaut, Quarkus) provide only the HTTP transport and dependency wiring, sharing the same domain, commands, queries, and projections code.

## Modules

| Module | Description |
|--------|-------------|
| `domain/` | Events, commands, aggregate state, value types |
| `commands/` | Decider implementations -- pure domain logic, no I/O |
| `queries/` | Read-model DTOs (`ProductView`, `OrderView`, `CustomerView`, `InventoryView`) and the access rule for a customer's data (`OwnerOrAdminAccess`, `OwnerOrAdminStreamAccess`) |
| `projections/` | Event-to-view projectors (`ProductProjection`, `OrderProjection`, `CustomerProjection`, `InventoryProjection`) and the customer and order reads as one caller may see them (`OwnerOrAdminQueries`) |
| `spring-app/` | Spring Boot 4 REST application (port 8080) |
| `micronaut-app/` | Micronaut REST application (port 8081) |
| `quarkus-app/` | Quarkus REST application (port 8082) |
| `notifications-service/` | Separate Quarkus service on StreamRune's SQLite backend: it consumes the integration events the outbox publishes to RabbitMQ and records each one once, in one SQLite file (port 8090; [Notifications service](#notifications-service)) |
| `frontend/` | Next.js frontend (port 3000) |

## Prerequisites

- Java 25, update 25.0.3 or later (with `--enable-preview`): on an earlier update a virtual thread can wake late from a timed wait ([JDK-8370887](https://bugs.openjdk.org/browse/JDK-8370887)), and a subscription can stand still without an error. On JDK 25 the Graal JIT is not supported with StreamRune: a GraalVM JDK must run with `-XX:-UseJVMCICompiler` (StreamRune's production guide, "Supported JVMs"). The build gives it (after `-XX:+UnlockExperimentalVMOptions`, so that every JDK 25 HotSpot build we ran accepts it) to every JVM that runs the applications or their tests — tests, `bootRun`, `run`, `quarkusDev` — so add it yourself only to a JVM you start on a GraalVM JDK outside Gradle, such as `java -jar` or an IDE run configuration
- Docker (for PostgreSQL, RabbitMQ and the full-stack demo). The demo runs PostgreSQL 17 — the oldest version StreamRune supports (it requires 17 or newer and refuses an older server at startup)
- GraalVM CE 25.5.5.0.3, based on JDK 25.0.5 (for native builds only)
- Nothing of the framework itself: the build downloads the StreamRune release that `gradle/libs.versions.toml` names from StreamRune's own Maven repository, `https://maven.streamrune.com`, which the root `build.gradle.kts` declares beside Maven Central
- Python 3.10 or later as `python3` on the `PATH` (`./gradlew test`, `build` and `quickCheck` run the soak harness's unit tests with it; the soak test itself, [docs/soak.md](docs/soak.md), needs it too)

## Quick Start (Docker Compose)

The fastest way to run the full stack:

```bash
./gradlew :spring-app:bootJar :notifications-service:quarkusBuild
docker compose up
```

The two images copy what the first command builds, the backend's JAR and the notifications service's Quarkus application (`notifications-service/build/quarkus-app/`), so run it again before `docker compose up --build` whenever the code changes. Compose starts five services:

| Service | Port | What it is |
|---------|------|------------|
| `postgres` | 5432 | PostgreSQL 17 with an empty `streamrune_ecommerce` database |
| `rabbitmq` | 5672, 15672 | RabbitMQ broker for the transactional outbox; management UI on 15672 (`guest`/`guest`) |
| `backend` | 8080 | The Spring Boot application |
| `notifications-service` | 8090 | Consumer of the integration events the backend publishes, on the JVM, with its SQLite file on the `notifications-data` volume. `GET /received` shows them to an `ADMIN`; `GET /health` is open and carries no body |
| `frontend` | 3000 | The Next.js frontend |

Open http://localhost:3000 in your browser.

The profile `two-backends` (`docker compose --profile two-backends up -d --build`) adds `backend-2`, a second backend on the same database on port 8091. Both serve every request; one of them leads the order-fulfillment saga, one the payment process manager, one the order cancellation process manager, one the order shipment process manager and one each projection (the same backend or different ones), and the other stands by and takes over when a leader stops or dies; after a leader dies, the read models it wrote pause until the other backend takes their leases, up to the lease's 15 seconds plus one polling interval. With `MANAGEMENT_ENDPOINT_HEALTH_SHOW_DETAILS=always`, `/actuator/health` shows each backend's role (`LEADING` or `STANDBY`). The backend that leads the saga runs the steps of up to four sagas at once; `STREAMRUNE_SAGA_PARALLELISM` sets that number for both backends (`streamrune.saga.parallelism`, 1 to 64), and each backend logs it and the connections the saga's steps can hold when it starts, with a `WARN` when they exceed half of its connection pool of ten. The aggregate lock holds across the backends: each app takes it in PostgreSQL (`PgAdvisoryLocker`, an advisory lock per stream on a pool of its own with as many connections as its application pool, ten by default, whose meters are `hikaricp.connections.*` tagged `pool=streamrune-advisory-lock`), so a command on one backend waits for a command on the same aggregate on the other instead of meeting it in a version conflict; an in-process lock would serialize the commands of one backend only. `scripts/two-backends-invariant.sh` places orders on both backends, cancels some at once or once confirmed (the cancellation releases the stock and voids or refunds the payment), ships others, kills the leader halfway through, waits for the other backend to take over and for every saga to end, and then runs `scripts/money-and-stock-invariants.sql`: no saga's forward command was stored after its compensation, and the money and the stock of every order are consistent with it ([Chapter 17](docs/tutorial/17-full-demo.md#two-backends-on-one-database)).

The profile `tracing` adds Jaeger on port 16686, for the backend's traces with `MANAGEMENT_TRACING_EXPORT_ENABLED=true` ([Tracing](#tracing)).

`scripts/soak/soak.py` runs two Spring backends and the Quarkus backend on one database for hours under a steady mix of commands, queries and live streams, kills the saga's leader, stops RabbitMQ, pauses PostgreSQL and switches the payment gateway off on a schedule, and then checks that every command was applied once, every saga ended, the outbox was published, the read models equal the event store and no resource grows ([docs/soak.md](docs/soak.md)); `--duration 5m` is a smoke run.

The database needs no schema script. The backend creates the framework's tables itself when it starts: `streamrune.event-store.schema.auto-initialize=true` has StreamRune apply the Flyway baselines it ships (event store, crypto, and the read-model series with `readmodel_checkpoint`, where the projections keep their checkpoints), each recorded in its own history table, and the `<name>_view` tables are created by the projections on first use. The Micronaut and Quarkus apps do the same.

## Running Individually

### 1. Start PostgreSQL and RabbitMQ

All three apps need the database for the event store. The broker receives the transactional outbox's integration events: an app starts and serves commands without it, its outbox entries wait in the database, and the relay delivers them once the broker answers ([Chapter 13](docs/tutorial/13-inventory-outbox.md#step-4-wire-the-rabbitmq-publisher)).

```bash
docker compose up -d postgres rabbitmq
```

### 2. Run the application

**Spring Boot:**
```bash
./gradlew :spring-app:bootRun
```

**Micronaut:**
```bash
./gradlew :micronaut-app:run
```

**Quarkus:**
```bash
./gradlew :quarkus-app:quarkusDev
```

**Notifications service** (the broker only; its SQLite file is `notifications-service/data/notifications.db`, created at its first start):
```bash
./gradlew :notifications-service:quarkusRun
```

## Tracing

Each app traces through the OpenTelemetry SDK of its framework: Spring Boot's tracing modules (with Micrometer's bridge, so an HTTP request is the parent span of its command), `quarkus-opentelemetry`, and Micronaut's `micronaut-tracing-opentelemetry-http`. StreamRune's integration takes that SDK as its `StreamRuneTracing` bean and traces the command bus, the aggregate lock, the event store, the outbox, the projections, the subscriptions and the sagas; each app hands the bean to the parts it builds itself. Unless you switch the export on, the Spring and Micronaut apps make the spans and drop them, and the Quarkus app, whose SDK is off, starts none (StreamRune's tracing is then `NOOP`, and no event carries a span context).

The Compose profile `tracing` adds [Jaeger](https://www.jaegertracing.io/) (`jaegertracing/jaeger`, in memory) and points the backend at it:

```bash
./gradlew :spring-app:bootJar :notifications-service:quarkusBuild
MANAGEMENT_TRACING_EXPORT_ENABLED=true docker compose --profile tracing up -d --build
```

Place an order (the [Example](#example) below) and open http://localhost:16686: service `ecommerce-spring`, operation `command/PlaceOrder`. The trace holds the HTTP request, the command and, under it, `lock/acquire`, `eventstore/load` and `eventstore/append`; the saga's steps, the subscriptions' deliveries and the outbox's publishing are traces of their own, linked to the command whose events they handle. A projection's batch is a trace of its own too, without a link: it reads the global stream, the events of any number of commands.

An app started outside Compose sends its spans to the same Jaeger (`docker compose --profile tracing up -d postgres rabbitmq jaeger`, then):

| App | Run with the export on | Service in Jaeger |
|-----|------------------------|-------------------|
| Spring Boot | `MANAGEMENT_TRACING_EXPORT_ENABLED=true ./gradlew :spring-app:bootRun` | `ecommerce-spring` |
| Micronaut | `OTEL_TRACES_EXPORTER=otlp ./gradlew :micronaut-app:run` | `micronaut-ecommerce` |
| Quarkus | `QUARKUS_OTEL_SDK_DISABLED=false ./gradlew :quarkus-app:quarkusDev` | `quarkus-ecommerce` |

In a Spring native image the export switch is fixed when the image is built. Stop the stack, Jaeger included, with the command below; `-v` also removes the volumes, `pgdata`, the demo's database, and `notifications-data`, the notifications service's SQLite file:

```bash
docker compose --profile tracing down -v
```

`streamrune.tracing.enabled` switches StreamRune's spans off altogether and `streamrune.tracing.<area>.enabled` one area (`command`, `subscription`, `projection`, `event-store`, `lock`, `outbox`, `saga`); all are `true` by default. The attributes name types, configured names, counts, outcomes and the ids of the aggregate, stream, command, saga and outbox entry; nothing is taken from an event's payload, an `@Encrypted` value, the request's user id or the crypto subject. The ids are exported as they are: in this demo the customer id is also the `X-User-Id` and the encryption subject, so it appears as `streamrune.aggregate.id`/`stream.id` on the customer's commands, and forgetting the customer does not reach the traces. A command its domain refuses is no failed span: it keeps the unset status and names the refusal by its type alone (`streamrune.command.rejection.type`). [Chapter 15](docs/tutorial/15-observability.md#step-3-trace-a-command-with-opentelemetry) walks through a `PlaceOrder` trace.

## API

All three apps expose the same REST API. The `X-User-Id` and `X-User-Role` headers control identity and authorization: `X-User-Id` says who is calling, `X-User-Role` which role they hold (`ADMIN`, `CUSTOMER`; anything else is a guest). `X-Trace-Id` and `X-Correlation-Id` are optional (auto-generated if missing). Both are tracing metadata a client chooses: a correlation id addresses nothing. The reply to a fulfillment saga's own command reaches that saga through the origin the command bus stores with the event, and a confirmation or cancellation a request causes reaches the saga of the order the event names. One form of correlation id is reserved: a request whose `X-Correlation-Id` starts with `streamrune:` (the framework binds `streamrune:saga:<sagaType>:<sagaId>` around a saga's commands) is answered `400` with a plain-text body.

> **Demo shortcuts, not a pattern.** The apps run in StreamRune's trusted-gateway mode (`streamrune.security.trust-user-id-header=true`): `X-User-Id` is the identity because the demo stands in for a gateway that would authenticate every caller, set the header itself and strip any value a client sent. Without the flag the framework ignores the header. The role comes straight from `X-User-Role` through the demo's `HeaderUserRoleResolver`, which anyone can set to `ADMIN`; a real deployment derives roles from the authenticated identity. See [Chapter 9 of the tutorial](docs/tutorial/09-authorization.md).

### Who may call what

One rule guards a customer's data, in all three apps: **an authenticated caller who holds the `ADMIN` role, or the customer the data belongs to** (`OwnerOrAdminAccess` in the `queries` module). A customer record belongs to the caller whose `X-User-Id` equals the customer id; an order belongs to the customer it names, and so does the order's fulfillment saga. Everyone else gets `403` — a caller without `X-User-Id` first of all, whatever `X-User-Role` says. The per-stream SSE endpoint applies the same rule.

- **An `ADMIN` is the role together with an identity**, on every endpoint: `X-User-Role: ADMIN` on a request without `X-User-Id` is nobody (`OwnerOrAdminAccess.isAdmin`, the demo's one definition).
- **A refusal is always `403`, and the refusal says nothing about existence.** Another customer's record and a record that does not exist are refused alike, and so are another customer's order and an order id without a row. `404` is an answer for the two callers who may know: the customer for their own record, and an `ADMIN`. The read model follows the event store a moment later, so right after `POST /api/orders` the order has no row and its own customer gets `403` for it as well. A command refused by `@RequireRole` in the command bus (ship, deliver, discontinue) is a `403` too.
- **The open feed names no stream.** The live event feed (`GET /api/events/sse`) is open to every caller and cannot ask who is calling: a browser's `EventSource` sends no headers. A frame therefore holds the global offset, the aggregate type, the event type and the timestamp of an event and nothing else: no stream id, no aggregate id, no payload, for an `ADMIN` as for everyone else (`LiveFeedFrame` in the `queries` module). A caller of the feed learns that a customer registered or an order was placed, and when, not which one; no caller learns a customer id or an order id from it. A view that wants the detail reads it from the guarded endpoints with the caller's headers.
- **The open feed is live.** A connection starts at the head of the global stream: it is sent a frame for every event stored while it is connected and nothing the store held before, whatever the request carries, so no caller makes an app read its history (`LiveFeed` in the `queries` module). Events stored while a client is away are not sent after it reconnects; the client reads its lists again. A stream opens with a `: connected` comment and stays alive with a `: keepalive` comment every five quiet seconds.
- **The open feed costs an app the same whoever connects.** One reader per app polls the global stream once a second and hands each frame to every connected client, so the event store is asked once per second however many connections are open, and an event is read and decrypted once per app. The reader runs while a client is connected. The feed serves 100 connections at once (`LiveFeed.MAX_CONNECTIONS`); the connection that would be one more is answered `503 Service Unavailable` with `Retry-After: 5`, a client that does not read is dropped once 256 frames are buffered for it, and a place whose request was given up before its stream started is free again after five seconds.
- **What a caller without headers reaches**: the public catalogue (`GET /api/products`, `GET /api/products/{id}`), the open feed, `GET /api/admin/health`, each framework's own health and metrics endpoints (`/actuator/health` and `/actuator/metrics` on Spring, `/q/health` and `/q/metrics` on Quarkus, `/health` and `/metrics` on Micronaut), which hold no id, and `GET /health` of the notifications service on port 8090, a `200` without a body. Every other route answers `403` without the two headers. `GET /received` on the notifications service returns the bodies of the integration events it consumed, which name orders, payments and products and carry a customer's cancel reason: it answers an `ADMIN` and is `403` for everyone else.
- **One answer tells a caller that an id is taken.** `POST /api/orders` answers `400 Order already exists` to a caller who places an order of their own under an id in use. What the rule keeps from a refused caller is the data behind an id: the record, the order, the payloads.
- **A list holds what the caller may see.** An `ADMIN` gets every row; any other authenticated caller gets their own record from `GET /api/customers`, their own orders from `GET /api/orders` and the sagas of their own orders from `GET /api/saga/fulfillments`. The rows are chosen inside `OwnerOrAdminQueries` and the read models, before a controller sees one; the saga list selects its rows by saga type and id in the statement that reads them (`FulfillmentSagaRows`). No query parameter widens that: `?customerId=` may repeat the caller's own id, and naming another customer is a `403`; the `?page=` and `?size=` of `GET /api/orders` choose a page of the caller's own rows.
- **A fulfillment saga is read by whoever may read its order.** The saga of an order has the id `fulfillment-<orderId>`, so the order is known from the saga id and its owner is the customer the order's read-model row names. `GET /api/saga/fulfillments/{id}` answers an `ADMIN` and that customer; everyone else gets the `403` an order of somebody else gets, also for an id that names no order and for an order without a row yet. The saga a customer reads is the saga an `ADMIN` reads: its lifecycle status and its state, the order, the customer, the payment id derived from the order id, the lines, the products reserved so far, the total, the fulfillment status and the reason the saga cancels the order with when the inventory refuses a line (`cancellationReason`), all of it the customer's own purchase.
- **Operations are for an `ADMIN`**: the audit log, the event history, the payment-failure and payment-outage switches and everything under `/api/admin` except `/api/admin/health`, reads and writes alike. The two switches are demo devices of the payment simulator, outside the audit: flipping one writes no audit row, while an operator's decision on a dead-lettered command does (`DLQ_FORCED_REPLAY`, `DLQ_DISCARDED`).
- **The catalogue is read by everyone and written by an `ADMIN`**: `GET /api/products` is open; creating a product, changing its price and discontinuing it are for an `ADMIN`. The catalogue holds no stock: the inventory does, and reading it, receiving a shipment into it and adjusting it are for an `ADMIN` too.
- **A request is read before the caller is decided.** A request without a body, with malformed JSON or without a required field is `400` for every caller, in all three apps, and so is a query parameter that cannot be read: a `limit`, `offset` or `eventOffset` that is not a whole number, or a required `sagaId` or `eventOffset` that is missing. A well-formed request from a caller the rule refuses is `403`.
- **A command refused for a reason that passes is `503`**, in all three apps: an open circuit breaker on the command bus, a bus that is shutting down or admits no more commands, an aggregate lock that could not be taken within the lock timeout, or a version conflict on every attempt of the bus's retries. The answer carries `Retry-After: 5` and a JSON body naming the reason, e.g. `{"reason": "CIRCUIT_BREAKER_OPEN", "message": "..."}` (`CIRCUIT_BREAKER_OPEN`, `COMMAND_BUS_OVERLOADED`, `COMMAND_BUS_CLOSED`, `AGGREGATE_LOCK_UNAVAILABLE`, `AGGREGATE_VERSION_CONFLICT`); the same request succeeds later. The apps expose `Retry-After` to the frontend's origin, and the page waits that long before it sends a refused command again.
- **A command the bus recorded in the dead-letter queue is pending, not failed**, whatever it failed on — a store error, a lock it could not take in time, a version conflict on every attempt: a replay of the entry can still apply it. What happens to its entry decides the answer. While the entry is replayed under the request's `Idempotency-Key`, it is answered `503` with `Retry-After: 60` and `{"reason": "QUEUED_FOR_REPLAY", "commandId": "...", "message": "..."}`: wait for the replay, or send it again only with the same key — the command runs once either way, and a new key is a new operation, applied beside the replay. Sent without a key, or sent again under a key whose entry's replays are used up or that is older than the inbox window, it is answered `500` without `Retry-After` and `{"reason": "AWAITING_OPERATOR", "commandId": "..."}`: an operator replays or discards the entry, and an unkeyed request sent again would apply the command a second time. The queue keeps one entry per key: a keyed request that fails again is answered from the entry its first send stored. `commandId` is the entry's id. A genuine failure that left no entry is `500`.
- **A command for an id nothing was created under is `400` and writes nothing**: a profile update, an export or a forget for a customer who never registered (`Customer not found`), a ship or deliver for an order nobody placed, a price change or a discontinue for a product nobody created, a shipment or an inventory adjustment for a product nobody created (`Product not found: <id>`). Cancelling is the exception: `CancelOrder` is the fulfillment saga's compensation and is accepted for any order that is not shipped or delivered. Every cancellation releases the order's stock and voids or refunds its payment.

### Products

| Method | Path | Description | Who |
|--------|------|-------------|-----|
| `POST` | `/api/products` | Create product: `productId`, `name`, `description`, `category`, `price`. The `price` is a plain amount in US dollars (`9.99`): the catalogue sells in one currency, so a request names no currency, and the reads return the price as `{"amount": 9.99, "currency": "USD"}`. A request whose `price` is that object is answered `400`. The catalogue holds no stock, so the body has no stock field | `ADMIN` |
| `PUT` | `/api/products/{id}/price` | Update price: `price`, a plain amount in US dollars, as on create | `ADMIN` |
| `POST` | `/api/products/{id}/discontinue` | Discontinue product | `ADMIN` (`@RequireRole`) |
| `GET` | `/api/products/{id}` | Get product: the catalogue fields, `status` (`AVAILABLE` or `DISCONTINUED`) and the storefront's view of the stock, `availability` (`IN_STOCK`, `LOW_STOCK` below 10 units, `OUT_OF_STOCK`, `DISCONTINUED`). The public view carries no unit count: the counts are the inventory's, for an `ADMIN` | anyone: the public catalogue |
| `GET` | `/api/products` | List products | anyone: the public catalogue |

### Inventory

The inventory is the one source of a product's stock: `available` (units that can be ordered), `reserved` (held for an order that is not shipped yet) and `committed` (shipped). A product starts with none. An id nobody created a product under is refused with `400 Product not found: <id>`.

| Method | Path | Description | Who |
|--------|------|-------------|-----|
| `POST` | `/api/inventory/{productId}/receive` | Receive a shipment, `{"quantity": 12}` (above zero). With an `Idempotency-Key` header the shipment is applied once per key (a repeat answers the first request's result), and a failed one is replayed by the dead-letter runner on its schedule: its `503 QUEUED_FOR_REPLAY` means pending, so keep the key and send the request again with it, or wait | `ADMIN` |
| `POST` | `/api/inventory/{productId}/adjust` | Correct the available units by a signed `quantityChange`, with a `reason`: `{"quantityChange": -3, "reason": "Stocktake"}`. A change of zero, a blank reason and a change that would leave fewer than zero units are `400`. Reserved and committed units are not touched. Takes an `Idempotency-Key` like a shipment | `ADMIN` |
| `GET` | `/api/inventory` | List the inventory: `productId`, `productName`, `available`, `reserved`, `committed` of every product, those without stock included | `ADMIN` |
| `GET` | `/api/inventory/{productId}` | One product's inventory. A created product without units answers `200` with zeros; `404` is for an id nobody created a product under | `ADMIN` |

### Orders

| Method | Path | Description | Who |
|--------|------|-------------|-----|
| `POST` | `/api/orders` | Place order. Each line names a product and a quantity; the price is the product's in the catalogue (its event stream), and a product nobody created or one that is discontinued answers `400`. One line per product; a `customerId` longer than 255 characters answers `400`. The fulfillment saga confirms the order: there is no endpoint for it, and a `ConfirmOrder` sent by anybody but the saga is refused | `ADMIN`, or the customer the order names in `customerId` |
| `POST` | `/api/orders/{id}/cancel` | Cancel order. Accepted for any order that is not shipped or delivered (a shipped order answers `400`); every cancellation releases the order's stock and voids its payment, or refunds it in full once captured. The first cancellation is the order's `OrderCancelled`, which the order's `reason` shows and the outbox publishes once; a cancellation of an order already cancelled is recorded as `OrderCancellationReapplied`, which changes nothing the order shows and is not published. An order for more units than the inventory has available is cancelled by the fulfillment saga, not refused: its `reason` reads `Insufficient stock for <product>: requested N`, which names no available count, and the saga ends `FAILED` | `ADMIN` or the order's customer |
| `POST` | `/api/orders/{id}/ship` | Ship order | `ADMIN` (`@RequireRole`) |
| `POST` | `/api/orders/{id}/deliver` | Deliver order | `ADMIN` (`@RequireRole`) |
| `GET` | `/api/orders/{id}` | Get order, with its payment status (`paymentStatus`: `PENDING`, `CAPTURED`, `REFUNDED`, `VOIDED` or `FAILED`; `null` until the payment is initiated) and, once the order is cancelled, its `reason` | `ADMIN` or the order's customer; `403` otherwise, also for an id without a row |
| `GET` | `/api/orders` | List orders, one page at a time: `?page=` (from 0) and `?size=` (1 to 100, 20 by default) choose the page, `?customerId=` narrows the list. The answer is `{"items": [...], "page": 0, "size": 20, "total": 42, "hasNext": true}`, the orders newest first (`createdAt` descending, then the order id); a page past the last is empty, and a `page` or `size` outside its limits, one that is not a whole number or one given twice is `400` for every caller. Offset pages: a list read while orders are placed can show an order again on the next page, and a deep page costs the database more than the first. The database selects, sorts and pages every list through two indexes the apps declare at startup (`OrderProjection.CUSTOMER_NEWEST_FIRST_INDEX` and `NEWEST_FIRST_INDEX`); a customer's list is counted through its index too, while an `ADMIN`'s whole list counts every order on each page. A `customerId` longer than 255 characters or holding a control character is `400` | `ADMIN`: every order. Any other authenticated caller: their own orders. `403` without an identity |
| `GET` | `/api/saga/fulfillments/{id}` | The fulfillment saga of an order, id `fulfillment-<orderId>`: the saga's lifecycle `status`, where the saga is as the saga store records it (as in the list), and its state: order, customer, payment id, lines, the products reserved so far, total, `fulfillmentStatus`, the last step the saga reached through the events it applied. The two part when something other than an event ends the saga: a compensation at the deadline or after a step whose command failed leaves `fulfillmentStatus` at that step with `status` `COMPENSATED` (or `FAILED` when the compensation is refused), a customer's cancellation leaves `COMPENSATING`, and a quarantined saga reads `FAULTED`; and `cancellationReason`, the reason the saga cancels the order with when a line is refused (`null` otherwise) | `ADMIN` or the order's customer; `403` otherwise, also for an order without a row |
| `GET` | `/api/saga/fulfillments?limit=50` | List the fulfillment sagas with the framework's saga status, the highest saga id first. `?limit=` is 0 to 100, the most a page of `GET /api/orders` holds (50 by default); a value outside that is `400` for every caller who may ask, one that is not a whole number for every caller | `ADMIN`: the `limit` highest saga ids of every fulfillment saga. Any other authenticated caller: the sagas of their own `limit` newest orders; an order whose saga has no row yet still takes one of the places, so fewer than `limit` rows can come back while older orders have sagas. `403` without an identity |

### Customers

| Method | Path | Description | Who |
|--------|------|-------------|-----|
| `POST` | `/api/customers` | Register customer | `ADMIN`, or the customer registering themself (`customerId` equal to `X-User-Id`) |
| `PUT` | `/api/customers/{id}` | Update profile | `ADMIN` or the customer themself |
| `GET` | `/api/customers/{id}` | Get customer; `404` once the customer is forgotten | `ADMIN` or the customer themself |
| `GET` | `/api/customers` | List customers | `ADMIN`: every customer. Any other authenticated caller: their own record. `403` without an identity |
| `POST` | `/api/customers/{id}/export-data` | GDPR data export request | `ADMIN` or the customer themself |
| `POST` | `/api/customers/{id}/forget` | GDPR forget (`200` only when fully erased, else `500` — send it again) | `ADMIN` or the customer themself |

### Operations

All of these answer `403` to everyone but an `ADMIN` (the role together with `X-User-Id`), except the health answer.

| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/api/audit/commands?limit=100` | The command audit log: who sent which command to which aggregate |
| `GET` | `/api/audit/compliance-report?from=&to=` | The compliance report of the audit trail between two ISO-8601 instants; the request is itself audited |
| `GET` | `/api/admin/circuit-breaker`, `/api/admin/payment-failure`, `/api/admin/payment-outage` | Breaker states, the payment-failure flag (the gateway declines every payment) and the outage flag (the gateway answers no call) |
| `GET` | `/api/admin/dead-letters`, `/api/admin/outbox`, `/api/admin/outbox/failed`, `/api/admin/saga-dead-letters`, `/api/admin/sagas/faulted` | Dead-lettered commands, outbox entries, quarantined saga events, faulted sagas |
| `POST` | `/api/admin/dead-letters/{id}/retry` | Replays one dead-lettered command: `200` `REPLAYED`. A command that ran without an idempotency key (or whose key may be gone from the inbox) answers `409` with the reason until it is sent with `?force=true`, which the audit log records under the caller (`DLQ_FORCED_REPLAY`) before the replay runs; `404` without an entry, `503` with `Retry-After` while the bus admits nothing more (`ADMISSION_REFUSED`) or while this backend's code reads the command's events at an older schema than they were stored with, during a rolling deployment (`READER_BEHIND`), or while no command of this backend's release answers to the entry's stored command name (`UNKNOWN_COMMAND_TYPE`), or when the replay ended for a cause outside the command, which the answer's message lists: an open circuit breaker, a refusing interceptor, a key store that did not answer, a database that failed for a moment, a stored field this release does not know (`NOT_COUNTED`). After `READER_BEHIND`, `UNKNOWN_COMMAND_TYPE` and `NOT_COUNTED` the entry keeps its attempt count and is replayed again after its backoff; `500` while the database is down, which holds the entries too; `422` with the reason for an entry whose command the bus names and routes to no decider (`NOT_ROUTED`: another command bus of an application with two dead-lettered it, and a retry here never runs it). The dead-letter runner replays keyed entries on its own schedule and leaves unkeyed ones to this endpoint |
| `DELETE` | `/api/admin/dead-letters/{id}` | Discards a dead-lettered command whose effect is present (its caller already retried it), so that nothing replays it: `200` `DISCARDED`, `404` without an entry. Recorded in the audit log under the caller (`DLQ_DISCARDED`) before the entry is removed |
| `POST`, `DELETE` | `/api/admin/…`, `/api/saga/fulfillments/{id}/inject-failure` | The other recovery operations, the payment-failure toggle and the payment-outage toggle (tutorial chapters 11 to 14) |
| `GET` | `/api/admin/health` | `{"status":"UP"}`, open to every caller |

### SSE & Events

| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/api/events/sse` | Live event feed (SSE), open to every caller, from the head of the global stream: a frame for every event stored while the client is connected, none for the events before. At most 100 connections at once; one more is answered `503` with `Retry-After`; a `HEAD` gets the headers and takes none. A frame holds the event's global offset, the aggregate type, the event type and the timestamp. It names no stream and carries no payload: no caller learns a customer id or an order id from it |
| `GET` | `/api/sse/{aggregateType}/{aggregateId}` | Live events of one stream (SSE). The framework's endpoint (`streamrune.sse.enabled`), fed by the framework from the head of the global stream: live, at-most-once, no replay. A frame carries the event **with its payload**, so the demo's `SseAuthorizer` lets in only an authenticated `ADMIN` or the customer the stream belongs to (their own `customer` stream, the streams of their own orders); `403` for everyone else. An order belongs to the customer it names, and only that customer or an `ADMIN` may place it |
| `GET` | `/api/events?offset=0&limit=10` | Paginated event history with payloads. ADMIN only, `403` otherwise |
| `GET` | `/api/events/{aggregateType}/{aggregateId}` | One stream's events with payloads. ADMIN only, `403` otherwise |

> **Demo shortcut, protect this in production.** The two history endpoints return each event as the event store reads it, which means `@Encrypted` fields come back **decrypted** until the subject's key is erased. They check the ADMIN role, but that role is the client-supplied `X-User-Role` header (see above), so the check documents the intent and protects nothing. Put an endpoint like this behind real authentication, or do not ship it. The per-stream SSE endpoint carries decrypted payloads too. Its `SseAuthorizer` applies the rule a real deployment keeps — an `ADMIN`, or the stream's owner — but to the same client-supplied `X-User-Id` and `X-User-Role` headers, so it is only as strong as whatever sets them. See [Chapter 15 of the tutorial](docs/tutorial/15-observability.md).

When an app stops, the open streams end with it. The open feed's readers end within a second of the stop in all three apps, so a connected browser does not hold a shutdown; in the Spring app the controller ends them before the web server waits for the requests in flight. The streams of the per-stream endpoint end as follows. The Spring app completes them before its web server stops, and so does the Quarkus app, because it is built with `quarkus.shutdown.delay-enabled=true` (a build-time property in `quarkus-app/src/main/resources/application.properties`; without it Quarkus stops its HTTP server first and a client sees its connection cut). On the Micronaut app the server closes the connections as it stops. An `EventSource` reconnects in every case.

### Example

```bash
# Create a product
curl -X POST http://localhost:8080/api/products \
  -H "Content-Type: application/json" \
  -H "X-User-Id: admin-1" \
  -H "X-User-Role: ADMIN" \
  -d '{"productId":"p1","name":"Widget","description":"A widget","category":"General","price":9.99}'

# Receive a shipment: the product has no stock until the inventory has some
curl -X POST http://localhost:8080/api/inventory/p1/receive \
  -H "Content-Type: application/json" \
  -H "X-User-Id: admin-1" \
  -H "X-User-Role: ADMIN" \
  -d '{"quantity":100}'

# Place an order as the customer it names
curl -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -H "X-User-Id: cust-1" \
  -H "X-User-Role: CUSTOMER" \
  -d '{"orderId":"o1","customerId":"cust-1","lines":[{"productId":"p1","quantity":2}]}'

# Read it as that customer; without the two headers, or as another customer, the answer is 403
curl http://localhost:8080/api/orders/o1 -H "X-User-Id: cust-1" -H "X-User-Role: CUSTOMER"

# The customer's list holds their own orders; an ADMIN's holds everyone's
curl http://localhost:8080/api/orders -H "X-User-Id: cust-1" -H "X-User-Role: CUSTOMER"
curl "http://localhost:8080/api/orders?page=0&size=50" -H "X-User-Id: admin-1" -H "X-User-Role: ADMIN"
```

## Notifications service

`notifications-service/` is a small Quarkus application on StreamRune's SQLite backend
(`streamrune.backend=sqlite`), the e-shop's consumer of the integration events its outbox publishes.
It runs as one instance and keeps only its own data, so it needs no database server: its event store,
its read model and their checkpoints, and the audit of every command it runs (`audit_log`, one row
per delivery, a redelivered one included), live in one SQLite file (`/data/notifications.db` on the
`notifications-data` volume in Compose). Nothing is shared with the e-shop, which runs on
PostgreSQL; the transactional outbox and RabbitMQ connect the two.

- Each integration event is one `Notification` aggregate whose id is the outbox entry id. The
  decider records it when the stream is empty and decides nothing when it is not, so a message the
  broker delivers twice is recorded once, before and after a restart.
- The consumer uses the plain RabbitMQ client with manual acks: the append commits, then the
  message is acked. A crash between the two redelivers the message, and the decider appends nothing
  for it. A message without an entry id, or one the framework refuses for good (a body the event
  store cannot store), is logged and rejected without requeue.
- The `received_notification` projection writes the rows of `GET /received` and its checkpoint in
  one transaction. The rows are kept; the endpoint shows the newest 200.

Chapter 13 of the tutorial walks through it ([Step 5](docs/tutorial/13-inventory-outbox.md#step-5-the-notifications-service-quarkus-on-sqlite)).
Measured on an Apple M1 Max (macOS, 64 GB) with the broker running, on an empty file and again on the file a first run left:

| Run | Start (Quarkus' "started in") | Resident memory after start |
|-----|-------------------------------|-----------------------------|
| JVM, `java --enable-preview --enable-native-access=ALL-UNNAMED -jar build/quarkus-app/quarkus-run.jar` (Temurin 25.0.5, default heap) | 1.2 to 1.6 s | 175 to 200 MB |
| Native image (GraalVM CE 25.5.5.0.3), six starts of the smoke test | 0.4 to 0.5 s | 79 to 85 MB |

SQLite fits because the service is one process with its own data. With more than one instance, a
service that must stay up when one instance fails, other processes that read the data, or writes
that must not queue behind one write lock, it would run on PostgreSQL like the e-shop; StreamRune's
SQLite guide (`docs/guide/sqlite.md` in the framework) lists every difference.

## Projection Naming

All projections use explicit lowercase names to keep naming consistent and avoid SQL reserved-word conflicts:

| Projection | Name | DB Table |
|------------|------|----------|
| `ProductProjection` | `products` | `products_view` |
| `OrderProjection` | `orders` | `orders_view` |
| `CustomerProjection` | `customers` | `customers_view` |
| `InventoryProjection` | `inventory` | `inventory_view` |
| `ReceivedNotificationsProjection` (notifications service, SQLite) | `received_notification` | `received_notification_view`: `id` is the outbox entry id, `data` the row as JSON |

## Tutorial

A step-by-step tutorial (17 chapters) is in `docs/tutorial/`. It builds the Spring Boot application from scratch, covering every StreamRune feature. Three parts are copied from this repository rather than typed: the notifications service (Chapter 13), the frontend (Chapter 16) and the two-backends script with its helper and SQL checks (Chapter 17); [Chapter 1](docs/tutorial/01-project-setup.md#what-you-write-and-what-you-copy) says how.

## GraalVM Native Image

All three apps and the notifications service support GraalVM native compilation for sub-second startup.

**GraalVM installation.** Build with a GraalVM based on JDK 25.0.3 or later. The CI job
(`.github/workflows/native-image-smoke-test.yml`) uses GraalVM CE 25.5.5.0.3, based on JDK 25.0.5. An
image contains the timers of the JDK it is built with, and before 25.0.3 a virtual thread can wake
late from a timed wait ([JDK-8370887](https://bugs.openjdk.org/browse/JDK-8370887)). In our
runs of the smoke test, extended with a longer polling interval, the Micronaut image built with
GraalVM CE 25.0.1 failed 3 of 10 times, because a subscription or the lease renewal stood still. The
image built with 25.5.5.0.3 passed 20 of 20.

```bash
# Requires running Postgres (AOT processing needs a live DataSource)
./gradlew :spring-app:nativeCompile --no-configuration-cache
```

The binary is produced at `spring-app/build/native/nativeCompile/spring-app`.

A smoke test script verifies the native binary end-to-end:

```bash
bash scripts/native-image-smoke-test.sh spring
```

It starts PostgreSQL (port 5433, an empty database) and RabbitMQ (port 5672) in Docker, runs the
binary, and checks health, that the binary created the schema at startup (the framework registers
its migration scripts as native-image resources), a command-to-read-model round trip, the replay of a
dead-lettered `ReceiveShipment` through `POST /api/admin/dead-letters/{id}/retry`,
a product with a 1.5 MiB description written and read back, an order its fulfillment saga takes
to `COMPLETED`, and the customer's order list read as one page (`GET /api/orders?page=0&size=1`,
which the binary writes as an `OrderPage`). It prints the binary's resident memory
after startup and after these checks, in CI also in the job summary. The replay check proves that the
command bus expanded the sealed root `InventoryCommand` in the native image, so that the
dead-letter runner reads the entry's command name back as `ReceiveShipment`: GraalVM lists a sealed type's permitted subclasses only when the sealed type itself
is registered for reflection, which `EcommerceNativeHints` does through
`StreamRuneRuntimeHints.registerDomainPackages`. The saga check proves that the binary writes and
reads the saga origin in an event's metadata: without it the replies to the saga's commands would
reach no saga. After the checks the script stops the binary with
SIGTERM, waits for it to exit and prints its output (kept in
`build/native-smoke-<framework>-app.log`). The run fails if that output holds a GraalVM
`UnsupportedFeatureError` or a class that did not initialize, shutdown included.

The Quarkus app builds and runs the same way:

```bash
./gradlew :quarkus-app:build -Dquarkus.native.enabled=true -Dquarkus.package.jar.enabled=false
bash scripts/native-image-smoke-test.sh quarkus
```

The binary is produced at `quarkus-app/build/quarkus-app-0.1.0-SNAPSHOT-runner`, and the smoke test
runs the same checks against it on port 8082. Its domain records are registered with
`@RegisterForReflection` in `EcommerceDomainReflectionConfig`, but the ten sealed command and event
interfaces are listed in
`quarkus-app/src/main/resources/META-INF/native-image/org.streamrune.ecommerce/quarkus-app/reachability-metadata.json`
instead: `@RegisterForReflection` on a sealed interface does not make the image list its permitted
subclasses (Quarkus writes a legacy `reflect-config.json` entry without them), so the framework's
startup walks would refuse the application with *"Sealed type … reports no permitted subclasses"*.
`EcommerceDomainReflectionConfigTest` checks on the JVM that every sealed supertype of a registered
record is listed there.

Creating the schema at startup takes no setting of the app's own. Flyway finds parts of itself at
run time (its plugins with `ServiceLoader`, its log creator by class name, the fields of its
configuration extensions), and `streamrune-quarkus` ships the native-image metadata for them, along
with the build argument that initializes Flyway's `InsertRowLock` at run time. The smoke test starts
the binary on an empty database and requires the schema to exist afterwards, so it fails if any of
that is missing.

The Micronaut app too:

```bash
./gradlew :micronaut-app:nativeCompile
bash scripts/native-image-smoke-test.sh micronaut
```

The binary is produced at `micronaut-app/build/native/nativeCompile/micronaut-app`, and the smoke
test runs the same checks against it on port 8081. Its records and the outbox mapper's DTOs
are listed in `micronaut-app/src/main/resources/META-INF/native-image/org.streamrune.ecommerce/micronaut-app/reflect-config.json`,
and the ten sealed command and event interfaces in the `reachability-metadata.json` next to it.
Micronaut's `@TypeHint` (or `@ReflectiveAccess`) on the sealed interfaces is not enough: it
registers the type without its permitted subclasses, and the binary refused to start with *"Sealed
type … reports no permitted subclasses"*. `NativeImageMetadataTest` checks on the JVM that every
sealed supertype of a registered record is listed. Creating the schema at startup takes no
metadata of the app's own: `streamrune-micronaut` registers the Flyway configuration extensions
that Flyway copies reflectively, and its log creator. The build sets
`graalvmNative.binaries.main.sharedLibrary = false` (otherwise native-build-tools produced a
`micronaut-app.dylib`), and `logback.xml` keeps the app at INFO: at DEBUG, HikariCP reads every
pool setting reflectively and the image's DataSource fails to start. The build also passes
`-H:+SharedArenaSupport`, between `-H:+UnlockExperimentalVMOptions` and
`-H:-UnlockExperimentalVMOptions` because the option is experimental. Micronaut's Netty 4.2 frees a
direct buffer above 1 MiB, and every pooled chunk when an event loop exits, through
`Arena.ofShared().close()`, and GraalVM 25 supports that call only with this option. Without it the
binary answered the 1.5 MiB request with 500, threw `UnsupportedFeatureError: Support for
Arena.ofShared is not active` from six event-loop threads at shutdown, and never freed those buffers.
Your own Micronaut native build needs the option too (see the GraalVM Native Image section of StreamRune's Quickstart).

Three Netty classes read their own methods reflectively in their static initializers:
`ReferenceCountUtil`, `AbstractByteBufAllocator` and `AdvancedLeakAwareByteBuf`. The app registers
those methods in a file of their own, `micronaut-app-netty/reachability-metadata.json` next to the
`micronaut-app` directory. Without the entry for `ReferenceCountUtil` the
class does not initialize in the image, and the server logs an `ERROR` with a
`NoClassDefFoundError` for the requests it reads.

The notifications service, a Quarkus application on one SQLite file:

```bash
./gradlew :notifications-service:build -Dquarkus.native.enabled=true -Dquarkus.package.jar.enabled=false
bash scripts/notifications-native-smoke-test.sh
```

The binary is produced at `notifications-service/build/notifications-service-0.1.0-SNAPSHOT-runner`.
The smoke test needs only RabbitMQ, with its management API on port 15672. It starts the binary on
an empty directory, checks `GET /health`, publishes an integration event through the management API
and requires `GET /received` to show it, starts a second binary on the same file and requires it to
refuse the file (the instance guard's `flock(2)`, a foreign call the image must hold), restarts the
binary on the file and requires the row to be there, and publishes the same entry id again and
requires one row. The image allows native access as the JVM does
(`quarkus.native.additional-build-args=--enable-native-access=ALL-UNNAMED`); the records are
registered with `@RegisterForReflection` on `NotificationsWiring`, and the two sealed interfaces in
`notifications-service/src/main/resources/META-INF/native-image/org.streamrune.ecommerce/notifications-service/reachability-metadata.json`.

## License

The demo is licensed under the [Apache License, Version 2.0](LICENSE); see also [NOTICE](NOTICE). You may use, copy, modify and redistribute the code in this repository and the listings in the tutorial under those terms.

The demo is built on StreamRune, which is a separate work with its own license: the Business Source License 1.1, with a commercial license for organizations above its revenue threshold. The Apache License here covers the files of this repository only and does not change the terms under which StreamRune itself is licensed. Read StreamRune's own `LICENSE` and `NOTICE` before you build a product on it.
