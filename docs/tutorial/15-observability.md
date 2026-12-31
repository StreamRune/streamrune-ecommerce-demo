# Chapter 15: Observability

> **What you'll learn:** How `MicrometerStreamRuneMetrics` exposes command, event, and projection counters through Spring Boot Actuator (auto-registered once a `MeterRegistry` is on the classpath), how StreamRune's spans reach OpenTelemetry and Jaeger, from a command through its lock and its event store to the subscriptions, projections, outbox and saga steps that follow it, how `StreamRuneHealthIndicator` surfaces database and subscription health at `/actuator/health`, how to watch the pool the aggregate lock takes its connections from, how to serve a live SSE stream of all events using `EventExplorerController`, and how to switch on the framework's own SSE endpoint for the events of one aggregate.

---

## What We're Building and Why

A system that works but cannot be observed is a system you cannot trust in production. When an order fails to process, you need to know which command was running, how long it took, whether the database was reachable, and what events were written before the failure. Without instrumentation, your only tool is log scanning after the fact.

StreamRune's observability layer is built on three industry-standard foundations: Micrometer for metrics, OpenTelemetry for distributed tracing, and Spring Boot Actuator for health checks. A fourth capability — a live SSE stream of every event appended to the event store — gives operators and frontend dashboards a real-time view of system activity.

In this chapter you will:

- Confirm the Spring Boot Actuator and Micrometer dependencies are present so that the `/actuator` endpoints are available.
- Verify `MicrometerStreamRuneMetrics` records counters and timers for commands, events, and projections. Because the auto-configuration registers this bean automatically when a `MeterRegistry` is present — and actuator provides a `SimpleMeterRegistry` — the wiring reduces to verifying that the dependency is on the classpath.
- Trace with OpenTelemetry: add Spring Boot's OpenTelemetry SDK, hand the integration's `StreamRuneTracing` bean to the components `StreamRuneConfig` builds itself (the command bus, the aggregate lock, the projection runner, the saga runners, the subscriptions), run Jaeger, and read the trace of a `PlaceOrder` and the traces linked to it.
- Verify that `StreamRuneHealthIndicator` is registered and returns meaningful detail about the PostgreSQL connection and subscription lag.
- Give the aggregate lock's connection pool a metrics tracker, so that its meters (`hikaricp.connections.*`, tagged `pool=streamrune-advisory-lock`) show how many commands hold a lock connection and how many wait for one.
- Create `EventExplorerController`, which exposes three endpoints: a paginated list of all events in the global stream and a per-stream event list, both for an `ADMIN` because they show decrypted payloads, and an open SSE endpoint that announces new events in real time, without their payload.
- Switch on the framework's own SSE endpoint, `GET /api/sse/{aggregateType}/{aggregateId}`, which streams the events of one aggregate. The framework serves it and feeds it; the application adds a property and an `SseAuthorizer` that lets in an `ADMIN` or the customer the stream belongs to, and nobody else.

---

## Step by Step

### Step 1: Add Spring Boot Actuator and Micrometer Dependencies

Open `spring-app/build.gradle.kts`. The actuator starter and `opentelemetry-api` are both already present — both from Chapter 1: the actuator starter for the health and metrics endpoints, and `opentelemetry-api`, the API StreamRune's tracing reaches OpenTelemetry through; Step 3 adds the SDK behind it. The relevant lines are:

```kotlin
dependencies {
    implementation("org.springframework.boot:spring-boot-starter-actuator")
    implementation(libs.opentelemetry.api)
    // … other deps
}
```

Actuator pulls in Micrometer core transitively, which is enough for the counters and timers that `MicrometerStreamRuneMetrics` registers. With Micrometer core but no registry on the classpath, Spring Boot auto-configures a `SimpleMeterRegistry` — meters are recorded in memory and surfaced at `/actuator/metrics`. The demo does **not** depend on `micrometer-registry-prometheus`, so there is no `/actuator/prometheus` endpoint. If you want Prometheus scraping, add `implementation("io.micrometer:micrometer-registry-prometheus")` first, then expose `prometheus` in the endpoint list below.

The demo configures management endpoints in `spring-app/src/main/resources/application.yml`, not in `application.properties` (which holds only datasource/AOT settings). It exposes the `health` and `metrics` endpoints:

```yaml
management:
  endpoints:
    web:
      exposure:
        include: health,metrics
```

To see the full StreamRune health detail at `/actuator/health` rather than a bare `{"status":"UP"}`, a run sets `management.endpoint.health.show-details` to `always`. The demo's `application.yml` leaves it at Spring's default, `never`, so the detail stays off unless a run asks for it: Step 7 starts the application with the environment variable `MANAGEMENT_ENDPOINT_HEALTH_SHOW_DETAILS=always`, which Spring reads as that key, and Chapter 17 passes the same variable to its two backends in Docker Compose.

### Step 2: Verify MicrometerStreamRuneMetrics Auto-wiring

`StreamRuneAutoConfiguration` registers a `MicrometerStreamRuneMetrics` bean whenever a `MeterRegistry` bean is present and `streamrune.metrics.enabled` is not explicitly set to `false`. Because `spring-boot-starter-actuator` auto-configures a `SimpleMeterRegistry` (the demo ships no registry of its own; it would auto-configure a Prometheus registry instead only if `micrometer-registry-prometheus` were on the classpath), the metrics bean is registered without any additional code. Confirm it is live by listing `/actuator/metrics` and checking that `streamrune.commands.dispatched` appears.

The bean registers, among others, these meters (`MetricNames` in `streamrune-core` lists every name, including the outbox, dead-letter, saga, snapshot, query, and lock meters):

| Meter | Type | Description |
|---|---|---|
| `streamrune.commands.dispatched` | Counter | Total commands dispatched |
| `streamrune.commands.succeeded` | Counter | Commands that completed without error |
| `streamrune.commands.failed` | Counter | Commands that threw an exception |
| `streamrune.commands.duration` | Timer | Command execution latency |
| `streamrune.events.appended` | Counter | Events written to the event store |
| `streamrune.events.replayed` | Counter | Events folded into aggregate state on load: those after the snapshot, or the whole stream when there is none |
| `streamrune.events.duration` | Timer | Event append latency, sampled by the command bus for each append that carries events |
| `streamrune.projections.processed` | Counter | Events processed by projections |
| `streamrune.projections.failed` | Counter | Failed attempts at a projection batch: a batch that is retried counts each time |
| `streamrune.projections.duration` | Timer | Projection processing latency |
| `streamrune.subscriptions.events.received` | Counter | Events received by subscriptions |
| `streamrune.subscriptions.delivery.latency` | Timer | Event delivery latency |
| `streamrune.dlq.pending` | Gauge | Dead-lettered commands not yet exhausted |
| `streamrune.dlq.awaiting_operator` | Gauge | Dead-lettered commands the retry runner never replays on its own (unkeyed ones, keyed ones older than the inbox window): alert above zero; an operator's forced replay or discard (Chapter 14, Step 5) lowers it |
| `streamrune.dlq.stale_replay_blocked` | Counter | Operator retries refused because the entry is older than the inbox window |
| `streamrune.dlq.not_counted` | Counter | Replays that ended for a cause outside the command, by `command.type` and `reason` (Chapter 14, Step 3): alert on a rate that stays above zero. It appears with the first such replay |

The four dead-letter meters come from the demo's own `DeadLetterRetryRunner`, which the bean of Chapter 14 builds with `.metrics(...)`: a runner without it reports nothing.

> **Quarkus and Micronaut.** Both apps report the same meters, the dead-letter ones included: their runners are wired the same way, and each framework integration builds `MicrometerStreamRuneMetrics` once a `MeterRegistry` bean exists. The Quarkus app has `quarkus-micrometer-registry-prometheus`, and its meters are scraped at `/q/metrics` in Prometheus' format (`streamrune_dlq_awaiting_operator`). The Micronaut app has Micronaut Micrometer (`io.micronaut.micrometer:micronaut-micrometer-core`, with its `micronaut-micrometer-annotation` processor): like Actuator, it records into an in-memory `SimpleMeterRegistry` when no other registry is configured, and `/metrics` lists the names, `/metrics/streamrune.dlq.awaiting_operator` one meter's measurements. `StreamRuneMetricsIT` (Spring) and the `ObservabilitySmokeSuiteIT` of the Quarkus and Micronaut apps check that the two dead-letter gauges, a saga meter and a projection meter are listed.

If you want to override the auto-configured bean with a custom `MeterRegistry` — for example, to attach tags for the deployment environment — declare a `MicrometerStreamRuneMetrics` bean of your own in `StreamRuneConfig.java`, a method that takes the `MeterRegistry` and returns:

```java
MicrometerStreamRuneMetrics.builder().registry(registry).build()
```

Because the auto-configured `micrometerStreamRuneMetrics` bean method is annotated with `@ConditionalOnMissingBean(StreamRuneMetrics.class)`, your explicit declaration wins. The demo keeps the auto-configured one, so its `StreamRuneConfig` has no such bean.

### Step 3: Trace a Command with OpenTelemetry

StreamRune traces through one value, a `StreamRuneTracing` (`org.streamrune.core.tracing`). The Spring integration builds it as a bean and hands it to everything it builds itself: the event store, its default locker, its command bus, the outbox poller, its projection runners and each inline projection. The bean traces through the application's `OpenTelemetry` bean, or, without one, through the global OpenTelemetry (`GlobalOpenTelemetry`), the instance the OpenTelemetry Java agent registers before the application starts. When neither exists the bean is `StreamRuneTracing.NOOP`: nothing is traced, the tracing keys below do nothing, and a traced call costs one branch.

So tracing takes two things: an OpenTelemetry SDK, and the bean handed to the components the application builds itself, which the integration never sees.

**3a. The OpenTelemetry SDK.** Spring Boot brings one with its tracing modules. Add three lines to `spring-app/build.gradle.kts`:

```kotlin
// spring-app/build.gradle.kts — inside the dependencies { } block
implementation("org.springframework.boot:spring-boot-micrometer-tracing-opentelemetry")
implementation("io.micrometer:micrometer-tracing-bridge-otel")
implementation("io.opentelemetry:opentelemetry-exporter-otlp")
```

The first is Spring Boot's OpenTelemetry SDK, an `OpenTelemetry` bean, and its tracing configuration (sampler, span processors, the OTLP exporter's settings). The second is Micrometer's bridge to it: Spring MVC observes every HTTP request, and the bridge turns the observation into a span, so a request is the parent span of the command it dispatches. The third is the OTLP exporter. Spring Boot manages their versions; the `opentelemetry-api` line of Chapter 1 takes the catalog's version, `1.68.0`, the one Spring Boot 4.2 manages, so the API and the SDK match. The demo does not add `spring-boot-starter-opentelemetry`: it also brings Micrometer's OTLP registry, which would take the place of the `SimpleMeterRegistry` of Step 2 and push the meters to an OTLP endpoint.

Then configure the tracing in `spring-app/src/main/resources/application.yml`:

```yaml
streamrune:
  tracing:
    # The framework's spans (command, lock, event store, subscription, projection, outbox, saga) go
    # through the OpenTelemetry SDK of Spring Boot (management.* below). Every area is on unless its
    # key switches it off; without the eventstore/... spans, for example:
    #   event-store:
    #     enabled: false
    enabled: true

management:
  tracing:
    sampling:
      # Every trace, for the demo. A production deployment keeps a share of them (0.1 is Spring
      # Boot's default).
      probability: 1.0
    export:
      # Off: the spans are made and dropped. MANAGEMENT_TRACING_EXPORT_ENABLED=true sends them over
      # OTLP to the endpoint below; docker-compose.yml's tracing profile runs Jaeger there and points
      # the backend at it.
      enabled: false
  opentelemetry:
    resource-attributes:
      "[service.name]": ecommerce-spring
      # Which instance sent a span: the host name (in Docker, the container's, so the two backends
      # of the two-backends profile differ), else an id drawn at each start.
      "[service.instance.id]": ${HOSTNAME:${random.uuid}}
    tracing:
      export:
        otlp:
          endpoint: http://localhost:4318/v1/traces
```

`streamrune.tracing.enabled` is the framework's master switch, `true` by default; `false` starts no StreamRune span at all and leaves Spring's own spans alone. Each area has a switch of its own, `streamrune.tracing.<area>.enabled`, also `true` by default: `command` (`command/…`), `subscription` (`subscription/…/deliver`), `projection` (`projection/…/process`), `event-store` (`eventstore/…`, snapshots included), `lock` (`lock/acquire`), `outbox` (`outbox/relay`, `outbox/publish`) and `saga` (`saga/…`). The sampler keeps every trace here, so that every order you place shows up; a production deployment keeps a share, and the default parent-based sampler then follows the decision of the request that started the trace. The export is off: the spans are made and dropped, so a run without a collector logs no export errors. `MANAGEMENT_TRACING_EXPORT_ENABLED=true`, which Spring reads as `management.tracing.export.enabled`, sends them to the OTLP endpoint over HTTP. `service.name` is the name Jaeger lists the application under, and `service.instance.id` tells two instances of it apart: StreamRune's attributes name types and ids, never the process, so with two backends sending to one Jaeger only this resource attribute says which one emitted a span. Jaeger shows it under the span's *Process*. It is the host name, which Docker sets to the container's short id (the `CONTAINER ID` that `docker ps` lists), or, where `HOSTNAME` is not set, an id Spring draws at each start. In a Spring native image the export switch is fixed when the image is built.

**3b. Hand the bean to what the application builds.** The integration cannot reach the components `StreamRuneConfig` builds itself, so each of them takes the bean. `StreamRuneConfig` imports it:

```java
import org.streamrune.core.tracing.StreamRuneTracing;
```

and each of these bean methods gains a parameter, `StreamRuneTracing tracing`, and one call — nine methods in all: `commandBus`, `aggregateLocker`, `projectionRunner`, `orderFulfillmentSagaRunner`, `orderFulfillmentTimeoutRunner` and the four subscriptions:

```java
StreamRuneTracing tracing, // a new parameter of each bean method below
.tracing(tracing) // commandBus, projectionRunner, the saga and timeout runners, the four subscriptions
.traced(tracing); // aggregateLocker, on the locker withDedicatedPool returns
```

- **`commandBus`**: `.tracing(tracing)` after `.interceptors(...)`. The builder adds the framework's `TracingCommandInterceptor` ahead of every listed interceptor, in the outermost slot of the canonical order (`CommandInterceptorOrdering.ORDER_TRACING`), even though the bus is given an explicit list, so the `command/<CommandType>` span covers auditing, authorization and validation too. Do not list the interceptor yourself.
- **`aggregateLocker`**: `traced(tracing)` returns a locker on the same pool that starts a `lock/acquire` span around each acquisition. The bus does not trace a locker it is given, so the bean is the traced one (Step 4b shows the whole method).
- **`projectionRunner`**: `.tracing(tracing)` decorates each projection it runs, which then starts a `projection/<name>/process` span per batch.
- **`orderFulfillmentSagaRunner`** and **`orderFulfillmentTimeoutRunner`**: `.tracing(tracing)`. The runner starts a `saga/<SagaType>/step` span for each event it handles, the timeout runner a `saga/<SagaType>/timeout` span for each saga it times out, and a compensation runs in a `saga/<SagaType>/compensate` span. The saga type is the saga's name, `order-fulfillment` (`OrderFulfillmentSaga.sagaType()`, Chapter 11).
- **The four `PollingEventSubscription` beans** (`orderFulfillmentSagaSubscription`, `paymentProcessSubscription`, `orderCancellationSubscription`, `orderShipmentSubscription`): `.tracing(tracing)` wraps the listener, which starts a `subscription/<name>/deliver` span for each batch it delivers.

The listing of `StreamRuneConfig` at the end of the chapter has every one of them.

**3c. Run Jaeger and place an order.** Jaeger collects the spans and shows them. It joins `docker-compose.yml` behind a profile of its own, `tracing`, so that `docker compose up` starts it only when asked; the `backend` service gets the two variables that turn its export on and point it at Jaeger. The listing is the whole file as it stands at the end of this chapter, with the services of Chapter 13 — the backend built from your JAR and the `notifications-service/` you copied. What this chapter adds is the `jaeger` service and the two variables under `backend` that send the spans to it; if you adapted your file (other host ports, say), carry those additions over rather than replacing it. Replace `docker-compose.yml` with the stack of this chapter:

```yaml
services:
  postgres:
    image: postgres:17
    environment:
      POSTGRES_DB: streamrune_ecommerce
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: postgres
    ports:
      - "5432:5432"
    volumes:
      - pgdata:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U postgres"]
      interval: 2s
      timeout: 5s
      retries: 10

  rabbitmq:
    image: rabbitmq:3-management
    ports:
      - "5672:5672"
      - "15672:15672"
    healthcheck:
      # check_port_connectivity, not ping: ping answers as soon as the Erlang node runs, seconds
      # before the AMQP listener accepts connections, and the backend and the notifications
      # service connect the moment this check passes.
      test: ["CMD", "rabbitmq-diagnostics", "-q", "check_port_connectivity"]
      interval: 5s
      timeout: 10s
      retries: 10

  backend:
    build:
      context: .
      dockerfile: Dockerfile.backend
    ports:
      - "8080:8080"
    environment:
      SPRING_DATASOURCE_URL: jdbc:postgresql://postgres:5432/streamrune_ecommerce?socketTimeout=32
      SPRING_DATASOURCE_USERNAME: postgres
      SPRING_DATASOURCE_PASSWORD: postgres
      RABBITMQ_HOST: rabbitmq
      RABBITMQ_USERNAME: guest
      RABBITMQ_PASSWORD: guest
      APP_SAGA_FULFILLMENT_TIMEOUT: ${APP_SAGA_FULFILLMENT_TIMEOUT:-15m}
      APP_SAGA_TIMEOUT_POLL_INTERVAL: ${APP_SAGA_TIMEOUT_POLL_INTERVAL:-10s}
      # The export of the spans (false unless set): with true, the backend sends them over OTLP to
      # the jaeger service of the tracing profile.
      MANAGEMENT_TRACING_EXPORT_ENABLED: ${MANAGEMENT_TRACING_EXPORT_ENABLED:-false}
      MANAGEMENT_OPENTELEMETRY_TRACING_EXPORT_OTLP_ENDPOINT: http://jaeger:4318/v1/traces
    # The backend starts without the broker: its outbox publisher connects on the first publish.
    # Waiting for the broker lets the first integration events go out at once.
    depends_on:
      postgres:
        condition: service_healthy
      rabbitmq:
        condition: service_healthy

  notifications-service:
    build:
      context: .
      dockerfile: notifications-service/Dockerfile
    ports:
      - "8090:8090"
    environment:
      RABBITMQ_HOST: rabbitmq
      RABBITMQ_USERNAME: guest
      RABBITMQ_PASSWORD: guest
    # The service's SQLite file, /data/notifications.db, outlives the container on this volume.
    volumes:
      - notifications-data:/data
    depends_on:
      rabbitmq:
        condition: service_healthy

  # Jaeger, started only with the tracing profile, and the backends' spans exported to it:
  #   MANAGEMENT_TRACING_EXPORT_ENABLED=true docker compose --profile tracing up -d --build
  # Its UI is http://localhost:16686. It takes OTLP over gRPC on 4317 and over HTTP on 4318, where
  # an app started outside Compose sends its spans too, and keeps the traces in memory.
  jaeger:
    profiles: ["tracing"]
    image: jaegertracing/jaeger:2.22.0
    ports:
      - "16686:16686"
      - "4317:4317"
      - "4318:4318"

volumes:
  pgdata:
  notifications-data:
```

`jaegertracing/jaeger` runs Jaeger in one process, with the traces in memory: the UI on port 16686, and OTLP over gRPC on 4317 and over HTTP on 4318. Start it, and the application with its export on (stop the application first if it runs):

```bash
docker compose --profile tracing up -d jaeger
MANAGEMENT_TRACING_EXPORT_ENABLED=true ./gradlew :spring-app:bootRun
```

The application sends its spans to port 4318 of `localhost`, the endpoint of `application.yml`. The whole stack in Compose does the same with `MANAGEMENT_TRACING_EXPORT_ENABLED=true docker compose --profile tracing up -d --build`, after `./gradlew :spring-app:bootJar :notifications-service:quarkusBuild`; there the backend sends to `http://jaeger:4318/v1/traces`. Place an order:

```bash
curl -s -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -H "X-User-Id: c-1" -H "X-User-Role: CUSTOMER" \
  -d '{"orderId": "o-trace-1", "customerId": "c-1", "lines": [{"productId": "p-1", "quantity": 1}]}'
```

Open `http://localhost:16686`, pick the service `ecommerce-spring` and the operation `command/PlaceOrder`, and open the trace. Jaeger's query API lists the services as well:

```bash
curl -s http://localhost:16686/api/v3/services
```

```json
{"services":["ecommerce-spring"]}
```

The same API returns the traces, for a check without a browser. A trace search needs a time window, `query.start_time_min` and `query.start_time_max`, as RFC 3339 times; the line below asks for the last hour (the first `date` is the macOS form, the second the GNU one) and prints the names of the spans it finds:

```bash
FROM=$(date -u -v-1H +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u -d '1 hour ago' +%Y-%m-%dT%H:%M:%SZ)
TO=$(date -u +%Y-%m-%dT%H:%M:%SZ)
curl -s "http://localhost:16686/api/v3/traces?query.service_name=ecommerce-spring&query.operation_name=command%2FPlaceOrder&query.start_time_min=$FROM&query.start_time_max=$TO" \
  | jq -r '.result.resourceSpans[].scopeSpans[].spans[].name' | sort | uniq -c
```

**What the trace of `PlaceOrder` holds.** One trace covers the request:

```
http post /api/orders                          SERVER    Spring MVC, through Micrometer's bridge
├── eventstore/read                            INTERNAL  OrderPricing reads the product's stream
└── command/PlaceOrder                         INTERNAL  streamrune.aggregate.id=o-trace-1
    ├── lock/acquire                           INTERNAL  streamrune.lock.outcome=ACQUIRED
    ├── eventstore/load                        INTERNAL  streamrune.event.count=0, streamrune.snapshot.used=false
    │   └── eventstore/load/deserialize        INTERNAL
    └── eventstore/append                      INTERNAL  streamrune.append.outcome=APPENDED, streamrune.expected.version=0
        └── eventstore/append/serialize        INTERNAL
```

`command/PlaceOrder` carries `streamrune.command.type`, `streamrune.command.id`, `streamrune.aggregate.type`, `streamrune.aggregate.id` and `streamrune.stream.id` (`order:o-trace-1`), set when the span starts, so a command that fails before it commits carries its stream too. The lock is the `PgAdvisoryLocker` of Chapter 12, traced through `traced(tracing)`; the load replays the stream (`streamrune.event.count=0` for a new order), and the append writes `OrderPlaced`. A failure marks its span `ERROR` with the exception's type, its own message and its stack trace. An expected outcome is an attribute and no error. A command its domain refuses (a decider's `DomainException`, or the authorization or the validation in front of it) is the domain's answer, not a failure: its span keeps the unset status, as an HTTP server span does for a `4xx`, records no exception, and names the refusal by its type alone, `streamrune.command.rejection.type=org.streamrune.core.DomainException`, never by its message. So are a saga's forward command that the saga forward fence of Chapter 11 refused (`streamrune.command.outcome=FENCED`), a lock that waited past its timeout (`streamrune.lock.outcome=TIMEOUT`), an append that lost the optimistic-lock check (`streamrune.append.outcome=CONFLICT`) and a saga event held back (`streamrune.saga.step.outcome=DEFERRED`). A compensation command its domain refuses is a failure of the saga, because the undo did not happen: its `saga/…/compensate` span is `ERROR`, and it records the refusal by its type alone too.

**What follows, in traces of their own.** Everything the order sets off runs later, on other threads, and starts a trace of its own. The bus stores the span of each command in the metadata of the events it appends, and a span that handles those events carries a *link* to it; Jaeger shows a link under the span's *References*, and opens the linked trace from there:

- `subscription/order-fulfillment-saga/deliver` (kind `CONSUMER`, `streamrune.batch.size`) delivers a batch of events to the saga runner, linked to the command of its first event. Under it, `saga/order-fulfillment/step` handles `OrderPlaced`, with `streamrune.saga.id=fulfillment-o-trace-1` and `streamrune.saga.step.outcome=ADVANCED`, linked to `command/PlaceOrder`. The command the step dispatches runs on the saga's thread, so `command/InitiatePayment` and its lock, load and append nest under the step. A batch with the events of several sagas holds one `saga/…/step` span per event under the one delivery span, and the steps of different sagas overlap in time, up to four at once: each runs on a worker thread, which the runner hands the delivery's trace context, and the delivery span ends after the last of them.
- `subscription/payment-process-manager/deliver` holds `command/CapturePayment`, whose append writes the payment's outbox entry (`streamrune.outbox.entry.count=1`).
- The next steps of the saga follow the same shape: one linked to `CapturePayment` dispatches `command/ReserveStock`, one linked to `ReserveStock` dispatches `command/ConfirmOrder`, and the last, linked to `ConfirmOrder`, ends with `streamrune.saga.step.outcome=COMPLETED`.
- `outbox/relay` covers one batch the outbox poller claimed, with `streamrune.outbox.published` and `streamrune.outbox.failed`. Under it, one `outbox/publish` (kind `PRODUCER`) per entry hands it to RabbitMQ, with `streamrune.outbox.entry.id` and `streamrune.outbox.payload.type` (`PaymentCaptured`, `OrderConfirmed`), linked to the command whose append wrote the entry.
- `projection/orders/process` and the spans of the other projections cover each batch a projection processes, with `streamrune.batch.size`; they read the global stream in batches of any orders, and carry no link.

Background work that finds nothing to do starts no span: an idle subscription's poll, an outbox poll that claims nothing and a timeout scan without a saga past its deadline add no trace, so a quiet application exports nothing but its own requests.

**Switching an area off.** `streamrune.tracing.event-store.enabled=false` keeps every span but the `eventstore/…` ones, for example when the JDBC spans of the OpenTelemetry Java agent already show the store's time. Restart the application with it:

```bash
MANAGEMENT_TRACING_EXPORT_ENABLED=true ./gradlew :spring-app:bootRun \
  --args='--streamrune.tracing.event-store.enabled=false'
```

and the next `command/PlaceOrder` holds `lock/acquire` and nothing more. In `application.yml` the same switch is `event-store: enabled: false` under `streamrune.tracing`, the example the comment there shows; an environment variable sets it too, `STREAMRUNE_TRACING_EVENTSTORE_ENABLED=false` (Spring drops the dash from the name). The Quarkus app reads the dash as an underscore, `STREAMRUNE_TRACING_EVENT_STORE_ENABLED=false`, and ignores Spring's spelling.

**Without the SDK: the Java agent.** The integration falls back to the global OpenTelemetry when the application has no `OpenTelemetry` bean. An application started with the OpenTelemetry Java agent (`-javaagent:opentelemetry-javaagent.jar`) needs no SDK dependency and no code: the agent registers the global instance before Spring starts, StreamRune's spans go through it, and the agent's own spans (HTTP, JDBC, the RabbitMQ client) join the same traces, the JDBC ones under `eventstore/load` and `eventstore/append`, the broker's under `outbox/publish`. The integration reads the global instance once, while it starts: an SDK the application registers globally itself is registered before the application context starts, or is an `OpenTelemetry` bean. For the demo's spring-app, remove the three dependencies of 3a to trace through the agent.

**What a span carries, and what it does not.** The attributes name types (command, event, aggregate, saga, payload), configured names (subscription, projection), counts, versions and outcomes, and the ids the command span carries: aggregate, stream, command, saga and outbox entry. Nothing is taken from an event's payload, a metadata value or the baggage, from an `@Encrypted` field (neither the value nor its ciphertext), or from SQL, and no attribute is filled from the request's user id or role or from the crypto subject. The ids are exported as they are, though, so an id that names a person is in every trace of its aggregate: in this demo the customer id is also the `X-User-Id` and the encryption subject, so it appears as `streamrune.aggregate.id`/`stream.id` on the customer's commands, and forgetting the customer (Chapter 7) shreds the key of the events but does not reach the traces Jaeger holds. An id passes through `LogSanitizer.sanitizeForTrace`, which removes control, separator and format characters and cuts a longer value after its first 256 characters. The span of a failure records the exception's own message, sanitized the same way as free text and cut at 256 characters, without the messages of its causes: a message of yours must not quote personal data. A refused command exports no message at all, which keeps out the ids the demo's refusals name (`Customer already registered: cust-alice`). A subscription's delivery span clears the OpenTelemetry baggage while its listener runs, so no caller's baggage, `role` included, travels with the listener's own calls.

**What it costs.** Without OpenTelemetry, or with the master switch or an area off, a traced call costs one branch. With OpenTelemetry present a command makes about six spans (the command, the lock, the load and its deserialization, the append and its serialization); a span the sampler drops still exists, as a non-recording span of about 0.2 µs, so its context can link the later spans. A recorded span costs what the SDK does with it: the batch span processor, and the exporter's network call. Switching an area off removes its spans and their cost.

**Stopping Jaeger.** The traces live in Jaeger's memory until it stops. When you are done with the chapter, stop the stack, Jaeger included, with the command below; `-v` also removes the `pgdata` volume, so the database starts empty the next time:

```bash
docker compose --profile tracing down -v
```

> **Quarkus and Micronaut.** Both apps trace the same way, each through its framework's SDK. `quarkus-app` depends on `io.quarkus:quarkus-opentelemetry`, whose SDK is off unless `QUARKUS_OTEL_SDK_DISABLED=false` (it then exports over OTLP gRPC to `quarkus.otel.exporter.otlp.traces.endpoint`, `localhost:4317`); while the SDK is off the integration's tracing is `StreamRuneTracing.NOOP`, so the Quarkus app starts no span and stores no span context in its events. The extension also brings an observability Dev Service, which in dev mode would start a Grafana LGTM container and point the exporter at it over HTTP; the app switches it off (`%dev.quarkus.observability.enabled=false`), so `QUARKUS_OTEL_SDK_DISABLED=false ./gradlew :quarkus-app:quarkusDev` sends its spans to the Jaeger of this step; `micronaut-app` on `micronaut-tracing-opentelemetry-http` and `opentelemetry-exporter-otlp`, whose exporter is `none` unless `OTEL_TRACES_EXPORTER=otlp` (it then exports over OTLP HTTP to `otel.exporter.otlp.endpoint`, `localhost:4318`). Their integrations build the command bus, so it is traced with the apps' `PgAdvisoryLocker`; the apps hand the bean to the saga runner and timeout runner they produce (`StreamRuneProducer`, `StreamRuneFactory`) and to the subscriptions of `EcommerceSubscriptionLifecycle`. The services are `quarkus-ecommerce` and `micronaut-ecommerce`, and each names its instance in `service.instance.id` as the Spring app does: `quarkus.otel.resource.attributes` gives the host name, else the id Quarkus draws at each start (`quarkus.uuid`), and Micronaut's `otel.resource.attributes` an id drawn at each start. The `streamrune.tracing.*` keys are the same, and on Quarkus they are runtime configuration: a deployment switches an area without a rebuild. `PlaceOrderTraceIT` of each app places an order and checks its trace: the command with the lock, the load and the append under it, and the saga's first step linked to the command.

### Step 4: Verify StreamRuneHealthIndicator

`StreamRuneAutoConfiguration` registers `StreamRuneHealthIndicator` automatically when a `DataSource` bean and the `HealthIndicator` interface are on the classpath. It takes the application's `EventStore`, `SubscriptionHealthContributor` and `BackgroundRelayHealthContributor` beans when they exist. No explicit bean declaration is needed.

The indicator performs these checks:

1. Opens a JDBC connection to the `DataSource` and calls `conn.isValid(3)`. If this fails, the overall status is `DOWN` with an `error` detail.
2. When the database is up, it asks the application's `EventStore` for the head of the event stream (`lastGlobalOffset()`) and reports it as `eventStore.lastGlobalOffset` in the details, the same call on every backend. A failure of that read (e.g. the table not yet migrated, or no answer within two seconds) is reported as an `eventStore.error` detail but does not flip the overall status.
3. When a `SubscriptionHealthContributor` bean is present, reports each subscription's `state`, `lag`, `errorCount`, `status`, and `role` (its role under its lease, `LEADING` or `STANDBY`), whether it has `begun`, the `startOffset` it began at, and a `reason` when it reads `DEGRADED`. A subscription whose checkpoint or stream head cannot be read reads `DEGRADED` and says so in its `reason`. If any subscription is `DOWN`, the overall health status becomes `DOWN`.
4. Reports every background relay registered with the `BackgroundRelayHealthContributor` as a `relay.<name>` detail with `status`, `started`, `alive`, and `consecutiveFailures`. A relay that was started but whose poll thread has died is `DOWN`, and that turns the overall status `DOWN`: without this check `/actuator/health` would read `UP` while the outbox stopped publishing or dead-lettered commands stopped being replayed. A relay that is running but whose recent poll cycles failed (its database is unreachable, say) reads `DEGRADED` in its own block and leaves the overall status alone. The outbox relay reads `DEGRADED` as well while it runs and delivers nothing, because the broker is down or an exchange or a binding is missing; its detail `deliveries` says so, the entries stay `PENDING`, and the backlog shows in `streamrune.outbox.pending` (Chapter 13, Step 4). The framework registers the relays it builds; in the demo those are the outbox relay (`relay.outbox-relay`), the outbox, inbox, dead-letter and saga dead-letter retention sweepers, and the saga compensation-retry sweeper. A relay you build yourself registers itself: the demo's `deadLetterRetryRunner` bean (Chapter 14) replaces the framework's runner and calls `relayHealth.registerDlqRetryRunner(runner)`, so it appears as `relay.dead-letter-retry`.

The indicator is exposed under the bean name `streamRune` at `/actuator/health/streamRune`. The full health response at `/actuator/health` aggregates it alongside Spring's built-in `db` and `diskSpace` indicators.

No additional code is required for this step. Proceed to Step 5 and return here to verify once the application is running.

### Step 4b: Watch the Aggregate Lock's Pool

The aggregate lock of Chapter 12 holds a connection of a pool of its own for the whole run of every command. That pool is no `DataSource` bean, so neither Spring Boot's pool meters nor its `db` check see it, and a pool whose connections are all taken shows only in the `LockException`s of the commands that waited ten seconds for one (Chapter 12, Step 2b). `PgAdvisoryLocker.withDedicatedPool` takes a fifth argument for that, a HikariCP `MetricsTrackerFactory`: given `new MicrometerMetricsTrackerFactory(meterRegistry)`, the pool reports to the app's `MeterRegistry` (the `SimpleMeterRegistry` Actuator provides). `StreamRuneConfig` imports `com.zaxxer.hikari.metrics.micrometer.MicrometerMetricsTrackerFactory` and `io.micrometer.core.instrument.MeterRegistry`, and the locker's bean takes the registry:

```java
@Bean(destroyMethod = "close")
public PgAdvisoryLocker aggregateLocker(
    @Value("${spring.datasource.url}") String url,
    @Value("${spring.datasource.username}") String username,
    @Value("${spring.datasource.password}") String password,
    @Value("${spring.datasource.hikari.maximum-pool-size:10}") int applicationPoolSize,
    MeterRegistry meterRegistry,
    StreamRuneTracing tracing) {
  return PgAdvisoryLocker.withDedicatedPool(
          url,
          username,
          password,
          applicationPoolSize,
          new MicrometerMetricsTrackerFactory(meterRegistry))
      .traced(tracing);
}
```

The `tracing` parameter and `traced(tracing)` are those of Step 3: the locker the pool's meters watch is the one that traces `lock/acquire`.

The pool's meters carry Hikari's names and the pool's name as their tag, `pool=streamrune-advisory-lock`:

| Meter | Type | What it shows |
|---|---|---|
| `hikaricp.connections.active` | Gauge | The connections the commands hold: one for each command in flight, from its lock to its end |
| `hikaricp.connections.idle` | Gauge | The connections free for the next command |
| `hikaricp.connections.pending` | Gauge | The commands waiting for a connection |
| `hikaricp.connections.max` | Gauge | The pool's size, the application pool's: ten unless set |
| `hikaricp.connections.timeout` | Counter | The waits for a connection that ran out after ten seconds |
| `hikaricp.connections.acquire` | Timer | How long a command waited for its connection |
| `hikaricp.connections.usage` | Timer | How long a command held it |

**What saturation looks like.** `active` stands at `max` and `pending` is above zero: every lock connection is held, and the next commands wait for one. A burst that drains within the ten seconds shows as a peak of `pending` and a longer `acquire`. One that does not shows in `timeout`: each of those commands fails its attempt with a `LockException`, the bus tries it again, and once its attempts are spent it is dead-lettered (Chapter 12, Step 2b; Chapter 14), so the dead-letter gauges of Step 2 rise with it. Alert on `pending` above zero for longer than a burst lasts, and on any `timeout`. A pool that saturates under the load it must carry is too small for it: raise `spring.datasource.hikari.maximum-pool-size`, which sizes both pools, for the commands each backend runs at once — the saga's steps among them, up to four at once (Chapter 11, Step 6) — below PostgreSQL's `max_connections` (Chapter 17). The application's own pool reports the same names under its own `pool` tag, which is why the query of Step 7 names the tag.

> **Quarkus and Micronaut.** Both apps hand the locker the same tracker on the app's `MeterRegistry`: `StreamRuneProducer#aggregateLocker`, whose pool has the application pool's size, twenty, and `StreamRuneFactory#aggregateLocker`, whose pool has the application pool's size, ten unless `datasources.default.maximum-pool-size` sets it. Quarkus serves the meters at `/q/metrics` in Prometheus' format (`hikaricp_connections_active{pool="streamrune-advisory-lock"}`), Micronaut at `/metrics/hikaricp.connections.active`. The `AggregateLockerWiringIT` of each app checks the meters: the pool's size, the gauge of the waiting commands, the counter of the waits that ran out, and a held lock counted as an active connection.

### Step 5: Create EventExplorerController

The controller of this step exposes three endpoints on `/api/events`: two that read the event history for an `ADMIN`, and a live feed that is open to every caller. What the open feed may say about an event is a decision of its own, shared by the three apps, so it gets a class of its own next to the access rule of Chapter 9. Create `queries/src/main/java/org/streamrune/ecommerce/queries/access/LiveFeedFrame.java`:

```java
package org.streamrune.ecommerce.queries.access;

import java.util.LinkedHashMap;
import java.util.Map;
import org.streamrune.core.EventEnvelope;

/**
 * What the open live feed, {@code GET /api/events/sse}, says about one event: that an event of this
 * type happened to an aggregate of this type, when, and where it stands in the global stream. The
 * three applications build every frame of the feed here.
 *
 * <p><b>A frame names no stream.</b> It carries no stream id, no aggregate id, no version within a
 * stream and no payload. A stream id holds a customer id or an order id, and the feed cannot ask
 * who is calling: a browser's {@code EventSource} sends no {@code X-User-Id} and no {@code
 * X-User-Role}, so every connection is anonymous. What an anonymous caller may not learn is
 * therefore left out for everyone, an {@code ADMIN} included. A caller of the feed learns that a
 * customer registered or that an order was placed, and when; not which customer, and not which
 * order.
 *
 * <p><b>Where the detail is.</b> A view that wants to know what changed reads it from the guarded
 * endpoints, with the caller's two headers: the customer and order reads ({@link
 * OwnerOrAdminAccess}), and for an {@code ADMIN} the event history, {@code GET /api/events}. The
 * frame is the signal to read again; the aggregate type and the event type say which read.
 */
public final class LiveFeedFrame {

  private LiveFeedFrame() {}

  /**
   * The frame of one event, with its fields in the order they are written.
   *
   * @param event an event of the global stream
   * @return {@code globalOffset}, {@code aggregateType}, {@code eventType} and {@code timestamp},
   *     and nothing else
   */
  public static Map<String, Object> of(EventEnvelope event) {
    Map<String, Object> frame = new LinkedHashMap<>();
    frame.put("globalOffset", event.globalOffset().value());
    frame.put("aggregateType", event.aggregateType().value());
    frame.put("eventType", event.eventType().value());
    frame.put("timestamp", event.metadata().timestamp().toString());
    return frame;
  }
}
```

The frame says what the feed tells; the reader says what the feed may cost. A connection of the open feed is anonymous, so everything the app does for one connection it does for anybody, as often as they connect. Two rules follow. A connection starts at the head of the global stream and is sent what is stored while it is open: a caller who could ask for the history would make the app read and decrypt every event of the store. And the app reads the store once for all its connections: one reader polls the global stream and hands each frame to every connected client, and the feed takes a bounded number of connections. The connection that would be one more is refused with an exception of its own. Create `LiveFeedFullException.java` in the same package:

```java
package org.streamrune.ecommerce.queries.access;

import java.io.Serial;

/**
 * The open live feed has no place for another connection: thrown by {@link LiveFeed#admit} when
 * {@link LiveFeed#MAX_CONNECTIONS} clients are connected. Each application answers it with {@code
 * 503 Service Unavailable} and a {@code Retry-After} of {@link LiveFeed#RETRY_AFTER_SECONDS}
 * seconds.
 *
 * <p>{@code 503} and not {@code 429}: the limit is the application's, shared by every caller, and
 * says nothing about how many requests this caller sent. The feed cannot tell its callers apart, so
 * it has nobody to count requests for.
 */
public final class LiveFeedFullException extends RuntimeException {

  @Serial private static final long serialVersionUID = 1L;

  public LiveFeedFullException(int places) {
    super(
        "The live feed serves "
            + places
            + " connections at once and all of them are taken; try again in a few seconds");
  }
}
```

Then create `LiveFeed.java` next to it:

```java
package org.streamrune.ecommerce.queries.access;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStore;
import org.streamrune.core.types.GlobalOffset;

/**
 * The reader behind the open live feed, {@code GET /api/events/sse}: one thread per application,
 * the same loop in the three applications. It polls the global stream once per {@link
 * #POLLING_INTERVAL} and hands the frame of every event it reads to every connected client. An
 * application takes a {@link Place} for a connection and hands it a {@link Client} that writes to
 * its own kind of response stream.
 *
 * <p><b>What a connection costs.</b> The feed is open to every caller, so what one connection costs
 * the application is what any number of anonymous callers can make it pay. The event store is asked
 * by the one reader: one read of the global stream per polling interval, however many clients are
 * connected, and one read of its head in an interval in which clients joined. An event is read, and
 * its {@code @Encrypted} fields are decrypted, once per application and not once per connection. A
 * connection costs its socket and the frames buffered for it, and the feed has {@link
 * #MAX_CONNECTIONS} places: {@link #admit} refuses the connection that would be one more, and the
 * application answers it {@code 503 Service Unavailable} with {@code Retry-After}.
 *
 * <p><b>A place nobody follows.</b> A place is taken before the answer starts, and its client is
 * registered when the web framework subscribes the response stream. A framework does not always get
 * that far: Quarkus, for one, does not subscribe the stream of a request whose connection was reset
 * before the answer is written. Such a place has no client that could leave, so nothing else would
 * ever free it, and a caller who abandons a hundred requests would leave the feed full until the
 * application restarts. A place that is not followed within {@link #FOLLOW_TIMEOUT} is therefore
 * free again: {@link #admit}, the reader's round and {@link #openConnections} drop the pending
 * places that are older. A client that is registered on a place that was dropped is completed at
 * once, and reconnects. A subscription takes milliseconds, so the timeout is far above what a
 * served connection needs and far below what a caller would have to wait for a place. Taking the
 * place only when the stream is subscribed would need no such rule, but by then the answer has
 * started, and the connection that is one too many could not be refused with a status any more.
 *
 * <p><b>The places add up.</b> The number of places taken is the number of pending places (taken,
 * not followed yet) plus the number of registered clients. The feed keeps these two collections and
 * no counter beside them: a place leaves the first when it is followed or dropped, a client leaves
 * the second when it left, was dropped or was completed, and removing either twice changes nothing.
 * The number can therefore not drift, in either direction.
 *
 * <p><b>When the reader runs.</b> It starts with the first client and ends when the last one has
 * left, so an application nobody watches reads nothing. Nothing is lost by stopping: a connection
 * starts at the head, so a reader that starts again has no position to keep. {@link #close} ends it
 * when the application stops. Whatever ends the reader's thread, an {@code Error} included, its
 * clients are told and the feed knows that it has no reader: the next client starts a new one.
 *
 * <p><b>The feed is live.</b> A connection starts at the head of the global stream. Nothing that
 * was stored before the client connected is sent to it, whatever the request carries, and no
 * connection makes the reader go back. A view that wants what happened earlier reads it from the
 * guarded endpoints: the lists of the read models, and for an {@code ADMIN} the event history,
 * {@code GET /api/events}.
 *
 * <p><b>The opening frame, and why no event after it is missed.</b> A client that has received the
 * comment frame {@code : connected} receives a frame for every event stored from then on, for as
 * long as it stays connected. The order of three steps makes that true:
 *
 * <ol>
 *   <li>{@link Place#follow} registers the client;
 *   <li>the reader, in its next round, takes the clients registered so far and <em>then</em> reads
 *       the head of the global stream, {@code EventStore.lastGlobalOffset()}; that offset, {@code
 *       H}, is where these clients start;
 *   <li>the reader sends them {@code : connected} and from then on hands them every event it reads
 *       whose offset is above {@code H}.
 * </ol>
 *
 * <p>The event store's contract for the head is that an event which becomes readable after {@code
 * lastGlobalOffset()} returned has a greater offset than the one returned. An event stored after
 * the client received {@code : connected} became readable after step 2, so its offset is above
 * {@code H}. The reader's own position is a head it read earlier or the offset of an event it has
 * read, so it is at or below {@code H}; from there it reads the global stream in offset order, as
 * every polling subscription does, so it reaches every event above {@code H}, and by then the
 * client is among the clients it hands frames to, because the client was registered before {@code
 * H} was read. Had the head been read first and the client registered afterwards, an event stored
 * between the two would be above that head and could be read and handed out before the client was
 * there to receive it. An event at or below {@code H} is never sent to the client: it was stored
 * before the client's {@code : connected}. Events stored while a client is away are not sent after
 * it reconnects; the client reads its lists again instead.
 *
 * <p><b>A client that cannot keep up.</b> The reader never waits for a client: a {@link Client}
 * takes a frame without blocking, and the response stream behind it buffers a bounded number of
 * frames for a client that reads slowly. A client whose buffer is full is dropped: its stream
 * fails, its place is free again and it reconnects. A slow or dead client therefore never holds up
 * the reader, which is all the clients share, and a client whose write fails is dropped alone.
 *
 * <p><b>A client that went away.</b> The reader forgets a client within one polling interval of
 * {@link Client#isGone} turning {@code true}. A server that learns of a closed connection only when
 * a write to it fails gets that write from the keep-alive: a comment frame after every {@link
 * #KEEP_ALIVE_INTERVAL} without an event.
 *
 * <p><b>An application that stops.</b> {@link #close} completes every client and returns when the
 * reader has ended, so no open stream holds a shutdown that waits for requests in flight, and no
 * read is under way when the data source closes.
 */
public final class LiveFeed implements AutoCloseable {

  /** How long the reader waits before it asks the store again. */
  public static final Duration POLLING_INTERVAL = Duration.ofSeconds(1);

  /** How long the feed stays without a frame before the reader sends a keep-alive comment. */
  public static final Duration KEEP_ALIVE_INTERVAL = Duration.ofSeconds(5);

  /**
   * How many clients the feed serves at once. A browser tab holds one connection, so a hundred is
   * far more than a demo is shown to, and it bounds what anonymous callers can hold: a hundred
   * sockets and the frames buffered for them.
   */
  public static final int MAX_CONNECTIONS = 100;

  /**
   * The {@code Retry-After} of the answer to a connection the feed has no place for, in seconds. A
   * place is free again within seconds of its client leaving.
   */
  public static final int RETRY_AFTER_SECONDS = 5;

  /**
   * How long a place waits for its client. A framework registers the client of a connection within
   * milliseconds of taking the place; a place that is still pending after this long belongs to a
   * request the framework gave up, and is free again.
   */
  public static final Duration FOLLOW_TIMEOUT = Duration.ofSeconds(5);

  /** The text of the opening comment frame; the line on the wire is {@code : connected}. */
  public static final String CONNECTED_COMMENT = " connected";

  /** The text of the keep-alive comment frame; the line on the wire is {@code : keepalive}. */
  public static final String KEEP_ALIVE_COMMENT = " keepalive";

  /** The name of the reader's thread. */
  public static final String READER_THREAD_NAME = "live-feed-reader";

  private static final int BATCH_SIZE = 100;

  /** How long {@link #close} waits for a read that is under way. */
  private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(10);

  /**
   * One connected client, as its application's response stream sees it. The reader calls every
   * method from its one thread, and no method may wait for the client: {@link #comment} and {@link
   * #event} hand the frame to a response stream that buffers it, and a stream whose buffer is full
   * fails itself and from then on answers {@link #isGone} with {@code true}.
   */
  public interface Client {

    /** Whether the client disconnected or was dropped; the reader then forgets it. */
    boolean isGone();

    /** Takes a comment frame: a line that starts with a colon and carries no event. */
    void comment(String text) throws Exception;

    /**
     * Takes the frame of one event.
     *
     * @param globalOffset the event's global offset, the frame's {@code id}
     * @param frame the event's {@link LiveFeedFrame}, the frame's {@code data}; one unmodifiable
     *     map for all the clients
     */
    void event(long globalOffset, Map<String, Object> frame) throws Exception;

    /** Ends the stream with an error: the feed sends this client nothing more. */
    void failed(Exception cause);

    /** Ends the stream normally: the feed is closing. */
    void ended();
  }

  /**
   * One of the feed's places, taken by {@link #admit} for one connection. It is pending until
   * {@link #follow} registers its client, and free again when that client has left, was dropped or
   * was completed, or when nobody followed it within the feed's follow timeout.
   */
  public final class Place {

    private final long admittedAt = System.nanoTime();
    private boolean followed;

    private Place() {}

    /**
     * Registers the client and returns at once; the reader serves it from its next round on. On a
     * closed feed, and on a place that was dropped because nobody followed it in time, the client
     * is completed at once.
     *
     * @param client the connected client
     */
    public void follow(Client client) {
      boolean served;
      synchronized (lock) {
        if (followed) {
          throw new IllegalStateException("a place serves one client");
        }
        followed = true;
        // Not pending any more: the place was dropped, and may be somebody else's by now.
        boolean held = pending.remove(this);
        served = held && !closed;
        if (served) {
          followers.add(new Follower(client));
          if (reader == null) {
            reader =
                Thread.ofPlatform()
                    .daemon()
                    .name(READER_THREAD_NAME)
                    .unstarted(LiveFeed.this::read);
            reader.start();
          }
        }
      }
      if (!served) {
        client.ended();
      }
    }
  }

  /** What one step of the reader hands a client. */
  private interface Frame {
    void handTo(Client client) throws Exception;
  }

  /** A registered client. Only the reader's thread reads and writes the two fields. */
  private static final class Follower {

    private static final long NOT_STARTED = -1;

    final Client client;

    /** The offset this client starts after: the head the reader read once it was registered. */
    long after = NOT_STARTED;

    /** Set when a write to the client failed; it is sent nothing more. */
    boolean dropped;

    Follower(Client client) {
      this.client = client;
    }
  }

  private final EventStore eventStore;
  private final Duration pollingInterval;
  private final Duration keepAliveInterval;
  private final int maxConnections;
  private final Duration followTimeout;
  private final AtomicLong storeReads = new AtomicLong();

  /** Guards the four fields below. Never held during a store read or a call to a client. */
  private final Object lock = new Object();

  /** The places taken and not followed yet, oldest first. */
  private final Set<Place> pending = new LinkedHashSet<>();

  /** The registered clients. With {@link #pending}, all the places that are taken. */
  private final List<Follower> followers = new ArrayList<>();

  private Thread reader;
  private boolean closed;

  /**
   * A feed with the intervals and the number of places of the running applications.
   *
   * @param eventStore the store whose global stream the clients follow
   */
  public LiveFeed(EventStore eventStore) {
    this(eventStore, POLLING_INTERVAL, KEEP_ALIVE_INTERVAL, MAX_CONNECTIONS, FOLLOW_TIMEOUT);
  }

  /** A feed with intervals, places and a follow timeout of its own, for a test. */
  public LiveFeed(
      EventStore eventStore,
      Duration pollingInterval,
      Duration keepAliveInterval,
      int maxConnections,
      Duration followTimeout) {
    this.eventStore = eventStore;
    this.pollingInterval = pollingInterval;
    this.keepAliveInterval = keepAliveInterval;
    this.maxConnections = maxConnections;
    this.followTimeout = followTimeout;
  }

  /**
   * Takes a place for one connection. An application calls this before it answers, so a connection
   * the feed has no place for gets a status and not a stream. It never waits and reads nothing, so
   * an event loop may call it.
   *
   * @return the place; hand its client to {@link Place#follow}
   * @throws LiveFeedFullException when every place is taken
   */
  public Place admit() {
    synchronized (lock) {
      dropPlacesNobodyFollowed();
      if (pending.size() + followers.size() >= maxConnections) {
        throw new LiveFeedFullException(maxConnections);
      }
      Place place = new Place();
      pending.add(place);
      return place;
    }
  }

  /**
   * The number of places taken: the pending places and the clients the feed serves. A place nobody
   * followed in time is not counted.
   */
  public int openConnections() {
    synchronized (lock) {
      dropPlacesNobodyFollowed();
      return pending.size() + followers.size();
    }
  }

  /** The number of places that are taken and not followed yet, whatever their age. */
  int pendingPlaces() {
    synchronized (lock) {
      return pending.size();
    }
  }

  /** The number of registered clients. */
  int registeredClients() {
    synchronized (lock) {
      return followers.size();
    }
  }

  /** Whether the reader runs. */
  public boolean isReading() {
    synchronized (lock) {
      return reader != null;
    }
  }

  /** How many times the reader has asked the event store, for its head or for events. */
  public long storeReads() {
    return storeReads.get();
  }

  /**
   * Completes every client and waits until the reader has ended. A client that connects while the
   * feed is closed is completed at once.
   */
  @Override
  public void close() {
    Thread ending;
    synchronized (lock) {
      closed = true;
      ending = reader;
      lock.notifyAll();
    }
    if (ending != null) {
      try {
        ending.join(CLOSE_TIMEOUT);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }

  /** Serves clients again after a {@link #close}: an application that is started a second time. */
  public void open() {
    synchronized (lock) {
      closed = false;
    }
  }

  // --- the reader's thread ---

  private void read() {
    try {
      GlobalOffset position = null;
      long quietSince = System.nanoTime();
      while (true) {
        // The clients registered so far, and only then the head: steps 1 and 2 of the class
        // comment.
        List<Follower> round = clientsOfThisRound();
        if (round.isEmpty()) {
          return;
        }
        List<Follower> joining =
            round.stream().filter(follower -> follower.after == Follower.NOT_STARTED).toList();
        if (position == null || !joining.isEmpty()) {
          GlobalOffset head = head();
          if (position == null) {
            // The head, not the start: the reader never reads the store's history.
            position = head;
          }
          for (Follower follower : joining) {
            follower.after = head.value();
            hand(follower, client -> client.comment(CONNECTED_COMMENT));
          }
        }
        List<EventEnvelope> events = eventsAfter(position);
        for (EventEnvelope event : events) {
          long offset = event.globalOffset().value();
          Map<String, Object> frame = Collections.unmodifiableMap(LiveFeedFrame.of(event));
          for (Follower follower : round) {
            if (offset > follower.after) {
              hand(follower, client -> client.event(offset, frame));
            }
          }
          // readGlobalStream reads the events after the offset it is given.
          position = event.globalOffset();
        }
        if (!events.isEmpty()) {
          quietSince = System.nanoTime();
        } else if (System.nanoTime() - quietSince >= keepAliveInterval.toNanos()) {
          for (Follower follower : round) {
            hand(follower, client -> client.comment(KEEP_ALIVE_COMMENT));
          }
          quietSince = System.nanoTime();
        }
        // A full batch means there is more to read; otherwise the store is asked again after the
        // polling interval, whoever connects in between.
        if (events.size() < BATCH_SIZE) {
          pause();
        }
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      endAll(Client::ended);
    } catch (RuntimeException e) {
      // The store cannot be read: every client is told, and reconnects.
      endAll(client -> client.failed(e));
    } finally {
      // Whatever ended this thread, an Error that passes through here included: while the feed
      // still takes it for its reader, no client would start another one and the clients it
      // served would wait for ever. They are told, and the feed has no reader. An Error goes on
      // to the thread's uncaught exception handler.
      List<Follower> left = List.of();
      synchronized (lock) {
        if (reader == Thread.currentThread()) {
          left = takeAll();
        }
      }
      for (Follower follower : left) {
        quietly(
            follower.client,
            client -> client.failed(new IllegalStateException("The feed's reader has ended")));
      }
    }
  }

  /**
   * The clients the reader serves in one round, without the ones that left. Empty when the reader
   * is to end: the feed is closed (its clients are completed here), or no client is left.
   */
  private List<Follower> clientsOfThisRound() {
    List<Follower> registered;
    synchronized (lock) {
      registered = List.copyOf(followers);
    }
    List<Follower> left = registered.stream().filter(f -> f.dropped || f.client.isGone()).toList();
    List<Follower> completed;
    synchronized (lock) {
      dropPlacesNobodyFollowed();
      followers.removeAll(left);
      if (!closed) {
        if (followers.isEmpty()) {
          reader = null;
        }
        return List.copyOf(followers);
      }
      completed = takeAll();
    }
    completed.forEach(follower -> quietly(follower.client, Client::ended));
    return List.of();
  }

  private GlobalOffset head() {
    storeReads.incrementAndGet();
    return eventStore.lastGlobalOffset();
  }

  private List<EventEnvelope> eventsAfter(GlobalOffset position) {
    storeReads.incrementAndGet();
    return eventStore.readGlobalStream(position, BATCH_SIZE);
  }

  /** Hands one frame to one client. A client that cannot take it is dropped, alone. */
  private void hand(Follower follower, Frame frame) {
    if (follower.dropped || follower.client.isGone()) {
      return;
    }
    try {
      frame.handTo(follower.client);
    } catch (Exception e) {
      follower.dropped = true;
      quietly(follower.client, client -> client.failed(e));
    }
  }

  /** Waits one polling interval, or until the feed is closed. */
  private void pause() throws InterruptedException {
    synchronized (lock) {
      if (!closed) {
        lock.wait(Math.max(1, pollingInterval.toMillis()));
      }
    }
  }

  private void endAll(Consumer<Client> ending) {
    List<Follower> all;
    synchronized (lock) {
      all = takeAll();
    }
    all.forEach(follower -> quietly(follower.client, ending));
  }

  /** Forgets every client, frees their places and ends the reader. The caller holds the lock. */
  private List<Follower> takeAll() {
    List<Follower> all = List.copyOf(followers);
    followers.clear();
    reader = null;
    return all;
  }

  /**
   * Frees the pending places that are older than the follow timeout. They are kept oldest first, so
   * the first one that is young enough ends the search. The caller holds the lock.
   */
  private void dropPlacesNobodyFollowed() {
    long now = System.nanoTime();
    Iterator<Place> oldestFirst = pending.iterator();
    while (oldestFirst.hasNext()
        && now - oldestFirst.next().admittedAt >= followTimeout.toNanos()) {
      oldestFirst.remove();
    }
  }

  /** A stream that cannot be ended is one the client has left already. */
  private static void quietly(Client client, Consumer<Client> ending) {
    try {
      ending.accept(client);
    } catch (RuntimeException alreadyOver) {
      // nothing to end
    }
  }
}
```

`admit` takes one of the feed's 100 places or throws `LiveFeedFullException`; `Place.follow` registers the client and starts the reader's thread if it is not running. The reader works in rounds, one per second. A round takes the clients registered so far, reads `eventStore.lastGlobalOffset()` if a client joined (that head is where the new clients start, and they are sent `: connected`), reads `readGlobalStream` once with the offset of the last event it read, and hands every frame to every client that started below it; `readGlobalStream` returns the events *after* the offset it is given, so that offset is the position itself. The order matters: the client is registered first and the head is read second, and the class comment shows why no event stored after a client's `: connected` can then be missed. The `Client` interface is what keeps the class free of Spring: each of the three apps implements its five methods on its own kind of response stream.

Then create `EventExplorerController` in the `org.streamrune.ecommerce.spring.controller` package:

```java
package org.streamrune.ecommerce.spring.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.springframework.context.SmartLifecycle;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.web.bind.annotation.*;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.EventStore;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.Version;
import org.streamrune.ecommerce.queries.access.LiveFeed;
import org.streamrune.ecommerce.queries.access.LiveFeedFrame;
import org.streamrune.ecommerce.queries.access.LiveFeedFullException;
import org.streamrune.ecommerce.queries.access.OwnerOrAdminAccess;
import reactor.core.publisher.Flux;
import reactor.core.publisher.FluxSink;

/**
 * The demo's window on the event store: the global event list, one stream's history, and a live
 * feed of new events.
 *
 * <p><b>The list and the stream history are ADMIN only.</b> They return each event's payload as the
 * event store reads it, and the store decrypts {@code @Encrypted} fields on the way out. Until a
 * customer's key is erased, these two endpoints therefore show that customer's name, e-mail and
 * address in plain text. They are gated with the same {@code requireAdmin} check as the admin
 * endpoints.
 *
 * <p><b>DEMO SHORTCUT, protect this in production.</b> The identity and the role are whatever the
 * client sent in {@code X-User-Id} and {@code X-User-Role} (the gateway stand-in chapter 9
 * describes), so the check keeps the tutorial honest but protects nothing against a caller who sets
 * the two headers. A real deployment authenticates the caller, derives the role from that identity,
 * and does not expose raw event payloads outside an operator's tooling.
 *
 * <p><b>The live feed is open and names no stream.</b> The browser's {@code EventSource} cannot
 * send the two headers, so the feed cannot ask who is calling and every connection is anonymous. A
 * frame is a {@link LiveFeedFrame}: the event's global offset, the type of its aggregate, the event
 * type and the timestamp. It holds no stream id, no aggregate id and no payload, for an {@code
 * ADMIN} as for everyone else, so no caller learns a customer id or an order id from it: the feed
 * says that a customer registered or an order was placed, and when, not which one. A view that
 * wants the detail reads it from the guarded endpoints, with the caller's headers.
 *
 * <p><b>A connection starts at the head.</b> The feed sends a frame for every event stored while
 * the client is connected and nothing of what the store held before, so no caller makes the app
 * read its history. The frames are unnamed (no {@code event:} field), so {@code
 * EventSource.onmessage} receives every one of them.
 *
 * <p><b>One reader, a bounded number of connections.</b> {@link LiveFeed} reads: one reader for the
 * application asks the event store once per polling interval and hands every frame to every
 * connected client, so what the feed costs the store does not grow with the number of connections.
 * The reader runs while a client is connected. The feed has {@link LiveFeed#MAX_CONNECTIONS}
 * places; the connection that would be one more is answered {@code 503 Service Unavailable} with
 * {@code Retry-After} ({@link LiveFeedFullException}).
 */
@RestController
@RequestMapping("/api/events")
public class EventExplorerController implements SmartLifecycle {

  /** Events read from the store in one call when a stream's history is assembled. */
  static final int STREAM_PAGE_SIZE = 200;

  /** The most events one stream's history answers; a longer stream answers its first ones. */
  static final int MAX_STREAM_EVENTS = 5_000;

  /** Maximum number of frames buffered for a slow feed client before its stream is failed. */
  static final int SLOW_CLIENT_BUFFER = 256;

  private final EventStore eventStore;
  private final ObjectMapper objectMapper;
  private final LiveFeed liveFeed;
  private volatile boolean feedOpen;

  public EventExplorerController(EventStore eventStore, ObjectMapper objectMapper) {
    this.eventStore = eventStore;
    this.objectMapper = objectMapper;
    this.liveFeed = new LiveFeed(eventStore);
  }

  @GetMapping
  public List<Map<String, Object>> listEvents(
      @RequestParam(defaultValue = "0") long offset, @RequestParam(defaultValue = "50") int limit) {
    OwnerOrAdminAccess.requireAdmin(RequestCaller.current());
    if (limit < 0) {
      throw new IllegalArgumentException("limit must not be negative");
    }
    return eventStore.readGlobalStream(new GlobalOffset(offset), limit).stream()
        .map(this::toMap)
        .toList();
  }

  @GetMapping("/{aggregateType}/{aggregateId}")
  public List<Map<String, Object>> streamEvents(
      @PathVariable String aggregateType, @PathVariable String aggregateId) {
    OwnerOrAdminAccess.requireAdmin(RequestCaller.current());
    // Both path values are client input: build them through the ingress doors.
    var stream = StreamId.of(AggregateType.of(aggregateType), AggregateId.of(aggregateId));
    return history(stream).stream().map(this::toMap).toList();
  }

  /**
   * The live feed: a frame for every event stored while the client is connected, open to every
   * caller. {@link LiveFeed} reads; this method writes what it reads as Server-Sent Events.
   *
   * <p>The place is taken before the answer starts: when the feed has none left, {@link
   * LiveFeed#admit} throws {@link LiveFeedFullException} and {@code GlobalExceptionHandler} answers
   * {@code 503} with {@code Retry-After}. The client is registered when Spring MVC subscribes the
   * {@code Flux}; a place whose stream is never subscribed is free again after {@link
   * LiveFeed#FOLLOW_TIMEOUT}.
   *
   * <p>The feed's reader hands a frame to the sink and goes on to the next client; it never waits
   * for this one. A client that reads too slowly has up to {@link #SLOW_CLIENT_BUFFER} frames
   * buffered; beyond that its stream fails, its place is free again and the client reconnects.
   *
   * <p>Spring MVC writes the buffered frames to the sockets on its async task executor, by default
   * a pool of eight threads. A client whose socket is full holds one of them for as long as the
   * servlet container waits for that write, so a deployment that expects many such clients gives
   * the executor virtual threads ({@code spring.threads.virtual.enabled}).
   */
  @GetMapping(value = "/sse", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
  public Flux<ServerSentEvent<String>> sseStream() {
    LiveFeed.Place place = liveFeed.admit();
    return Flux.<ServerSentEvent<String>>create(
            sink -> place.follow(clientOf(sink)), FluxSink.OverflowStrategy.ERROR)
        .onBackpressureBuffer(SLOW_CLIENT_BUFFER);
  }

  /**
   * {@code HEAD} for the live feed: the headers of the feed's answer and nothing else. A framework
   * answers a {@code HEAD} it finds no handler for by running the {@code GET} handler and leaving
   * out the body; for a stream that never ends that would take one of the feed's places and
   * register a client that can never leave. This handler takes no place and reads nothing.
   */
  @RequestMapping(value = "/sse", method = RequestMethod.HEAD)
  public ResponseEntity<Void> sseHead() {
    return ResponseEntity.ok().contentType(MediaType.TEXT_EVENT_STREAM).build();
  }

  /** The client behind one response stream: what the feed's reader sends becomes its frames. */
  private LiveFeed.Client clientOf(FluxSink<ServerSentEvent<String>> sink) {
    return new LiveFeed.Client() {
      @Override
      public boolean isGone() {
        return sink.isCancelled();
      }

      @Override
      public void comment(String text) {
        sink.next(ServerSentEvent.<String>builder().comment(text).build());
      }

      @Override
      public void event(long globalOffset, Map<String, Object> frame) throws Exception {
        sink.next(
            ServerSentEvent.<String>builder()
                .id(String.valueOf(globalOffset))
                .data(objectMapper.writeValueAsString(frame))
                .build());
      }

      @Override
      public void failed(Exception cause) {
        sink.error(cause);
      }

      @Override
      public void ended() {
        sink.complete();
      }
    };
  }

  /** The number of clients connected to the live feed. */
  public int openFeedConnections() {
    return liveFeed.openConnections();
  }

  /** Whether the feed's reader runs: it does while a client is connected. */
  public boolean feedReaderRuns() {
    return liveFeed.isReading();
  }

  /** How many times the feed's reader has asked the event store. */
  public long feedStoreReads() {
    return liveFeed.storeReads();
  }

  // --- SmartLifecycle: the open feeds end before the web server waits for requests in flight ---

  @Override
  public void start() {
    liveFeed.open();
    feedOpen = true;
  }

  /**
   * Ends the open feeds. An open feed is a request that never finishes on its own, and Spring
   * Boot's graceful shutdown waits for the requests in flight before it stops the web server. This
   * bean has the default phase, the last to start and the first to stop: the feeds are completed
   * and the reader has ended before that wait begins, and before the data source closes.
   */
  @Override
  public void stop() {
    liveFeed.close();
    feedOpen = false;
  }

  @Override
  public boolean isRunning() {
    return feedOpen;
  }

  /**
   * The events of a stream from its first version, in append order, whatever snapshot the stream
   * holds: a snapshot shortens the load a command makes, not the history. The stream is read a page
   * at a time. A stream longer than {@link #MAX_STREAM_EVENTS} answers its first {@link
   * #MAX_STREAM_EVENTS} events.
   */
  private List<EventEnvelope> history(StreamId stream) {
    List<EventEnvelope> events = new ArrayList<>();
    Version after = Version.initial();
    while (events.size() < MAX_STREAM_EVENTS) {
      int wanted = Math.min(STREAM_PAGE_SIZE, MAX_STREAM_EVENTS - events.size());
      List<EventEnvelope> page = eventStore.readStream(stream, after, wanted);
      events.addAll(page);
      if (page.size() < wanted) {
        break;
      }
      after = page.getLast().version();
    }
    return events;
  }

  private Map<String, Object> toMap(EventEnvelope env) {
    return Map.of(
        "globalOffset", env.globalOffset().value(),
        "streamId", env.streamId().value(),
        "aggregateType", env.aggregateType().value(),
        "aggregateId", env.aggregateId().value(),
        "eventType", env.eventType().value(),
        "timestamp", env.metadata().timestamp().toString(),
        "payload", env.event());
  }
}
```

The three endpoints serve different use cases:

- `GET /api/events?offset=0&limit=50` — paginated read of the global stream, **ADMIN only**. The `offset` is **exclusive** — `readGlobalStream` returns events whose global offset is strictly greater than it. Because offsets start at 1, `offset=0` returns the full history; use the last `globalOffset` you received as the next request's `offset` to page forward. Each response item includes `globalOffset`, `streamId`, `aggregateType`, `aggregateId`, `eventType`, `timestamp`, and the deserialized `payload`.
- `GET /api/events/{aggregateType}/{aggregateId}` — the events of a single stream, returned in append order, **ADMIN only**. It reads the stream from its first version with `eventStore.readStream`, a page of 200 at a time, and not with `eventStore.load(stream)`, the load a command makes: `load` starts after the stream's latest snapshot — Chapter 8's policy snapshots an aggregate every fifth event — and would leave the events before it out of the history. The answer holds the whole stream, up to `MAX_STREAM_EVENTS` (5,000) events; a longer stream answers its first 5,000. The global list above holds every event. A stream is the pair of the aggregate type its decider is registered under and the id the command bus's id extractor returned when the events were appended, written `<aggregateType>:<aggregateId>`. An order placed as `o-1` lives in `order:o-1`, and reserving stock for `p-1` writes to `inventory:p-1` while the product `p-1` stays in `product:p-1`. Both path values are client input and go through the ingress doors (`AggregateType.of`, `AggregateId.of`); a type outside `[a-z][a-z0-9_]{0,31}` is a `400`.
- `GET /api/events/sse` — a persistent SSE connection, **open to every caller, naming no stream and carrying no payload, and live**. `LiveFeed` registers the connection with the app's one reader, which reads the head of the global stream for it (`lastGlobalOffset()`), sends a `: connected` comment, and hands it what its polls of `readGlobalStream` return from that offset on: one SSE frame per event stored while the client is connected, none for the events before. The `id` field is the global offset; the `data` field is the JSON of a `LiveFeedFrame`, an object with `globalOffset`, `aggregateType`, `eventType` and `timestamp`. There is no `event` field: an unnamed frame is what the browser's `EventSource` hands to `onmessage`, and the frontend in Chapter 16 relies on that. The reader polls once a second, and after five quiet seconds it sends every client a `: keepalive` comment. When 100 connections are open, the next one is answered `503 Service Unavailable` with `Retry-After: 5`.

**Why two of them need ADMIN.** `payload` is `env.event()`: the event as the event store reads it. The store is the crypto-aware one from Chapter 6, and it decrypts `@Encrypted` fields on the way out. So the list and the stream history show a customer's name, e-mail, address and phone **in plain text** for as long as that customer's key exists; only after the key is erased (Chapter 7) do the same fields come back as `[REDACTED]`. Encryption at rest protects the database, not this endpoint. Both methods therefore start with `OwnerOrAdminAccess.requireAdmin(RequestCaller.current())`, the check from Chapter 9 that the admin endpoints use (Chapters 12 and 14): for anyone but an `ADMIN` — the role together with an identity — the answer is `403`, and no event is read.

**Why the feed does not.** The browser opens the feed with `EventSource`, which cannot send request headers, so the feed cannot ask who is calling: every connection is anonymous, an `ADMIN`'s browser included. It stays open instead and says only what an anonymous caller may know. `LiveFeedFrame.of` builds a frame from four of the envelope's coordinates and never touches `env.event()`, `env.streamId()` or `env.aggregateId()`.

**What the feed tells everyone, and what it keeps.** A frame says that an event of a type happened to an aggregate of a type, and when: a caller without any header reads `customer` / `CustomerRegistered` and `order` / `OrderPlaced` off the feed, with their times. It does not say which customer or which order. A stream id is `customer:c-1` or `order:o-1`, and a customer id or an order id in an open feed would tell every caller who exists, who ordered when, who asked for an export and who was forgotten; Chapter 9's `403` keeps exactly that to itself. So the frame leaves out the stream id, the aggregate id and the version within the stream for everyone, rather than for some: the feed has no caller to tell an `ADMIN` from a guest.

**Why the feed starts at the head.** The feed has no caller to refuse, so everything it does for one connection it does for anybody, as often as they connect. A feed that began at offset `0` would hand every connection the whole history: one read and one decryption of every event in the store per connection, and one frame per event for the page to react to. Starting at the head keeps the feed's reading to one small read per second. The feed takes no start position from the request either: no query parameter, and no `Last-Event-ID`. What happened before the connection is read where the caller is known, from the read-model lists and, for an `ADMIN`, from `GET /api/events`; a client that was away reads those again when it reconnects.

**Why one reader, and a bounded number of connections.** A reader per connection makes the store's load a number anonymous callers choose: every open connection is one statement per second against the connection pool the command path uses, and every stored event is read, deserialized and decrypted once per connection. With one reader per app the store is asked once per second and an event is read once, whether one browser tab is open or a hundred; what a connection still costs is its socket and the frames buffered for it, and `MAX_CONNECTIONS` bounds that. The connection after the last place gets `503 Service Unavailable` with `Retry-After: 5`, and not `429`: the limit is the app's and is shared by all callers, and the feed could not count the requests of one caller anyway. `GlobalExceptionHandler` maps the exception; add the imports of `org.springframework.http.HttpHeaders`, `org.springframework.http.MediaType`, `org.streamrune.ecommerce.queries.access.LiveFeed` and `org.streamrune.ecommerce.queries.access.LiveFeedFullException` and this method to it:

```java
@ExceptionHandler(LiveFeedFullException.class)
public ResponseEntity<String> handleLiveFeedFull(LiveFeedFullException e) {
  return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
      .header(HttpHeaders.RETRY_AFTER, String.valueOf(LiveFeed.RETRY_AFTER_SECONDS))
      .contentType(MediaType.TEXT_PLAIN)
      .body(e.getMessage());
}
```

It is the last handler `GlobalExceptionHandler` gets; the whole class:

```java
package org.streamrune.ecommerce.spring.config;

import java.util.Map;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.streamrune.core.AuthorizationException;
import org.streamrune.core.CircuitBreakerOpenException;
import org.streamrune.core.CommandBusClosedException;
import org.streamrune.core.CommandBusOverloadedException;
import org.streamrune.core.DomainException;
import org.streamrune.core.LockException;
import org.streamrune.core.OptimisticLockException;
import org.streamrune.core.crypto.SubjectForgottenException;
import org.streamrune.ecommerce.commands.CommandRefusal;
import org.streamrune.ecommerce.queries.access.AccessRefusedException;
import org.streamrune.ecommerce.queries.access.LiveFeed;
import org.streamrune.ecommerce.queries.access.LiveFeedFullException;
import org.streamrune.runtime.CommandDeadLetteredException;

@RestControllerAdvice
public class GlobalExceptionHandler {

  @ExceptionHandler(DomainException.class)
  public ResponseEntity<String> handleDomainException(DomainException e) {
    return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(e.getMessage());
  }

  /**
   * A command the caller's role does not allow ({@code @RequireRole}, checked in the command bus):
   * {@code 403}, the status {@link #handleAccessRefused} answers with. {@code
   * AuthorizationException} is a {@code DomainException}; this handler is the more specific one, so
   * a refusal is not reported as the {@code 400} of a broken business rule.
   */
  @ExceptionHandler(AuthorizationException.class)
  public ResponseEntity<String> handleAuthorization(AuthorizationException e) {
    return ResponseEntity.status(HttpStatus.FORBIDDEN).body(e.getMessage());
  }

  @ExceptionHandler(IllegalArgumentException.class)
  public ResponseEntity<String> handleIllegalArgument(IllegalArgumentException e) {
    return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(e.getMessage());
  }

  /**
   * Terminal erasure: a command tried to encrypt PII for a crypto-shredded subject (e.g.
   * re-registering a forgotten customer id). The subject was erased under GDPR Article 17, so the
   * write is refused — 410 Gone is the honest status for a resource that was deliberately removed.
   */
  @ExceptionHandler(SubjectForgottenException.class)
  public ResponseEntity<String> handleSubjectForgotten(SubjectForgottenException e) {
    return ResponseEntity.status(HttpStatus.GONE).body(e.getMessage());
  }

  /**
   * The caller may not read or change what the request names ({@code OwnerOrAdminAccess}): {@code
   * 403}, the same answer for a request without an identity and for one with the wrong identity.
   */
  @ExceptionHandler(AccessRefusedException.class)
  public ResponseEntity<String> handleAccessRefused(AccessRefusedException e) {
    return ResponseEntity.status(HttpStatus.FORBIDDEN).body(e.getMessage());
  }

  /**
   * The open live feed has no place for another connection ({@code LiveFeed.admit}): {@code 503}
   * with {@code Retry-After}. The limit is the application's and not the caller's, hence not {@code
   * 429}. The body is plain text whatever the request accepts: a feed client asks for an event
   * stream, and this answer is not one.
   */
  @ExceptionHandler(LiveFeedFullException.class)
  public ResponseEntity<String> handleLiveFeedFull(LiveFeedFullException e) {
    return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
        .header(HttpHeaders.RETRY_AFTER, String.valueOf(LiveFeed.RETRY_AFTER_SECONDS))
        .contentType(MediaType.TEXT_PLAIN)
        .body(e.getMessage());
  }

  /**
   * A command the framework refused for a reason that passes ({@link CommandRefusal}): an open
   * circuit breaker, a command bus that admits no more commands or is closing, an aggregate lock
   * that could not be taken in time, a version conflict on every attempt. {@code 503} with {@code
   * Retry-After} and a JSON body naming the reason, the answer the Quarkus and Micronaut apps give
   * too.
   *
   * <p>A command the bus dead-lettered ({@link CommandDeadLetteredException}, whatever it failed
   * on) is pending, and the body carries its entry's {@code commandId}. What happens to the entry,
   * {@link CommandDeadLetteredException#pendingOutcome()}, decides the answer: {@code 503} with
   * {@code Retry-After} and {@code QUEUED_FOR_REPLAY} while the entry is replayed under its {@code
   * Idempotency-Key}, {@code 500} with {@code AWAITING_OPERATOR} and no {@code Retry-After} when an
   * operator decides about it, for a command that ran without a key or a keyed one whose entry's
   * replays are used up or that is older than the inbox window. Spring picks this handler for the
   * dead-lettered command's own type before it looks at the cause. A genuine failure that left no
   * entry, such as a store error, is none of these and stays {@code 500}.
   */
  @ExceptionHandler({
    CircuitBreakerOpenException.class,
    CommandBusOverloadedException.class,
    CommandBusClosedException.class,
    LockException.class,
    OptimisticLockException.class,
    CommandDeadLetteredException.class
  })
  public ResponseEntity<Map<String, String>> handleCommandRefused(RuntimeException e) {
    CommandRefusal refusal =
        CommandRefusal.of(e).orElseThrow(() -> new IllegalStateException("not a refusal", e));
    ResponseEntity.BodyBuilder answer = ResponseEntity.status(refusal.status());
    if (refusal.retryLater()) {
      answer.header(HttpHeaders.RETRY_AFTER, String.valueOf(refusal.retryAfterSeconds()));
    }
    return answer.contentType(MediaType.APPLICATION_JSON).body(refusal.body());
  }
}
```

The controller takes the place before it returns the `Flux`, so the refusal is a status and not a stream that ends at once. The client is registered a moment later, when Spring MVC subscribes the `Flux`, and between the two a place is pending. A framework that never subscribes the stream leaves the place without a client that could leave it: Quarkus does that for a request whose connection was reset before the answer is written. `LiveFeed` therefore frees a place nobody followed within `FOLLOW_TIMEOUT`, five seconds, and completes a client that is registered on such a place afterwards. The places taken are always the pending places plus the registered clients; the class keeps those two collections and no counter that could drift. A browser's `EventSource` does not reconnect by itself after an answer that is not `200`; the frontend of Chapter 16 opens a new one with a growing delay. `LiveFeedSharedReaderIT` in each app opens five connections and compares their frames, counts the reader's store reads with one and with eight connections, fills the 100 places and reads the `503` of the next connection, connects a client that never reads beside two that do, and sends five hundred requests whose client is gone at once before it connects a client that is served.

**When the reader runs, and how a place is freed.** The reader starts with the first client and ends when the last one has left: an app nobody watches reads nothing, and since every connection starts at the head, a reader that starts again has no position to keep. Whatever ends the reader's thread, an `Error` included, its clients are told and the next client starts a new reader. Quarkus and Micronaut cancel the response stream the moment the connection closes, and the reader sees `isGone()` in its next round. A servlet container learns of a closed connection only when a write to it fails, so on Spring the `: keepalive` comment is also what finds a client that left during a quiet period: the write fails, the `Flux` is cancelled, the reader forgets the client and its place is free. `LiveFeedAccessIT` in each app connects, disconnects and waits for `openFeedConnections()` to return to zero. On shutdown the controller's `stop()` closes the feed before Spring Boot's graceful shutdown starts waiting for the requests in flight: every client is completed and the reader has ended when `stop()` returns. Without it a single open browser tab holds the shutdown for the whole grace period.

**`HEAD` gets a handler of its own.** Spring answers a `HEAD` request it finds no handler for by running the `GET` handler and leaving out the body. For a stream that never ends that would take one of the feed's places and register a client that can never leave: there is no body whose write could fail. `sseHead` answers with the feed's headers, takes no place and reads nothing; the two other apps have the same handler. `LiveFeedSharedReaderIT` sends a `HEAD` and finds no place taken and no reader running.

**A client that cannot keep up.** The reader hands a frame to each client's `FluxSink` and moves on; it never waits for a socket. A client that reads too slowly has up to 256 frames buffered for it. Beyond that its stream fails, its place is free and it reconnects, at the head like everyone else. Spring MVC writes the buffered frames to the sockets on its async task executor, a pool of eight threads by default; a client whose socket is full holds one of them for as long as the servlet container waits for the write, so a deployment that expects many such clients runs that executor on virtual threads (`spring.threads.virtual.enabled`).

**How a view gets the detail.** A frame is a signal to read again. The frontend of Chapter 16 uses the event type to decide which of its queries are stale and reads them again through the guarded endpoints, with the session's `X-User-Id` and `X-User-Role`: the customer and order reads of Chapter 9 return what that caller may see, and the event history above returns streams and payloads to an `ADMIN`. A client that wants the events of one stream as they happen opens the per-stream endpoint of the next step, which does know its caller.

> **Demo shortcut — protect this in production.** `requireAdmin` trusts the `X-User-Id` and `X-User-Role` headers, which any client can set (the gateway stand-in from Chapter 9). The check keeps the demo honest about *who should* see decrypted events, but it does not stop anyone who adds the two headers. In a real system an endpoint that returns raw event payloads belongs behind real authentication, with the role derived from the authenticated identity, on an operator-only network path — or it does not exist at all, and operators read events with tooling that has its own access control. The same goes for the open feed: event types and their times are metadata, and metadata can be sensitive too (a burst of `OrderPlaced` frames is a sales figure, a `CustomerForgotten` frame says that somebody left). The feed names nobody, but decide per deployment whether an unauthenticated caller may see even that.

The SSE endpoint uses `spring-boot-starter-webflux` for the `Flux` return type. The `webflux` dependency is already present in `build.gradle.kts` from an earlier chapter. `Flux.create` hands the method a `FluxSink`; `clientOf(sink)` adapts it to `LiveFeed.Client`, so `sink.isCancelled()` is how the reader learns that a client left. A client that reads too slowly gets up to 256 frames buffered (`onBackpressureBuffer`) and is then failed, and it reconnects. The reader is a thread of its own, one daemon thread per app named `live-feed-reader`, so no Reactor scheduler and no request thread is held while it waits for its next round.

The controller injects `com.fasterxml.jackson.databind.ObjectMapper` — the Jackson 2 type. Spring Boot 4 auto-configures Jackson 3 (`tools.jackson.databind.ObjectMapper`), so this parameter resolves to the `legacyObjectMapper()` bean you declared in `StreamRuneConfig` (the framework still uses Jackson 2). If you have not defined that bean yet, the controller will fail to start with a no-such-bean error.

### Step 6: Add Event Explorer REST Endpoints for Global Stream and Per-Stream Access

The paginated global-stream endpoint is useful for admin dashboards that need to display recent activity across all aggregates. The per-stream endpoint is useful for debugging a specific order or customer by reading its exact event history.

Both endpoints are already implemented in `EventExplorerController`. Verify that the controller is picked up by Spring's component scan. Because the ecommerce demo uses a manual `@Configuration` class rather than auto-scan, you may need to verify that Spring detects the `@RestController` annotation. The class lives in `org.streamrune.ecommerce.spring.controller`, which is a sub-package of `org.streamrune.ecommerce.spring`, the application's base package — no additional scan configuration is required.

### Step 6b: Switch On the Framework's Per-Stream SSE Endpoint

`EventExplorerController`'s feed is the demo's own code: one stream of every event, without payloads. The framework ships a second, narrower endpoint — `GET /api/sse/{aggregateType}/{aggregateId}`, the events of **one** aggregate, each with its payload — and it needs no controller and no feeder code from you. It is off by default. Add to `spring-app/src/main/resources/application.yml`:

```yaml
streamrune:
  sse:
    # GET /api/sse/{aggregateType}/{aggregateId}. Off by default; needs an SseAuthorizer bean.
    enabled: true
    # How often the framework's feed reads the global stream: the usual delay between a commit and
    # its frame. The framework default is 1s; the smallest value it accepts is 1ms.
    polling-interval: 100ms
```

and decide who may open which stream. A frame of this endpoint carries the event with its `@Encrypted` fields decrypted (more on that below), so the decision is the application's whole part in it. The demo's rule: **an authenticated caller who is `ADMIN`, or the customer the stream belongs to; everyone else is refused.**

The rule is plain Java with no Spring in it, so it goes into the shared `queries` module, next to `OwnerOrAdminAccess` from Chapter 9, where `quarkus-app` and `micronaut-app` use the same class. Create `queries/src/main/java/org/streamrune/ecommerce/queries/access/OwnerOrAdminStreamAccess.java`:

```java
package org.streamrune.ecommerce.queries.access;

import java.util.function.Function;
import org.streamrune.core.StreamRuneContext;
import org.streamrune.core.types.AggregateType;
import org.streamrune.core.types.StreamId;
import org.streamrune.ecommerce.domain.customer.CustomerState;
import org.streamrune.ecommerce.domain.inventory.InventoryState;
import org.streamrune.ecommerce.domain.order.OrderState;
import org.streamrune.ecommerce.domain.payment.PaymentState;
import org.streamrune.ecommerce.domain.product.ProductState;
import org.streamrune.ecommerce.queries.dto.OrderView;

/**
 * Who may open the live event stream of one aggregate, {@code GET
 * /api/sse/{aggregateType}/{aggregateId}}: an authenticated caller who holds the {@code ADMIN}
 * role, or the customer the stream belongs to. Everyone else is refused, and so is every aggregate
 * type this class does not name.
 *
 * <p>A frame of that endpoint is the event as the event store reads it, with {@code @Encrypted}
 * fields decrypted. This rule is therefore what keeps one customer's name, e-mail, address, phone
 * and purchases away from every other caller.
 *
 * <p><b>The rule per aggregate type.</b> A caller without an identity is refused before the type is
 * looked at; {@code ADMIN} may open every stream of the five types below.
 *
 * <ul>
 *   <li>{@code customer}: the caller's id equals the aggregate id. The events carry the customer's
 *       personal data.
 *   <li>{@code order}: the order read model names the caller as the order's customer. {@code
 *       OrderProjection} writes that read model after the event is stored, so for a moment after
 *       {@code POST /api/orders} the order has no row. An order without a row has no known owner
 *       and is refused, exactly like an order that was never placed; the customer subscribes once
 *       {@code GET /api/orders/{id}} answers. The order's customer is the customer the order names,
 *       and {@code POST /api/orders} accepts an order only from that customer or an {@code ADMIN}.
 *   <li>{@code payment}: {@code ADMIN} only. The events carry the amount and the refund or failure
 *       reason of one customer's purchase, and no read model of the demo links a payment to its
 *       customer, so ownership cannot be shown.
 *   <li>{@code inventory}: {@code ADMIN} only. A product's stock events name the orders that
 *       reserved it, which are other customers' orders.
 *   <li>{@code product}: {@code ADMIN} only. Nothing in the events is personal, but they carry
 *       operational detail the public catalogue does not show: the price history.
 *   <li>any other type: refused, for {@code ADMIN} too. A new aggregate is closed until a line is
 *       added here.
 * </ul>
 *
 * <p><b>Who the caller is, and who owns what.</b> {@link OwnerOrAdminAccess} answers both, for this
 * endpoint as for the REST reads and writes of customers and orders: the framework's SSE endpoint
 * hands the rule the request context of the request that asks for the stream, {@code
 * caller.userId()} is the caller's id and {@code ADMIN} is the {@code role} entry of {@code
 * caller.baggage()}. The role counts only for a caller with an identity, so {@code X-User-Role:
 * ADMIN} alone opens nothing.
 *
 * <p>DEMO SHORTCUT, the gateway stand-in ch. 9 of the tutorial describes: the demo runs in the
 * trusted-gateway mode without a gateway, so the id and the role are whatever the client put in
 * {@code X-User-Id} and {@code X-User-Role}. The rule is the one a real deployment keeps; the
 * identity it is handed must then come from real authentication.
 *
 * <p><b>Shape.</b> {@link #isAuthorized} has the signature of the framework's {@code
 * SseAuthorizer}, so each application registers {@code access::isAuthorized} as its {@code
 * SseAuthorizer} bean and this module needs nothing beyond {@code streamrune-core}.
 */
public final class OwnerOrAdminStreamAccess {

  private final Function<String, OrderView> orderById;

  /**
   * @param orderById the order read model: the order with the given id, or {@code null} when the
   *     read model has no row for it ({@code OrderProjection::get})
   */
  public OwnerOrAdminStreamAccess(Function<String, OrderView> orderById) {
    if (orderById == null) {
      throw new IllegalArgumentException("orderById is required");
    }
    this.orderById = orderById;
  }

  /**
   * Whether {@code caller} may open the stream {@code streamId}.
   *
   * @param caller the request context of the request that asks for the stream; its {@code userId()}
   *     is {@code null} when the request carries no identity
   * @param streamId the requested aggregate stream
   * @return {@code true} for an {@code ADMIN} on a stream of a known type and for the customer the
   *     stream belongs to; {@code false} for everyone else
   */
  public boolean isAuthorized(StreamRuneContext.RequestContext caller, StreamId streamId) {
    if (OwnerOrAdminAccess.identityOf(caller) == null) {
      return false;
    }
    AggregateType type = streamId.aggregateType();
    String aggregateId = streamId.aggregateId().value();
    if (CustomerState.TYPE.equals(type)) {
      return OwnerOrAdminAccess.mayAccessCustomer(caller, aggregateId);
    }
    if (OrderState.TYPE.equals(type)) {
      // An ADMIN needs no owner, so the read model is asked only for everyone else.
      return OwnerOrAdminAccess.isAdmin(caller)
          || OwnerOrAdminAccess.mayAccessOrder(caller, orderById.apply(aggregateId));
    }
    if (PaymentState.TYPE.equals(type)
        || InventoryState.TYPE.equals(type)
        || ProductState.TYPE.equals(type)) {
      return OwnerOrAdminAccess.isAdmin(caller);
    }
    return false;
  }
}
```

The framework asks an `SseAuthorizer` one question, `isAuthorized(StreamRuneContext.RequestContext caller, StreamId streamId)`, before it subscribes anybody. `caller` is the request context of the request that asks for the stream — the object the framework's request filter built for it in Chapter 9, the same one a command of that request runs under. `caller.userId()` is the request identity — in the demo's trusted-gateway mode the `X-User-Id` header — and `null` when the request has none. A request no context is bound for never reaches the authorizer: the framework answers it `403` itself. The class answers per aggregate type and fails closed:

| Stream | Who may open it | Why |
|--------|-----------------|-----|
| any, without an identity | nobody | A role without a caller is nobody: `X-User-Role: ADMIN` alone opens nothing. |
| `customer:<id>` | `ADMIN`, or the caller whose id is `<id>` | The events carry the customer's name, e-mail, address and phone. |
| `order:<id>` | `ADMIN`, or the customer the order read model names for that order | The read model from Chapter 8 already knows each order's `customerId`; one `OrderProjection.get` is the cheapest honest proof of ownership. |
| `payment:<id>` | `ADMIN` | The amount and the refund or failure reason of one customer's purchase, and no read model links a payment to its customer. |
| `inventory:<id>` | `ADMIN` | A product's stock events name the orders that reserved it — other customers' orders — and carry the free-text reason of each adjustment. |
| `product:<id>` | `ADMIN` | Nothing personal, but operational detail the public catalogue does not show: the price history. |
| any other type | nobody, `ADMIN` included | A new aggregate stays closed until you add a line for it. |

Mind the `order` line: the read model is eventually consistent. `OrderProjection` writes the row a moment after `POST /api/orders` returns, and until it has, the order has no known owner — the customer is refused exactly as for an order that was never placed, and subscribes once `GET /api/orders/{id}` answers.

Who the caller is and who owns what is `OwnerOrAdminAccess`'s answer, the class from Chapter 9 that the REST routes of customers and orders ask: the SSE endpoint and `GET /api/customers/{id}` cannot disagree about whose data a customer's is. `ADMIN` is therefore decided the way the rest of the demo decides it — the `role` baggage entry of the request context, the one `HeaderUserRoleResolver` resolves the caller's authority from. The context the rule is handed carries that entry next to the caller's id, so `caller` is the only thing the rule reads: no `ScopedValue`, no request-scoped bean, nothing that differs between Spring, Quarkus and Micronaut. `caller.authority()` holds what `HeaderUserRoleResolver` returned for the caller at the request edge — for an identified caller the same role, with its permissions; the rule keeps to the baggage entry so that the demo has one definition of `ADMIN`. A resolver that looks roles up from real authentication writes no baggage entry, and a rule in such a deployment asks `caller.authority().hasRole("ADMIN")` instead.

"The customer the order read model names" is the `customerId` of the order. `POST /api/orders` takes it from the request body, and Chapter 9 ties it to the caller: only that customer, or an `ADMIN`, may place the order. An order's stream therefore opens for the customer who placed it, or for whom an operator placed it.

Now the bean. `StreamRuneConfig` imports `org.streamrune.ecommerce.queries.access.OwnerOrAdminStreamAccess` and `org.streamrune.integration.SseAuthorizer`, and declares:

```java
@Bean
public SseAuthorizer sseAuthorizer(OrderProjection orderProjection) {
  return new OwnerOrAdminStreamAccess(orderProjection::get)::isAuthorized;
}
```

The rule needs the order read model and nothing else: the caller arrives as the argument of every call. The javadoc of `ownerOrAdminQueries` now names the SSE endpoint as the other place its rule applies. The whole class at the end of this chapter:

<details>
<summary><code>StreamRuneConfig.java</code> at the end of Chapter 15</summary>

```java
package org.streamrune.ecommerce.spring.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.zaxxer.hikari.metrics.micrometer.MicrometerMetricsTrackerFactory;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.util.List;
import javax.sql.DataSource;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.DependsOn;
import org.springframework.context.annotation.ImportRuntimeHints;
import org.streamrune.core.*;
import org.streamrune.core.outbox.OutboxEventMapper;
import org.streamrune.core.outbox.OutboxOrderingMode;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.projection.ProjectionIndex;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.core.projection.ReadModelStore;
import org.streamrune.core.subscription.AppendSignal;
import org.streamrune.core.subscription.StartPosition;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.subscription.SubscriptionLeadership;
import org.streamrune.core.tracing.StreamRuneTracing;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.types.SubscriptionName;
import org.streamrune.core.upcasting.EventUpcaster;
import org.streamrune.crypto.postgres.PostgresCryptoEngine;
import org.streamrune.ecommerce.commands.customer.CustomerDecider;
import org.streamrune.ecommerce.commands.integration.EcommerceIntegrationEventMapper;
import org.streamrune.ecommerce.commands.inventory.InventoryDecider;
import org.streamrune.ecommerce.commands.order.OrderCancellationProcessManager;
import org.streamrune.ecommerce.commands.order.OrderDecider;
import org.streamrune.ecommerce.commands.order.OrderPricing;
import org.streamrune.ecommerce.commands.order.OrderShipmentProcessManager;
import org.streamrune.ecommerce.commands.payment.PaymentDecider;
import org.streamrune.ecommerce.commands.product.ProductCatalog;
import org.streamrune.ecommerce.commands.product.ProductDecider;
import org.streamrune.ecommerce.commands.saga.OrderFulfillmentSaga;
import org.streamrune.ecommerce.commands.saga.OrderFulfillmentState;
import org.streamrune.ecommerce.commands.upcaster.ProductCreatedUpcaster;
import org.streamrune.ecommerce.domain.customer.CustomerCommand;
import org.streamrune.ecommerce.domain.customer.CustomerState;
import org.streamrune.ecommerce.domain.inventory.InventoryCommand;
import org.streamrune.ecommerce.domain.inventory.InventoryState;
import org.streamrune.ecommerce.domain.order.OrderCommand;
import org.streamrune.ecommerce.domain.order.OrderState;
import org.streamrune.ecommerce.domain.payment.PaymentCommand;
import org.streamrune.ecommerce.domain.payment.PaymentState;
import org.streamrune.ecommerce.domain.product.ProductCommand;
import org.streamrune.ecommerce.domain.product.ProductState;
import org.streamrune.ecommerce.projections.*;
import org.streamrune.ecommerce.projections.access.OwnerOrAdminQueries;
import org.streamrune.ecommerce.queries.access.OwnerOrAdminStreamAccess;
import org.streamrune.ecommerce.queries.query.ComplianceReportQuery;
import org.streamrune.ecommerce.queries.query.ListProducts;
import org.streamrune.integration.SseAuthorizer;
import org.streamrune.postgres.*;
import org.streamrune.runtime.*;
import org.streamrune.runtime.gdpr.ForgetSubjectService;
import org.streamrune.spring.StreamRuneProperties;

@Configuration(proxyBeanMethods = false)
@ImportRuntimeHints(EcommerceNativeHints.class)
public class StreamRuneConfig {

  // Spring Boot 4.0 auto-configures Jackson 3.x (tools.jackson.databind.ObjectMapper).
  // StreamRune framework still uses Jackson 2.x — provide the legacy ObjectMapper explicitly.
  @Bean
  public ObjectMapper legacyObjectMapper() {
    return JsonMapper.builder().build();
  }

  /**
   * Per-subject AES-256 crypto engine backing the {@code @Encrypted} fields on {@code
   * CustomerEvent}. Wired into the event store below so PII is encrypted at rest in {@code
   * event_stream.payload}; deleting a subject's key (the forget flow) crypto-shreds that subject.
   * Its {@code encryption_keys}, {@code forgotten_subjects} and {@code erased_key_generations}
   * tables come from the framework's crypto migration series, which the event store factory applies
   * at startup next to its own ({@code streamrune.event-store.schema.auto-initialize}).
   */
  @Bean
  public PostgresCryptoEngine cryptoEngine(DataSource ds) {
    return PostgresCryptoEngine.builder().dataSource(ds).build();
  }

  /**
   * The event registry: the name each event and aggregate state is stored under. The
   * auto-configured {@code postgresEventStoreFactory} picks it up via {@code
   * ObjectProvider<EventTypeRegistry>} and reads events back through it, and {@link #commandBus}
   * names every event it appends through it.
   */
  @Bean
  public EventTypeRegistry eventTypeRegistry() {
    return SimpleEventTypeRegistry.builder()
        // Every event record of a sealed event interface, under its simple name ("ProductCreated")
        .registerSealed(org.streamrune.ecommerce.domain.product.ProductEvent.class)
        .registerSealed(org.streamrune.ecommerce.domain.order.OrderEvent.class)
        .registerSealed(org.streamrune.ecommerce.domain.customer.CustomerEvent.class)
        .registerSealed(org.streamrune.ecommerce.domain.payment.PaymentEvent.class)
        .registerSealed(org.streamrune.ecommerce.domain.inventory.InventoryEvent.class)
        // Aggregate states, each named explicitly: the bus snapshots a state under that name and
        // refuses to write a snapshot for a state class that has no registered name.
        .registerState("ProductState", ProductState.class)
        .registerState("OrderState", OrderState.class)
        .registerState("CustomerState", CustomerState.class)
        .registerState("PaymentState", PaymentState.class)
        .registerState("InventoryState", InventoryState.class)
        .build();
  }

  /**
   * Exposes the product-created upcaster so the auto-configured {@code postgresEventStoreFactory}
   * can collect it via {@code ObjectProvider<EventUpcaster>}.
   */
  @Bean
  public EventUpcaster productCreatedUpcaster() {
    return new ProductCreatedUpcaster();
  }

  /**
   * Outbox store bean: needed by both the auto-configured {@code postgresEventStoreFactory} (so
   * outbox entries are written inside the same append transaction) and the auto-configured {@code
   * OutboxPoller} (so it can poll + claim pending entries).
   *
   * <p>The claim lease (2 minutes) must strictly exceed the {@link
   * org.streamrune.outbox.rabbitmq.RabbitMqOutboxPublisher}'s in-flight horizon: {@link
   * RabbitMqConfig#outboxPublisher} uses the default 30s {@code publishBlockBudget} plus its own
   * 30s {@code confirmTimeout}, for a 60s horizon, plus the framework's recommended 30s margin —
   * 90s minimum. {@code OutboxPoller.Builder.build()} refuses to boot (fails fast rather than
   * risking a duplicate-and-reorder publish) when the lease does not exceed the horizon.
   *
   * <p>STRICT_PER_AGGREGATE (the default, stated here so the choice is visible): the demo's outbox
   * carries order lifecycle, payment outcomes and stock changes — consumers that must not see n+1
   * before n. A terminal FAILED entry therefore blocks its aggregate until an operator replays or
   * skips it from the admin API (tutorial ch. 14). The mapper sets aggregateId on every entry,
   * which strict mode requires.
   */
  @Bean
  public PostgresOutboxStore outboxStore(DataSource ds) {
    return new PostgresOutboxStore(
        ds, Duration.ofMinutes(2), OutboxOrderingMode.STRICT_PER_AGGREGATE);
  }

  /**
   * Curated, PII-safe integration event mapper. Consumed by the auto-configured {@code
   * postgresEventStoreFactory} alongside {@link #outboxStore} to enable transactional outbox
   * emission. Only allowlisted, non-PII events are forwarded to the broker.
   */
  @Bean
  public OutboxEventMapper outboxEventMapper() {
    return new EcommerceIntegrationEventMapper();
  }

  @Bean
  public PostgresAuditStore auditStore(DataSource ds) {
    return new PostgresAuditStore(ds);
  }

  @Bean
  public PostgresSagaStore sagaStore(DataSource ds, ObjectMapper objectMapper) {
    return new PostgresSagaStore(ds, objectMapper);
  }

  /**
   * Quarantine store for poison saga events (a routing method that throws — {@code extractSagaId},
   * {@code correlateByEventData} — or an exception in the saga's own logic). Required by {@link
   * SagaRunner.Builder#sagaDeadLetterStore} below — without it the saga runner cannot be built.
   * Mirrors {@link #sagaStore}.
   */
  @Bean
  public PostgresSagaDeadLetterStore sagaDeadLetterStore(DataSource ds) {
    return new PostgresSagaDeadLetterStore(ds);
  }

  /**
   * Records commands processed under a caller-supplied {@code IdempotencyKey} so a redelivered saga
   * command (broker at-least-once redelivery) applies its events effectively once. Picked up
   * automatically by the framework's auto-configured {@code postgresEventStoreFactory} (for the
   * atomic keyed append) and wired explicitly into {@link #commandBus} below (saga command dispatch
   * requires a command bus with an inbox — see {@code SagaCommandDispatch}).
   */
  @Bean
  public PostgresCommandInbox commandInbox(DataSource ds) {
    return new PostgresCommandInbox(ds);
  }

  @Bean
  public HeaderUserRoleResolver userRoleResolver() {
    return new HeaderUserRoleResolver();
  }

  @Bean
  public PaymentGatewaySimulator paymentGateway() {
    return new PaymentGatewaySimulator();
  }

  // Interceptors
  @Bean
  public BeanValidationInterceptor validationInterceptor() {
    var factory = jakarta.validation.Validation.buildDefaultValidatorFactory();
    return new BeanValidationInterceptor(factory.getValidator());
  }

  @Bean
  public AnnotationAuthorizationInterceptor authInterceptor(HeaderUserRoleResolver resolver) {
    return new AnnotationAuthorizationInterceptor(resolver);
  }

  @Bean
  public AuditCommandInterceptor auditInterceptor(PostgresAuditStore store) {
    return new AuditCommandInterceptor(store);
  }

  @Bean
  public CircuitBreakerCommandInterceptor circuitBreaker() {
    return new CircuitBreakerCommandInterceptor(3, Duration.ofSeconds(30));
  }

  /**
   * Circuit breaker around the payment gateway call (used by {@link PaymentProcessManager}). Opens
   * after 3 consecutive gateway calls without an answer, then half-opens after a 30s cooldown so a
   * probe can recover. Distinct from {@code circuitBreaker} above, which guards the command bus
   * generally.
   */
  @Bean
  public PaymentGatewayCircuitBreaker paymentGatewayCircuitBreaker() {
    return new PaymentGatewayCircuitBreaker(3, Duration.ofSeconds(30));
  }

  /**
   * The aggregate lock, taken in PostgreSQL: an advisory lock per stream ({@code
   * pg_advisory_xact_lock}), held on a connection of the locker's own pool for the whole command.
   * Every backend on the database takes the same lock, so a command waits for a command on the same
   * aggregate on any backend; an in-process lock serializes the commands of one process only, and
   * two backends writing one aggregate would meet in version conflicts, retried and in the end
   * dead-lettered. A command holds its lock connection for its whole run and borrows a connection
   * of the application's pool for its load and its append, so the lock pool has the application
   * pool's size, {@code spring.datasource.hikari.maximum-pool-size} (ten, Hikari's default, when
   * unset): as many commands as the application pool serves at once. Each backend opens both pools,
   * which together stay below PostgreSQL's {@code max_connections}. A command waits for its lock up
   * to {@code streamrune.lock-timeout}, and before that, when every connection of the lock pool is
   * taken, up to ten seconds for one of them (the pool's connection timeout); either wait that runs
   * out is a {@code LockException}.
   *
   * <p>The framework's in-process locker steps aside for this bean
   * ({@code @ConditionalOnMissingBean(AggregateLocker.class)}). The locker owns its pool, which
   * Spring closes with it. The pool reports to the app's {@code MeterRegistry} through Hikari's
   * Micrometer tracker: {@code hikaricp.connections.*}, tagged {@code
   * pool=streamrune-advisory-lock}, show how many of its connections the commands hold and how many
   * commands wait for one ({@code
   * /actuator/metrics/hikaricp.connections.active?tag=pool:streamrune-advisory-lock}).
   *
   * <p>{@code traced(tracing)} returns the locker on the same pool that starts a {@code
   * lock/acquire} span around each acquisition, through the integration's {@link StreamRuneTracing}
   * bean: the bus below is the app's own, and a bus does not trace a locker it is given.
   */
  @Bean(destroyMethod = "close")
  public PgAdvisoryLocker aggregateLocker(
      @Value("${spring.datasource.url}") String url,
      @Value("${spring.datasource.username}") String username,
      @Value("${spring.datasource.password}") String password,
      @Value("${spring.datasource.hikari.maximum-pool-size:10}") int applicationPoolSize,
      MeterRegistry meterRegistry,
      StreamRuneTracing tracing) {
    return PgAdvisoryLocker.withDedicatedPool(
            url,
            username,
            password,
            applicationPoolSize,
            new MicrometerMetricsTrackerFactory(meterRegistry))
        .traced(tracing);
  }

  /**
   * The command bus, with all interceptors, listed in the framework's canonical order ({@link
   * org.streamrune.runtime.CommandInterceptorOrdering}), the order the Quarkus and Micronaut
   * integrations give the chains they assemble. The bus runs {@code before()} in the listed order
   * and {@code after()}/{@code onError()} in reverse, and only on interceptors whose {@code
   * before()} completed. Audit comes first, so a command the authorization interceptor refuses
   * still reaches {@code audit.onError()} and is recorded as a {@code FAILURE}; authorization comes
   * before validation, so a caller without the role learns nothing about the validation rules; the
   * circuit breaker comes last, so it counts only execution failures.
   *
   * <p>A command that fails on infrastructure (a store or network error, not a business rejection)
   * is recorded in {@link #deadLetterQueue} before the error reaches the caller, and {@link
   * #deadLetterRetryRunner} replays it later. The bus writes the command as JSON with {@link
   * DeadLetterRetryRunner#createObjectMapper(org.streamrune.core.crypto.CryptoEngine)}, which
   * encrypts the {@code @Encrypted} fields of {@code RegisterCustomer} and {@code UpdateProfile}
   * under the customer's key: the queued copy of the customer's personal data is ciphertext and is
   * erased with the customer. {@link #legacyObjectMapper} has no crypto module and would store it
   * in plaintext. The queue keeps one entry for a keyed command: one that fails again under its key
   * is answered from the entry its earlier send stored, queued for replay or awaiting an operator
   * by the policy and the inbox window the runner replays by, which the bus takes too.
   *
   * <p>The bus takes the {@link AggregateLocker} bean, {@link #aggregateLocker}, and {@code
   * streamrune.lock-timeout} (5 s by default), as the bus the framework builds does: a command
   * waits that long for its aggregate's lock on each attempt before the bus gives up with a {@link
   * LockException}, which the app answers {@code 503} ({@link GlobalExceptionHandler}).
   *
   * <p>{@code tracing(...)} takes the integration's {@link StreamRuneTracing} bean and adds the
   * framework's {@code TracingCommandInterceptor} ahead of the listed interceptors, so the {@code
   * command/<CommandType>} span covers the whole command. Without OpenTelemetry the bean is {@code
   * StreamRuneTracing.NOOP} and traces nothing.
   */
  @Bean
  public VirtualThreadCommandBus commandBus(
      EventStore store,
      EventTypeRegistry eventTypeRegistry,
      BeanValidationInterceptor validation,
      AnnotationAuthorizationInterceptor auth,
      AuditCommandInterceptor audit,
      CircuitBreakerCommandInterceptor circuitBreaker,
      PostgresCommandInbox commandInbox,
      PostgresDeadLetterQueue deadLetterQueue,
      PostgresCryptoEngine cryptoEngine,
      AggregateLocker locker,
      StreamRuneProperties properties,
      StreamRuneTracing tracing) {
    return VirtualThreadCommandBus.builder()
        .eventStore(store)
        .eventTypeRegistry(eventTypeRegistry)
        .locker(locker)
        .lockTimeout(properties.lockTimeout())
        // Required for saga command dispatch: SagaCommandDispatch calls
        // commandBus.execute(command, IdempotencyKey), which throws IllegalStateException
        // unless the bus has a commandInbox wired in.
        .commandInbox(commandInbox)
        .interceptors(audit, auth, validation, circuitBreaker)
        .tracing(tracing)
        .deadLetterQueue(deadLetterQueue)
        .objectMapper(DeadLetterRetryRunner.createObjectMapper(cryptoEngine))
        // The rules deadLetterRetryRunner replays by: a keyed command that fails again under
        // its key is told whether the entry stored for the key is still replayed.
        .deadLetterRetryPolicy(DeadLetterRetryPolicy.DEFAULT)
        .inboxRetentionMaxAge(properties.inbox().retentionMaxAge())
        .snapshotPolicy(SnapshotPolicy.everyNEvents(5))
        .register(
            ProductState.TYPE,
            ProductCommand.class,
            cmd ->
                AggregateId.of(
                    switch (cmd) {
                      case ProductCommand.CreateProduct c -> c.productId();
                      case ProductCommand.UpdatePrice c -> c.productId();
                      case ProductCommand.DiscontinueProduct c -> c.productId();
                    }),
            new ProductDecider())
        .register(
            OrderState.TYPE,
            OrderCommand.class,
            cmd ->
                AggregateId.of(
                    switch (cmd) {
                      case OrderCommand.PlaceOrder c -> c.orderId();
                      case OrderCommand.ConfirmOrder c -> c.orderId();
                      case OrderCommand.ShipOrder c -> c.orderId();
                      case OrderCommand.DeliverOrder c -> c.orderId();
                      case OrderCommand.CancelOrder c -> c.orderId();
                    }),
            new OrderDecider())
        .register(
            CustomerState.TYPE,
            CustomerCommand.class,
            cmd ->
                AggregateId.of(
                    switch (cmd) {
                      case CustomerCommand.RegisterCustomer c -> c.customerId();
                      case CustomerCommand.UpdateProfile c -> c.customerId();
                      case CustomerCommand.RequestDataExport c -> c.customerId();
                      case CustomerCommand.ForgetCustomer c -> c.customerId();
                    }),
            new CustomerDecider())
        .register(
            PaymentState.TYPE,
            PaymentCommand.class,
            cmd ->
                AggregateId.of(
                    switch (cmd) {
                      case PaymentCommand.InitiatePayment c -> c.paymentId();
                      case PaymentCommand.CapturePayment c -> c.paymentId();
                      case PaymentCommand.FailPayment c -> c.paymentId();
                      case PaymentCommand.CancelPayment c -> c.paymentId();
                    }),
            new PaymentDecider())
        .register(
            InventoryState.TYPE,
            InventoryCommand.class,
            cmd ->
                AggregateId.of(
                    switch (cmd) {
                      case InventoryCommand.ReserveStock c -> c.productId();
                      case InventoryCommand.ReleaseStock c -> c.productId();
                      case InventoryCommand.ConfirmReservation c -> c.productId();
                      case InventoryCommand.ReceiveShipment c -> c.productId();
                      case InventoryCommand.AdjustInventory c -> c.productId();
                    }),
            new InventoryDecider())
        .build();
  }

  // Projections
  @Bean
  public ProductProjection productProjection(ProjectionRepository repo) {
    return new ProductProjection(repo);
  }

  @Bean
  public OrderProjection orderProjection(ProjectionRepository repo) {
    return new OrderProjection(repo);
  }

  /**
   * The indexes of the order list, declared on the projection repository at startup: one customer's
   * orders newest first, and every order newest first (see {@link OrderProjection}).
   */
  @Bean
  public ProjectionIndex customerOrdersIndex() {
    return OrderProjection.CUSTOMER_NEWEST_FIRST_INDEX;
  }

  @Bean
  public ProjectionIndex ordersIndex() {
    return OrderProjection.NEWEST_FIRST_INDEX;
  }

  @Bean
  public CustomerProjection customerProjection(ProjectionRepository repo) {
    return new CustomerProjection(repo);
  }

  /**
   * Read-model purger for the customer subject. {@link ForgetSubjectService} runs it after the
   * encryption key is shredded, deleting the {@code customers_view} row so the forget removes the
   * plaintext PII the projection captured (crypto-shredding alone only kills the ciphertext).
   */
  @Bean
  public CustomerSubjectDataPurger customerSubjectDataPurger(ProjectionRepository repo) {
    return new CustomerSubjectDataPurger(repo);
  }

  /**
   * GDPR Article 17 orchestrator. {@link CustomerCommandController}'s forget endpoint calls {@code
   * forget(customerId, requester)} after emitting {@code ForgetCustomer}: step 1 deletes the
   * subject's key (crypto-shred + terminal-erasure tombstone), step 2 runs every registered purger
   * to remove the subject's read-model rows, step 3 evicts the {@link CachingQueryBus}, so no
   * cached query answer taken before the erasure is served after it. The audit store records each
   * outcome in {@code audit_log} (command_type {@code GDPR_FORGET}).
   */
  @Bean
  public ForgetSubjectService forgetSubjectService(
      PostgresCryptoEngine cryptoEngine,
      PostgresAuditStore auditStore,
      CustomerSubjectDataPurger customerPurger,
      DataSource dataSource,
      CachingQueryBus cachingQueryBus) {
    return ForgetSubjectService.builder()
        .cryptoEngine(cryptoEngine)
        .auditStore(auditStore)
        .purgers(List.of(customerPurger, customerSnapshotPurger(dataSource)))
        .queryCache(cachingQueryBus)
        .build();
  }

  /**
   * Purges the snapshots of a forgotten customer. A snapshot holds the aggregate's state as plain
   * JSON, and {@code CustomerState} carries the customer's name, email, address and phone in the
   * clear (the encryption lives on the events), so the key shred alone leaves them readable in
   * {@code snapshot_store}. The purger empties the state of the customer stream's snapshot row and
   * raises its purge generation, so a command that loaded the customer before the forget cannot
   * store its snapshot again. The customer's stream is {@code customer:<subject id>}.
   */
  static PostgresSnapshotStorePurger customerSnapshotPurger(DataSource dataSource) {
    return new PostgresSnapshotStorePurger(
        dataSource,
        subject -> List.of(StreamId.of(CustomerState.TYPE, AggregateId.of(subject.value()))));
  }

  @Bean
  public InventoryProjection inventoryProjection(ProjectionRepository repo) {
    return new InventoryProjection(repo);
  }

  /**
   * The event store's subscription checkpoints ({@code subscription_checkpoint}), where the event
   * subscriptions keep their positions. The projections keep theirs beside their read models, in
   * the read-model store's {@code readmodel_checkpoint} (see {@link #projectionRunner}).
   */
  @Bean
  public OffsetStore offsetStore(DataSource ds) {
    return new PostgresOffsetStore(ds);
  }

  /**
   * How long a projection waits for an append before it reads the event store anyway: {@code
   * streamrune.polling-interval} plus up to {@code streamrune.polling-jitter} of jitter, five
   * seconds and one second unless configured. They are the two properties the framework's own
   * projection runner reads in the Quarkus and Micronaut apps; this app builds its runner itself,
   * so it hands them over itself. The integration tests set a shorter interval.
   */
  private static SubscriptionConfig projectionPolling(StreamRuneProperties properties) {
    return new SubscriptionConfig(true, properties.pollingInterval(), properties.pollingJitter());
  }

  /**
   * Runs the read models' projections, each on a thread of its own.
   *
   * <p>{@code readModelStore} is the framework's default read-model store, {@code postgres} (a
   * {@code PostgresReadModelStore}): the {@code JdbcProjectionRepository} every projection above
   * writes through (it is the {@link ProjectionRepository} bean they are built with), its
   * checkpoints in {@code readmodel_checkpoint}, and the same repository as the processor that
   * commits a batch's read-model writes and its checkpoint in one transaction. The integration
   * creates it on the application's {@code DataSource} and applies its migration series ({@code
   * db/readmodel-migration}) at startup. Each registration reads and commits through {@code
   * readModelStore.checkpointTarget()}, the pair of the two; the startup check verifies that every
   * {@code TRANSACTIONAL_LOCAL} projection writes to that store's repository, and each one does.
   *
   * <p>{@code appendSignal(...)} wakes the projections when an event is appended. The bean is the
   * framework's: on PostgreSQL it listens for the event store's {@code NOTIFY}. A projection then
   * reads at once, and its polling interval covers a notification that got lost.
   *
   * <p>{@code leadership(...)} gives each projection a lease named after it, the name it is
   * registered under: with more than one backend on the database one of them reads the events and
   * writes the projection's read model, and the others stand by. {@code healthContributor(...)}
   * lists each projection in the health details as {@code subscription.<name>}, with its {@code
   * role}. {@code tracing(...)} starts a {@code projection/<name>/process} span for each batch a
   * projection processes.
   */
  @Bean(destroyMethod = "close")
  public MultiProjectionRunner projectionRunner(
      EventStore eventStore,
      @Qualifier("streamRuneDefaultReadModelStore") ReadModelStore readModelStore,
      StreamRuneProperties properties,
      AppendSignal appendSignal,
      ProductProjection productProjection,
      OrderProjection orderProjection,
      CustomerProjection customerProjection,
      InventoryProjection inventoryProjection,
      CacheInvalidator cacheInvalidator,
      ObjectProvider<SubscriptionLeadership> leadership,
      ObjectProvider<SubscriptionHealthContributor> health,
      StreamRuneTracing tracing) {
    var runner =
        MultiProjectionRunner.builder()
            .eventStore(eventStore)
            .subscriptionConfig(projectionPolling(properties))
            .appendSignal(appendSignal)
            .leadership(leadership.getIfAvailable(() -> SubscriptionLeadership.NOOP))
            .healthContributor(health.getIfAvailable(() -> SubscriptionHealthContributor.NOOP))
            .tracing(tracing)
            // Every TRANSACTIONAL_LOCAL registration below reads its checkpoint from, and commits
            // its read-model write and its checkpoint in ONE transaction through, the read-model
            // store's pair — the inventory counter can never double-reserve.
            .register(
                ProjectionName.of("products"),
                new CacheAwareProjection(productProjection, cacheInvalidator),
                ProjectionErrorStrategy.HALT,
                ProjectionDeliveryMode.TRANSACTIONAL_LOCAL,
                readModelStore.checkpointTarget())
            .register(
                ProjectionName.of("orders"),
                new CacheAwareProjection(orderProjection, cacheInvalidator),
                ProjectionErrorStrategy.HALT,
                ProjectionDeliveryMode.TRANSACTIONAL_LOCAL,
                readModelStore.checkpointTarget())
            .register(
                ProjectionName.of("customers"),
                new CacheAwareProjection(customerProjection, cacheInvalidator),
                ProjectionErrorStrategy.HALT,
                ProjectionDeliveryMode.TRANSACTIONAL_LOCAL,
                readModelStore.checkpointTarget())
            .register(
                ProjectionName.of("inventory"),
                new CacheAwareProjection(inventoryProjection, cacheInvalidator),
                ProjectionErrorStrategy.HALT,
                ProjectionDeliveryMode.TRANSACTIONAL_LOCAL,
                readModelStore.checkpointTarget())
            .build();
    runner.start();
    return runner;
  }

  // Dead Letter Queue
  @Bean
  public PostgresDeadLetterQueue deadLetterQueue(DataSource ds) {
    return new PostgresDeadLetterQueue(ds);
  }

  /**
   * Replays dead-lettered commands. A dead-letter entry stores the command's name, {@code
   * ShipOrder} or {@code ReserveStock}, and the runner reads it back through the registry of the
   * {@link #commandBus} it replays on: the names the bus derives from its five sealed command
   * roots, one per concrete command, the simple class name by default. An entry under a name no
   * command answers to stays in the queue, counts no attempt and is reported ({@code
   * streamrune.dlq.unknown_command_type}). In a GraalVM native image the bus reads {@code
   * getPermittedSubclasses()} of every root when it is built, which works only for a root
   * registered for reflection — {@link EcommerceNativeHints} registers the roots through {@code
   * StreamRuneRuntimeHints.registerDomainPackages}; a root the image cannot expand stops the bus
   * from being built.
   *
   * <p>The runner reads the entries with the same kind of mapper the {@link #commandBus} writes
   * them with, so the {@code @Encrypted} fields decrypt to the original values. A plain mapper
   * would read the ciphertext into the command and replay it as the customer's data. If the
   * customer was forgotten while the entry waited, the fields decrypt to {@code [REDACTED]} and the
   * runner does not replay the command.
   *
   * <p>This bean replaces the framework's runner, so the framework does not register it for
   * liveness; the method does, with the framework's {@link BackgroundRelayHealthContributor}. The
   * {@code streamRune} health component then reports it as {@code relay.dead-letter-retry} and
   * turns {@code DOWN} if the runner's poll thread dies, instead of reporting {@code UP} while
   * dead-letter entries stop being replayed.
   *
   * <p>The runner takes the default policy, which {@link #commandBus} takes as well, with the same
   * inbox window, so that the bus answers a keyed command that fails again under its key by the
   * rules this runner replays by; the framework warns at startup when the two differ. The policy
   * replays on its schedule only the entries the command inbox can deduplicate: those of commands
   * that ran under an idempotency key. An entry of an unkeyed command waits for an operator ({@code
   * POST /api/admin/dead-letters/{id}/retry}), because its caller may already have retried it
   * successfully. {@code metrics} counts those entries ({@code streamrune.dlq.awaiting_operator})
   * and the operator retries refused as older than the inbox window ({@code
   * streamrune.dlq.stale_replay_blocked}). It looks for due entries every {@code
   * app.dead-letter.poll-interval} (60 seconds unless configured).
   */
  @Bean
  public DeadLetterRetryRunner deadLetterRetryRunner(
      PostgresDeadLetterQueue dlq,
      VirtualThreadCommandBus commandBus,
      PostgresCryptoEngine cryptoEngine,
      BackgroundRelayHealthContributor relayHealth,
      org.streamrune.spring.StreamRuneProperties properties,
      ObjectProvider<StreamRuneMetrics> metrics,
      @Value("${app.dead-letter.poll-interval:60s}") Duration pollInterval) {
    var runner =
        DeadLetterRetryRunner.builder()
            .deadLetterQueue(dlq)
            .commandBus(commandBus)
            .objectMapper(DeadLetterRetryRunner.createObjectMapper(cryptoEngine))
            // The policy and the window the command bus answers a keyed re-send by.
            .policy(DeadLetterRetryPolicy.DEFAULT)
            // The window the inbox sweeper prunes with: a keyed entry older than it is refused.
            .inboxRetentionMaxAge(properties.inbox().retentionMaxAge())
            .metrics(metrics.getIfAvailable(() -> StreamRuneMetrics.NOOP))
            .pollInterval(pollInterval)
            .build();
    relayHealth.registerDlqRetryRunner(runner);
    runner.start();
    return runner;
  }

  // Query Bus with caching + auditing
  @Bean
  public CachingQueryBus cachingQueryBus(
      ProductProjection productProjection,
      org.streamrune.core.audit.ComplianceReportQuery complianceReports) {
    var simpleQueryBus = new SimpleQueryBus();
    var cachingBus = CachingQueryBus.builder().delegate(simpleQueryBus).build();
    cachingBus.register(ListProducts.class, (ListProducts q) -> productProjection.listAll());
    cachingBus.register(
        ComplianceReportQuery.class,
        (ComplianceReportQuery q) -> complianceReports.generate(q.from(), q.to()));
    return cachingBus;
  }

  @Bean
  public QueryBus queryBus(CachingQueryBus cachingBus, PostgresAuditStore auditStore) {
    return new AuditingQueryBus(cachingBus, auditStore);
  }

  @Bean
  public CacheInvalidator cacheInvalidator(CachingQueryBus cachingBus) {
    return cachingBus.cacheInvalidator();
  }

  /**
   * Decides who may open {@code GET /api/sse/{aggregateType}/{aggregateId}}: an authenticated
   * {@code ADMIN}, or the customer the stream belongs to (see {@link OwnerOrAdminStreamAccess} for
   * the rule per aggregate type). With {@code streamrune.sse.enabled=true} the framework serves the
   * endpoint and feeds it; a frame carries the event with {@code @Encrypted} fields decrypted, so
   * the application's part is this decision. Without an {@link SseAuthorizer} bean the framework
   * installs one that refuses every stream.
   *
   * <p>The framework's SSE controller hands the rule the request context its {@code
   * ScopedValueFilter} built for the subscribing request: the caller's id and the {@code role}
   * entry the rule decides by are both in it, so the wiring is the rule and the order read model.
   */
  @Bean
  public SseAuthorizer sseAuthorizer(OrderProjection orderProjection) {
    return new OwnerOrAdminStreamAccess(orderProjection::get)::isAuthorized;
  }

  /**
   * The customer and order read models as one caller may see them: an authenticated {@code ADMIN}
   * or the owner, the rule of {@code OwnerOrAdminAccess} that the SSE endpoint above applies too.
   * The customer and order controllers answer every read from it.
   */
  @Bean
  public OwnerOrAdminQueries ownerOrAdminQueries(
      CustomerProjection customerProjection, OrderProjection orderProjection) {
    return new OwnerOrAdminQueries(customerProjection, orderProjection);
  }

  /**
   * The order-fulfillment saga, with its deadline: {@code app.saga.fulfillment-timeout} (15 minutes
   * unless configured). The saga runner and the timeout runner below share this one instance.
   */
  @Bean
  public OrderFulfillmentSaga orderFulfillmentSaga(
      @Value("${app.saga.fulfillment-timeout:15m}") Duration fulfillmentTimeout) {
    return new OrderFulfillmentSaga(fulfillmentTimeout);
  }

  /**
   * The order-fulfillment saga runner. It is a bean so that the Spring integration finds it: for
   * every {@code SagaRunner} bean it starts a compensation retry sweeper, which re-drives a
   * compensation that failed transiently and faults it once {@code
   * streamrune.saga.compensation-retry-give-up-after} (1 hour by default) has passed — {@code POST
   * /api/admin/sagas/faulted/resume} resumes such a saga — it applies {@code
   * streamrune.inbox.retention-max-age} to the runner's key-age guard for compensations resumed by
   * a live event, and it applies {@code streamrune.saga.forward-fence} ({@code auto} unless
   * configured, which is on while single-active-consumer leadership is on) to the runner's forward
   * fence. {@code metrics} counts, among the saga meters, the forward commands the fence refuses
   * ({@code streamrune.saga.forward_commands_fenced}) and the steps run again in place after a lost
   * write of the saga row ({@code streamrune.saga.delivery_retried}).
   *
   * <p>{@code leadership} is the integration's single-active-consumer leadership ({@code
   * streamrune.subscription.single-active-consumer.enabled}, on unless configured). The runner
   * carries a lease over it, {@code "saga:" + saga type}: with more than one backend on the
   * database, one of them delivers the saga's events, claims its deadlines and retries its
   * compensations, and the others stand by and take over when it stops or dies. The lease is taken
   * by the subscription built with {@code sagaRunner(...)} below; without leadership ({@link
   * SubscriptionLeadership#NOOP}) every backend delivers.
   *
   * <p>{@code tracing} is the integration's {@link StreamRuneTracing} bean: the runner starts a
   * {@code saga/<SagaType>/step} span for each event it handles, linked to the command that
   * appended the event. The integration does not build saga runners, so it cannot hand them the
   * bean itself.
   */
  @Bean
  public SagaRunner<?> orderFulfillmentSagaRunner(
      OrderFulfillmentSaga orderFulfillmentSaga,
      PostgresSagaStore sagaStore,
      VirtualThreadCommandBus commandBus,
      PostgresSagaDeadLetterStore sagaDeadLetterStore,
      ObjectProvider<StreamRuneMetrics> metrics,
      ObjectProvider<SubscriptionLeadership> leadership,
      StreamRuneTracing tracing) {
    return SagaRunner.<OrderFulfillmentState>builder()
        .orchestrator(orderFulfillmentSaga)
        .sagaStore(sagaStore)
        .commandBus(commandBus)
        // Required: poison events (routing/decider failures) are quarantined here instead of
        // blocking the subscription.
        .sagaDeadLetterStore(sagaDeadLetterStore)
        .metrics(metrics.getIfAvailable(() -> StreamRuneMetrics.NOOP))
        // One backend delivers this saga type; the others stand by.
        .leadership(leadership.getIfAvailable(() -> SubscriptionLeadership.NOOP))
        .tracing(tracing)
        .build();
  }

  /**
   * Compensates a fulfillment that has not ended by its deadline ({@link
   * OrderFulfillmentSaga#timeout()}): every {@code app.saga.timeout-poll-interval} (10 seconds
   * unless configured) it claims each saga past its deadline and dispatches its compensation, which
   * is the order's cancellation whatever the state.
   *
   * <p>It is built from {@link #orderFulfillmentSagaRunner}, shares that runner's step lock and
   * follows its lease: it claims deadlines only while this backend leads the saga type through
   * {@link #orderFulfillmentSagaSubscription}, so it claims where the saga's steps run, and in this
   * process a claim at a saga's deadline waits for a delivery that is dispatching the saga's
   * forward commands. Around a handover two backends can overlap for a moment — a backend that dies
   * keeps its lease until the lease expires, and a deposed one may finish its page; there the saga
   * runner's forward fence keeps the order: a forward command is stored before the claim, and its
   * compensation has to cover it, or it is refused at its commit. {@code inboxRetentionMaxAge} is
   * the deployment's {@code streamrune.inbox.retention-max-age}: a compensation this runner resumes
   * after its keys may have been pruned is faulted instead of dispatched again. Started here, as
   * the subscriptions below are, and closed with the context, after the saga subscription.
   */
  @Bean(destroyMethod = "close")
  public SagaTimeoutRunner<OrderFulfillmentState> orderFulfillmentTimeoutRunner(
      OrderFulfillmentSaga orderFulfillmentSaga,
      PostgresSagaStore sagaStore,
      VirtualThreadCommandBus commandBus,
      SagaRunner<?> orderFulfillmentSagaRunner,
      StreamRuneProperties properties,
      ObjectProvider<StreamRuneMetrics> metrics,
      StreamRuneTracing tracing,
      @Value("${app.saga.timeout-poll-interval:10s}") Duration pollInterval) {
    var runner =
        SagaTimeoutRunner.<OrderFulfillmentState>builder()
            .decider(orderFulfillmentSaga)
            .sagaStore(sagaStore)
            .commandBus(commandBus)
            .sagaRunner(orderFulfillmentSagaRunner)
            .pollInterval(pollInterval)
            .metrics(metrics.getIfAvailable(() -> StreamRuneMetrics.NOOP))
            .inboxRetentionMaxAge(properties.inbox().retentionMaxAge())
            .tracing(tracing)
            .build();
    runner.start();
    return runner;
  }

  /**
   * Operator-triggered recovery of FAULTED order-fulfillment sagas, behind {@link
   * AdminController}'s saga endpoints. It drains a saga's quarantined events ({@code replayAll},
   * {@code replay}), resumes a compensation the auto-configured compensation retry sweeper gave up
   * on ({@code resumeFaulted}) and abandons an entry ({@code discard}). Nothing runs it on a
   * schedule: a poison event is a deterministic orchestrator bug that resolves only once a fix is
   * deployed. It feeds events through the same {@code orderFulfillmentSagaRunner} the live
   * subscription uses, so a replayed event takes the identical path, poison guard included.
   *
   * <p>{@code inboxRetentionMaxAge} is the deployment's {@code streamrune.inbox.retention-max-age}
   * (7 days unless configured). It arms the replayer's two key-age refusals: once a replay's first
   * attempt, or a faulted compensation's episode, is older than that window, the command-inbox keys
   * that deduplicate its commands may already be pruned, and re-running it could charge or refund a
   * customer twice. Such a replay answers {@code STALE_REDRIVE_BLOCKED} or {@code
   * STALE_COMPENSATION_BLOCKED} instead, until an operator who has reconciled what already executed
   * repeats it with {@code force}. Without the window both refusals are inert, and the forward path
   * has no other key-age guard. {@code metrics} records every outcome ({@code
   * streamrune.saga.replayed}, {@code streamrune.saga.resume_faulted}).
   */
  @Bean
  public SagaDeadLetterReplayer orderFulfillmentSagaDeadLetterReplayer(
      PostgresSagaDeadLetterStore sagaDeadLetterStore,
      PostgresSagaStore sagaStore,
      EventStore eventStore,
      SagaRunner<?> orderFulfillmentSagaRunner,
      StreamRuneProperties properties,
      ObjectProvider<StreamRuneMetrics> metrics) {
    return SagaDeadLetterReplayer.builder()
        .sagaDeadLetterStore(sagaDeadLetterStore)
        .sagaStore(sagaStore)
        .eventStore(eventStore)
        .sagaRunner(orderFulfillmentSagaRunner)
        .inboxRetentionMaxAge(properties.inbox().retentionMaxAge())
        .metrics(metrics.getIfAvailable(() -> StreamRuneMetrics.NOOP))
        .build();
  }

  /**
   * Subscribes the saga runner to the global event stream. Without this bean the saga would persist
   * nothing because no event listener is wired to feed the {@code SagaRunner}.
   *
   * <p>{@code sagaRunner(...)} delivers to the runner under the runner's lease: this subscription
   * takes the lease and holds it while it runs. On the backend that holds it, it delivers, and the
   * timeout runner and the compensation retry sweeper of the runner act; on every other backend it
   * reads nothing and asks for the lease again every polling interval. Closing it gives the lease
   * back after the page in flight. {@code healthContributor(...)} lists it in the health details as
   * {@code subscription.order-fulfillment-saga}, with its {@code role}: {@code LEADING} or {@code
   * STANDBY}. {@code tracing(...)} starts a {@code subscription/<name>/deliver} span for each batch
   * it delivers, as it does on the subscriptions below.
   *
   * <p>{@code startAt(BEGINNING)} says where the saga begins on a database it has never run on: at
   * the first event. Every order of this shop is the saga's to fulfill, also one stored before the
   * saga first started. The framework asks for this decision, because a saga that begins on history
   * sends commands for every past event.
   *
   * <p>An append wakes this subscription too: the framework hands its {@code AppendSignal} to every
   * {@code SagaRunner} bean, and the subscription takes it from the runner. The polling interval of
   * 500 ms covers a notification that got lost, and it spaces a standby's attempts to take the
   * lease. The Quarkus and Micronaut apps wire it alike.
   *
   * <p>The subscription depends on {@link #orderFulfillmentTimeoutRunner}, so it is closed before
   * that runner stops: a runner that stops while this backend leads logs a warning, and closing the
   * subscription first ends the lead.
   */
  @Bean(destroyMethod = "close")
  @DependsOn("orderFulfillmentTimeoutRunner")
  public PollingEventSubscription orderFulfillmentSagaSubscription(
      EventStore eventStore,
      OffsetStore offsetStore,
      SagaRunner<?> orderFulfillmentSagaRunner,
      ObjectProvider<SubscriptionHealthContributor> health,
      StreamRuneTracing tracing) {
    var subscription =
        PollingEventSubscription.builder()
            .subscriptionName(SubscriptionName.of("order-fulfillment-saga"))
            .eventStore(eventStore)
            .offsetStore(offsetStore)
            .config(SubscriptionConfig.pollingOnly(Duration.ofMillis(500)))
            .sagaRunner(orderFulfillmentSagaRunner)
            .startAt(StartPosition.BEGINNING)
            .healthContributor(health.getIfAvailable(() -> SubscriptionHealthContributor.NOOP))
            .tracing(tracing)
            .build();
    subscription.start();
    return subscription;
  }

  // Payment process manager: reacts to PaymentInitiated by capturing (or failing) the payment.
  @Bean
  public PaymentProcessManager paymentProcessManager(
      PaymentGatewaySimulator paymentGateway,
      PaymentGatewayCircuitBreaker paymentGatewayCircuitBreaker,
      VirtualThreadCommandBus commandBus,
      EventStore eventStore) {
    return new PaymentProcessManager(
        paymentGateway, paymentGatewayCircuitBreaker, commandBus, eventStore);
  }

  /**
   * Feeds the global event stream to the {@link PaymentProcessManager}. Without this subscription
   * nothing reacts to {@code PaymentInitiated}, so the saga would stall in {@code
   * AWAITING_PAYMENT}.
   *
   * <p>{@code leadership(...)} delivers under a lease named after the subscription, {@code
   * payment-process-manager}: with more than one backend on the database one of them captures the
   * payments, and the others stand by. {@code healthContributor(...)} lists it in the health
   * details with its {@code role}.
   *
   * <p>{@code appendSignal(...)} wakes the subscription when an event is appended, so a payment is
   * captured promptly. The polling interval of 500 ms covers a notification that got lost, and it
   * spaces a standby's attempts to take the lease. The Quarkus and Micronaut apps wire it alike.
   */
  @Bean(destroyMethod = "close")
  public PollingEventSubscription paymentProcessSubscription(
      EventStore eventStore,
      OffsetStore offsetStore,
      AppendSignal appendSignal,
      PaymentProcessManager paymentProcessManager,
      ObjectProvider<SubscriptionLeadership> leadership,
      ObjectProvider<SubscriptionHealthContributor> health,
      StreamRuneTracing tracing) {
    var subscription =
        PollingEventSubscription.builder()
            .subscriptionName(SubscriptionName.of("payment-process-manager"))
            .eventStore(eventStore)
            .offsetStore(offsetStore)
            .config(SubscriptionConfig.pollingOnly(Duration.ofMillis(500)))
            .appendSignal(appendSignal)
            .listener(paymentProcessManager)
            .leadership(leadership.getIfAvailable(() -> SubscriptionLeadership.NOOP))
            .healthContributor(health.getIfAvailable(() -> SubscriptionHealthContributor.NOOP))
            .tracing(tracing)
            .build();
    subscription.start();
    return subscription;
  }

  /** Prices every order from the product catalogue, as the product streams hold it. */
  @Bean
  public OrderPricing orderPricing(EventStore eventStore) {
    return new OrderPricing(eventStore);
  }

  /** The catalogue the inventory endpoints ask whether a product exists. */
  @Bean
  public ProductCatalog productCatalog(EventStore eventStore) {
    return new ProductCatalog(eventStore);
  }

  /** Undoes the money and stock of every cancelled order (OrderCancellationProcessManager). */
  @Bean
  public OrderCancellationProcessManager orderCancellationProcessManager(
      VirtualThreadCommandBus commandBus) {
    return new OrderCancellationProcessManager(commandBus);
  }

  /**
   * Feeds the global event stream to {@link #orderCancellationProcessManager}: with more than one
   * backend on the database, the one that holds the lease {@code order-cancellation} delivers.
   * Listed in the health details with its role.
   */
  @Bean(destroyMethod = "close")
  public PollingEventSubscription orderCancellationSubscription(
      EventStore eventStore,
      OffsetStore offsetStore,
      AppendSignal appendSignal,
      OrderCancellationProcessManager orderCancellationProcessManager,
      ObjectProvider<SubscriptionLeadership> leadership,
      ObjectProvider<SubscriptionHealthContributor> health,
      StreamRuneTracing tracing) {
    var subscription =
        PollingEventSubscription.builder()
            .subscriptionName(
                SubscriptionName.of(OrderCancellationProcessManager.SUBSCRIPTION_NAME))
            .eventStore(eventStore)
            .offsetStore(offsetStore)
            .config(SubscriptionConfig.pollingOnly(Duration.ofMillis(500)))
            .appendSignal(appendSignal)
            .listener(orderCancellationProcessManager)
            .leadership(leadership.getIfAvailable(() -> SubscriptionLeadership.NOOP))
            .healthContributor(health.getIfAvailable(() -> SubscriptionHealthContributor.NOOP))
            .tracing(tracing)
            .build();
    subscription.start();
    return subscription;
  }

  /** Commits the stock of every shipped order (OrderShipmentProcessManager). */
  @Bean
  public OrderShipmentProcessManager orderShipmentProcessManager(
      VirtualThreadCommandBus commandBus) {
    return new OrderShipmentProcessManager(commandBus);
  }

  /**
   * Feeds the global event stream to {@link #orderShipmentProcessManager}: with more than one
   * backend on the database, the one that holds the lease {@code order-shipment} delivers. Listed
   * in the health details with its role.
   */
  @Bean(destroyMethod = "close")
  public PollingEventSubscription orderShipmentSubscription(
      EventStore eventStore,
      OffsetStore offsetStore,
      AppendSignal appendSignal,
      OrderShipmentProcessManager orderShipmentProcessManager,
      ObjectProvider<SubscriptionLeadership> leadership,
      ObjectProvider<SubscriptionHealthContributor> health,
      StreamRuneTracing tracing) {
    var subscription =
        PollingEventSubscription.builder()
            .subscriptionName(SubscriptionName.of(OrderShipmentProcessManager.SUBSCRIPTION_NAME))
            .eventStore(eventStore)
            .offsetStore(offsetStore)
            .config(SubscriptionConfig.pollingOnly(Duration.ofMillis(500)))
            .appendSignal(appendSignal)
            .listener(orderShipmentProcessManager)
            .leadership(leadership.getIfAvailable(() -> SubscriptionLeadership.NOOP))
            .healthContributor(health.getIfAvailable(() -> SubscriptionHealthContributor.NOOP))
            .tracing(tracing)
            .build();
    subscription.start();
    return subscription;
  }
}
```

</details>

That is the whole wiring. With `streamrune.sse.enabled=true` the Spring integration registers three things:

- **`SseController`** — the endpoint. It builds the `StreamId` from the two path segments (an invalid one is a `400`), asks the `SseAuthorizer` whether the caller may read that stream, and subscribes the client. A refused caller gets `403 Forbidden` — the same answer whether the request named no caller at all or the wrong one; the framework does not answer `401`. The caller it hands the authorizer is the request context from Chapter 9: in the demo's trusted-gateway mode, `X-User-Id` as its user and `X-User-Role` as its `role` entry.
- **`SseEventPublisher`** — the in-process fan-out the controller subscribes its clients to, one bounded queue per client. A client that cannot keep up is disconnected, not skipped.
- **`SseEventFeed`** — what publishes. One per application instance: a polling subscription on the global stream that starts at the **head** of the stream when the application starts, reads every `streamrune.sse.polling-interval`, and hands each event to the clients of that event's own stream. It keeps its position in memory — no row in the offset store — and stops with the application. It reads, and decrypts, events only while a client is connected to its instance: with nobody subscribed a poll is one read of the head of the global stream, and no event is read or decrypted, however many are stored. With at least one client, on any stream, it reads and decrypts every event stored from then on, whichever stream it belongs to.

**Do not publish to `SseEventPublisher` yourself.** The feed already publishes every stored event; a subscription of your own that also calls `publish` would write every frame twice. `publish` takes the envelope only and routes it by the envelope's own stream id, so an event cannot reach the clients of another stream.

**Delivery is live, best-effort and at-most-once.** A frame reaches a client only while that client is connected. Nothing is redelivered and `Last-Event-ID` is not honoured: events stored before the client connected, while it was reconnecting, or while the instance was down are not sent to it. One exception: an event of its stream stored in the polling interval or so before the client subscribed, which the feed had not passed yet, can still arrive. Within one stream, frames arrive in version order, normally within one polling interval of the commit (longer while a read of the event store fails and is retried). Treat a frame as a notification — after every (re)connect read the current state from a query — and put anything that must see every event in a projection. Both feeds start at the head and are live; they differ in what a frame carries and who may open one. The Event Explorer feed of Step 5 is the global stream for everyone: anonymous, without a stream id or a payload. This endpoint is one stream, for its owner or an `ADMIN`, with the event's payload decrypted.

**A frame carries the payload, so the authorizer matters.** The frame's `id` is the event's global offset and its `data` is the event as the event store reads it — with `@Encrypted` fields decrypted. A client of `/api/sse/customer/c-1` therefore receives that customer's name and e-mail in plain text with every `CustomerRegistered` or `ProfileUpdated` stored while it is connected — which is why `OwnerOrAdminStreamAccess` lets in customer `c-1` and an `ADMIN` and nobody else. Without an `SseAuthorizer` bean the framework installs one that denies every stream, so forgetting the bean closes the endpoint rather than opening it.

> **Demo shortcut — protect this in production.** The rule is the one a real deployment keeps; what it is handed is not. The demo runs in the trusted-gateway mode without a gateway (Chapter 9), so the caller's id and role are whatever the client wrote into `X-User-Id` and `X-User-Role`: anyone who sends `X-User-Id: c-1` is customer `c-1`, and anyone who adds `X-User-Role: ADMIN` is an operator. Behind real authentication the same class decides on an identity the client cannot choose.

> **Quarkus and Micronaut.** The same property and an `SseAuthorizer` bean built from the same `OwnerOrAdminStreamAccess` switch the endpoint on in `quarkus-app` (`StreamRuneProducer#sseAuthorizer`) and `micronaut-app` (`StreamRuneFactory#sseAuthorizer`), and the framework feeds it there too; both apps keep the default polling interval of one second. The bean is the same one line in all three, because the rule reads the caller from its argument and each integration hands over the request context its own request filter built. The rule may read the database on all three — its one read of the order read model: on Spring it runs on the servlet request thread; on Quarkus the framework's SSE resource method is a blocking one (`@Blocking`), so Quarkus REST runs the request filter and the rule on a worker thread, never on a Vert.x event loop; on Micronaut the framework's `StreamRuneContextFilter` runs on the blocking executor and the controller with it. The apps differ in what a connected client sees when the app stops. On Spring the framework completes every open stream before the web server's graceful shutdown, so the client sees a normal end. Quarkus stops its HTTP server before it fires its shutdown event, and the one earlier point, the shutdown-delay event, exists only in an application built with `quarkus.shutdown.delay-enabled=true` — a build-time property, set in `quarkus-app`'s `application.properties`. With it the framework completes the open streams at the start of the shutdown, ahead of the server; built without it, the server cuts the connections, and with `quarkus.shutdown.timeout` set one connected client holds the shutdown for that whole timeout. On Micronaut the embedded server closes the connections as it stops. An `EventSource` reconnects in every case. On Micronaut the frame's `data` is written by Micronaut Serialization, so every domain event (and each record nested in one) needs a serializer: the events live in the framework-agnostic `domain` module, and `MicronautEcommerceApplication` imports them with `@SerdeImport`. Each of the three apps has an `SseLiveE2EIT` that opens a stream over HTTP, sends a command over HTTP and waits for the frame, and an `SseStreamAccessIT` that walks the table above over HTTP; the table itself is unit-tested in `queries` (`OwnerOrAdminStreamAccessTest`).

### Step 7: Verify — Health, Metrics, and SSE

Start the application with the health details on (stop it first if it runs):

```bash
MANAGEMENT_ENDPOINT_HEALTH_SHOW_DETAILS=always ./gradlew :spring-app:bootRun
```

Then run the following verification commands.

**Health check:**

```bash
curl -s http://localhost:8080/actuator/health | jq .
```

Expected response shape:

```json
{
  "status": "UP",
  "components": {
    "streamRune": {
      "status": "UP",
      "details": {
        "eventStore.lastGlobalOffset": 42,
        "subscription.order-fulfillment-saga": {
          "state": "RUNNING",
          "lag": 0,
          "errorCount": 0,
          "status": "UP",
          "role": "LEADING",
          "begun": true,
          "startOffset": 0
        },
        "subscription.payment-process-manager": {
          "state": "RUNNING",
          "lag": 0,
          "errorCount": 0,
          "status": "UP",
          "role": "LEADING",
          "begun": true,
          "startOffset": 0
        },
        "subscription.order-cancellation": {
          "state": "RUNNING",
          "lag": 0,
          "errorCount": 0,
          "status": "UP",
          "role": "LEADING",
          "begun": true,
          "startOffset": 0
        },
        "subscription.order-shipment": {
          "state": "RUNNING",
          "lag": 0,
          "errorCount": 0,
          "status": "UP",
          "role": "LEADING",
          "begun": true,
          "startOffset": 0
        },
        "subscription.products": {
          "state": "RUNNING",
          "lag": 0,
          "errorCount": 0,
          "status": "UP",
          "role": "LEADING",
          "begun": true,
          "startOffset": 0,
          "store": "postgres"
        },
        "relay.outbox-relay": {
          "status": "UP",
          "started": true,
          "alive": true,
          "consecutiveFailures": 0
        },
        "relay.dead-letter-retry": {
          "status": "UP",
          "started": true,
          "alive": true,
          "consecutiveFailures": 0
        }
      }
    },
    "db": { "status": "UP" },
    "diskSpace": { "status": "UP" }
  }
}
```

The `details` also hold one `relay.<name>` block for each retention sweeper, for the saga compensation-retry sweeper and for the saga's timeout runner (`relay.outbox-retention-sweeper`, `relay.inbox-retention-sweeper`, `relay.dead-letter-retention-sweeper`, `relay.saga-dead-letter-retention-sweeper`, and `relay.saga-compensation-retry:` and `relay.saga-timeout:` each followed by the saga's name, `order-fulfillment`), and one for the watch over the saga names the saga stores hold, `relay.saga-types` (Chapter 14, Step 3c), shortened here. The timeout runner is the application's (Chapter 11, Step 6); the integration finds the `SagaTimeoutRunner` bean and registers it like the relays it builds itself, so a timeout runner whose poll thread died turns the component `DOWN`. The block `relay.event-notify-listen` reports the connection on which the framework's `AppendSignal` listens for appended events (Chapter 5). Its `state` reads `listening`. When the connection has been gone for 30 seconds the block reads `DEGRADED`, never `DOWN`, because the subscriptions go on reading on their polling interval. Once Step 6b has switched the per-stream SSE endpoint on, one more block appears, `relay.sse-event-feed`: the framework reports the feed of that endpoint like its other polling threads, `DOWN` when the thread has died, because the endpoint would go on admitting clients while no event reached them. `StreamRuneHealthIT` checks this list.

Eight subscriptions are registered, each with its role: `order-fulfillment-saga`, `payment-process-manager`, `order-cancellation` and `order-shipment` — the saga's and those of its three process managers (Chapter 11, Steps 5b, 5c and 6) — and the four projections, `products`, `orders`, `customers` and `inventory`, of which the sample shows the first (Chapter 11 gives the projection runner its lease). Each is built with `.healthContributor(...)`, so it registers with the auto-configured `SubscriptionHealthContributor` when it starts and adds a `subscription.<name>` block: `state` (`RUNNING`, `PAUSED`, `STOPPED`), `lag` (the events between its checkpoint and the head of the store), `errorCount`, `status`, and `role`, the subscription's role under its lease. `begun` is `true` once the subscription has a checkpoint, and `startOffset` is the offset it began after, `0` for one that read the stream from its first event. A `DEGRADED` block adds `reason`, in words: `the lag is at or above 1000`, for example. A projection's block adds `store`, the name of the read-model store it is routed to (`postgres` for all four here; the saga and process-manager blocks carry none), and its `lag` is measured against the checkpoint kept in that store. With one backend all eight read `LEADING`. With two (Chapter 17) one backend reads `LEADING` and the other `STANDBY`; a standby is `RUNNING`, has no delivery errors and shares the leader's lag — the checkpoint is shared — so it reads `UP` while some backend leads and keeps up, and `DEGRADED` on both once the shared lag crosses `streamrune.subscription.health.lag-threshold` (1000 events unless configured). A listener that keeps failing — the payment process manager on a capture the store refuses, say — still shows first in the application log, as the poll loop's `ERROR` line for every attempt (Chapter 11, Step 5b): the block records it too. A subscription registered with `.healthContributor(...)` wraps its listener itself, so each page the listener throws on adds one to `errorCount`, and so does each read of the event stream that fails (an event of the page that no replica can read, say), and the block reads `DEGRADED` from the first of either; a page the listener returns from clears the delivery errors, a read that succeeds ends the run of failed reads, and the status then follows the other rules again: `DEGRADED` while the lag is at the threshold or the subscription is paused, `DOWN` only when it is stopped or has halted for good (errors alone never make it `DOWN`), otherwise `UP`. A standby delivers no page, so it reports `errorCount` `0` and counts afresh when it leads again. The checkpoint does not move past the failing event, so the block's `lag` also grows with every event stored after it, and crossing the threshold is a second reason for `DEGRADED`, independent of the errors. The demo's `MultiProjectionRunner` hands the contributor to the runner of each projection, which registers under the projection's name (the framework's `SseEventFeed` is not a subscription of that contributor; it is the `relay.sse-event-feed` block above). `StreamRuneHealthIT` checks the eight subscription blocks, and the Quarkus and Micronaut `ObservabilitySmokeSuiteIT` check that the four subscriptions are registered and lead. The role is `UNGATED` for a subscription that takes no lease, and `NOT_REPORTED` for a registration that reports none.

**Metrics — command counter:**

```bash
curl -s http://localhost:8080/actuator/metrics/streamrune.commands.dispatched | jq .
```

The meter name appears in the response because `MicrometerStreamRuneMetrics` registers `streamrune.commands.dispatched` at construction, like most of its meters (a few, such as the per-subscription `streamrune.subscriptions.lag` gauge, appear on their first sample) — so it is always discoverable. However, **the counter stays at 0.0 in the shipped demo** because the hand-rolled `commandBus` bean in `StreamRuneConfig.java` builds the bus with `.interceptors(...).snapshotPolicy(...).register(...)` but never calls `.metrics(...)`. The framework defaults to `StreamRuneMetrics.NOOP` when no metrics collector is wired, so `recordCommandDispatched()` is a no-op regardless of how many orders you place.

**Optional: wire the metrics collector into the command bus.** Give the `commandBus` bean a `StreamRuneMetrics metrics` parameter (the auto-configured `MicrometerStreamRuneMetrics`) and call `.metrics(metrics)` on the builder, so the counter increments; the listings of this chapter leave it out, as the demo does. The two lines that change:

```java
StreamRuneMetrics metrics, // a new parameter of commandBus(...)
.metrics(metrics) // on the builder, before .build()
```

After adding `.metrics(metrics)`, place an order and re-run the curl — `measurements[0].value` will increment by one per command dispatched. The same `.metrics(metrics)` call can be added to the `MultiProjectionRunner` builder to activate `streamrune.projections.*` counters as well.

**Metrics — forward commands the saga's fence refused:**

The saga runner and the timeout runner of Chapter 11 are built with the metrics bean (`.metrics(...)` in `orderFulfillmentSagaRunner` and `orderFulfillmentTimeoutRunner`), so the saga meters count from the start. One of them is the signal of the race Chapter 11's forward fence closes:

```bash
curl -s http://localhost:8080/actuator/metrics/streamrune.saga.forward_commands_fenced | jq .
```

`streamrune.saga.forward_commands_fenced`, tagged `saga.type`, counts the forward commands of a saga that were refused at their commit because the saga left its forward phase while the step was in flight: a compensation claimed it at its deadline, or it ended. Nothing of a refused command was stored, so a sample needs no repair. The counter is registered on its first sample: until a forward command has been refused, the endpoint answers `404`. With the default fifteen-minute deadline it stays there. With the saga leading on one backend it rarely moves even in Chapter 17's two-backend run, with its deadline of a second and a half: the deadline claim waits for the step in the same process, and the fence refuses a command only when a handover overlaps a step in flight. A rate that keeps climbing in production means deadlines shorter than the steps they bound.

**Metrics — saga steps run again in place:**

```bash
curl -s http://localhost:8080/actuator/metrics/streamrune.saga.delivery_retried | jq .
```

`streamrune.saga.delivery_retried`, tagged `saga.type`, counts the saga steps the runner ran again in place because its write of the saga row lost the compare-and-swap to another writer — a twin delivery, a deadline claim, another backend. The step reads the row that won and routes the event on it, without a backoff and without the subscription redelivering the page; one sample per run again, at most two per event (`streamrune.saga.cas_conflicts` counts the conflicts themselves). It needs no alert. With the saga subscription leading on one backend the writers rarely meet: a few samples around a handover, when a deposed leader may still finish a step the new one runs, or when a deadline falls inside a step. Like the fence counter, it is registered on its first sample.

**Metrics — saga steps in parallel:**

The saga runner steps the sagas of a page four at a time (Chapter 11, Step 6). Four meters, each tagged `saga.type`, show how the page uses its workers; a runner at a parallelism of 1 records none of them. The two gauges appear once the runner has stepped its first page, and read `0.0` while no page is in hand:

```bash
curl -s http://localhost:8080/actuator/metrics/streamrune.saga.steps.in_flight | jq .
```

```json
{
  "availableTags": [
    {
      "tag": "saga.type",
      "values": [
        "order-fulfillment"
      ]
    }
  ],
  "description": "Saga steps running now in a page of events",
  "measurements": [
    {
      "statistic": "VALUE",
      "value": 0.0
    }
  ],
  "name": "streamrune.saga.steps.in_flight"
}
```

- `streamrune.saga.steps.in_flight` (gauge): the steps running now, at most the parallelism. It standing at 4 while the next gauge is above zero means the four workers, not the number of sagas, limit the page.
- `streamrune.saga.page.pending` (gauge): the steps of the page in hand that have not started yet, the queue behind the running ones.
- `streamrune.saga.page.effective_parallelism` (distribution summary): for each page whose steps ran on more than one thread, the sum of its step times divided by the page's wall time. Near 4 the workers were busy; near 1 while the saga subscription lags, the page waited for one long saga.
- `streamrune.saga.page.failed` (counter): the pages that were not acknowledged, which the subscription delivers again (Chapter 11, Step 6). Its `stop` tag says why: `connection` when the page stopped on a connection-class failure (a lost connection, a pool that handed out none in time, too many connections), `third_failure` when three or more of its steps failed, and `none` when one saga's failure ended only that saga's part. It is registered on its first failed page, so it answers `404` until then.

At one order a second, the pace of Chapter 17's two-backend run, the leader's `streamrune.saga.steps.in_flight` stayed low, mostly between 0 and 2, with `streamrune.saga.page.pending` at or near 0. The same run with `PAUSE_SECONDS=0 ORDERS=120` puts them to work: on the leader `streamrune.saga.steps.in_flight` stood at 4 with `streamrune.saga.page.pending` up to 93. The meters are the leader's: a standby steps no page, so the four endpoints answer `404` there, and the summary answers `404` on any backend until a page has held the steps of two sagas. Ask the backend that leads once the run has ended, the one the script did not kill (8080 in the run Chapter 17 prints, 8091 when the script killed `backend`). There the summary read:

```bash
curl -s http://localhost:8080/actuator/metrics/streamrune.saga.page.effective_parallelism | jq .
```

```json
{
  "availableTags": [
    {
      "tag": "saga.type",
      "values": [
        "order-fulfillment"
      ]
    }
  ],
  "description": "Sum of a page's saga step times divided by its wall time",
  "measurements": [
    {
      "statistic": "COUNT",
      "value": 10.0
    },
    {
      "statistic": "TOTAL",
      "value": 35.814705495991724
    },
    {
      "statistic": "MAX",
      "value": 3.903030041072194
    }
  ],
  "name": "streamrune.saga.page.effective_parallelism"
}
```

`COUNT` is the pages with steps on more than one thread, `TOTAL` the sum of their ratios, and `MAX` the busiest page of the last two minutes or so, its four workers busy nearly all of its wall time. The maximum is Micrometer's and it decays: asked a few minutes after the last such page it reads `0.0`, while `COUNT` and `TOTAL` stay. `TOTAL` divided by `COUNT` is the mean.

**Metrics — the aggregate lock's pool:**

```bash
curl -s "http://localhost:8080/actuator/metrics/hikaricp.connections.active?tag=pool:streamrune-advisory-lock" | jq .
```

The tag picks the lock pool of Step 4b out of the two pools that report `hikaricp.connections.active`; without it the endpoint adds the application pool's connections in, and `availableTags` lists both pools. With the application idle the value is `0.0`: a command holds a lock connection only while it runs. `hikaricp.connections.pending` and `hikaricp.connections.timeout`, queried with the same tag, are the two to watch for saturation, and stay at `0.0` while the pool's connections cover the commands in flight.

**Paginated event list:**

```bash
curl -s -H "X-User-Id: admin-1" -H "X-User-Role: ADMIN" "http://localhost:8080/api/events?offset=0&limit=5" | jq .
```

Each item in the response array includes `globalOffset`, `streamId`, `aggregateType`, `aggregateId`, `eventType`, `timestamp`, and `payload`. Leave the header out and the answer is `403 Forbidden`.

**Per-stream events:**

```bash
curl -s -H "X-User-Id: admin-1" -H "X-User-Role: ADMIN" http://localhost:8080/api/events/order/o-100 | jq .
```

`o-100` is the order of Chapter 11; any order id you placed works (the stream is `order:<orderId>`, so the path carries the type `order` and the id as two segments). The response contains all events for that stream in append order.

Now read a customer's stream the same way, for example the customer from Chapter 6:

```bash
curl -s -H "X-User-Id: admin-1" -H "X-User-Role: ADMIN" http://localhost:8080/api/events/customer/c-1 | jq '.[0].payload'
```

The name, e-mail and address are there in plain text, although the `payload` column of `event_stream` holds ciphertext for them: the event store decrypted the fields for the caller. This is the reason the endpoint asks for the role.

**Live SSE stream:**

```bash
curl -N http://localhost:8080/api/events/sse
```

The `-N` flag disables buffering. The first line is `: connected`, a comment: the connection stands at the head of the global stream. Nothing stored earlier follows it, however many events the store holds. Leave the connection open and place an order in a separate terminal:

```bash
curl -s -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -H "X-User-Id: c-1" -H "X-User-Role: CUSTOMER" \
  -d '{"orderId": "o-obs-1", "customerId": "c-1", "lines": [{"productId": "p-1", "quantity": 1}]}'
```

Within one second you should see SSE frames appear in the first terminal, one per event appended. The feed needs no header, and a frame names no stream and carries no payload:

```
id:17
data: {"globalOffset":17,"aggregateType":"order","eventType":"OrderPlaced","timestamp":"2026-10-04T08:45:09.326626042Z"}
```

The frame says that an order was placed and when. It does not say that the order is `o-obs-1` or that `c-1` placed it: the stream id is not in it. The frames of the payment, the inventory and the order's confirmation follow, each with its own aggregate type and event type. When nothing happens for five seconds the terminal shows `: keepalive`, another comment. Stop `curl` and start it again: the new connection begins with `: connected` and shows none of the frames the first one received.

**Live SSE stream of one aggregate:**

The framework's endpoint from Step 6b streams one stream, with payloads, to an `ADMIN` or to the stream's owner. Start with the callers it turns away. Without an identity:

```bash
curl -s -o /dev/null -w "%{http_code}\n" http://localhost:8080/api/sse/customer/c-1
```

```
403
```

As another customer:

```bash
curl -s -o /dev/null -w "%{http_code}\n" \
  -H "X-User-Id: c-2" -H "X-User-Role: CUSTOMER" \
  http://localhost:8080/api/sse/customer/c-1
```

```
403
```

Customer `c-1` (registered in Chapter 6) may open their own stream:

```bash
curl -N -H "X-User-Id: c-1" -H "X-User-Role: CUSTOMER" http://localhost:8080/api/sse/customer/c-1
```

`curl` prints one line at once:

```
: keepalive
```

That is the stream's opening comment. The endpoint writes it as soon as the client is subscribed, so from this line on every event of `customer:c-1` reaches this terminal. Change the profile in the other terminal:

```bash
curl -s -X PUT http://localhost:8080/api/customers/c-1 \
  -H "Content-Type: application/json" \
  -H "X-User-Id: c-1" -H "X-User-Role: CUSTOMER" \
  -d '{"name": "Alice Smith", "email": "alice.smith@example.com", "address": "123 Main St", "phone": "+1234567890"}'
```

Within the polling interval the `ProfileUpdated` event arrives as a frame below the opening comment — the whole event as JSON, the encrypted fields in plain text, and its global offset as the `id`:

```
: keepalive

data: {"customerId":"c-1","name":"Alice Smith","email":"alice.smith@example.com","address":"123 Main St","phone":"+1234567890"}
id:21

```

That frame is the reason for the two `403`s above. Stop `curl` with Ctrl-C.

An operator may open any stream of the five aggregate types, including one that does not exist yet. Subscribe to an order before it is placed:

```bash
curl -N -H "X-User-Id: ops-1" -H "X-User-Role: ADMIN" http://localhost:8080/api/sse/order/o-obs-2
```

It prints `: keepalive` and waits: the stream is open, though no event of that order exists. Place the order in the other terminal:

```bash
curl -s -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -H "X-User-Id: c-1" -H "X-User-Role: CUSTOMER" \
  -d '{"orderId": "o-obs-2", "customerId": "c-1", "lines": [{"productId": "p-1", "quantity": 1}]}'
```

Within the polling interval the `OrderPlaced` event arrives. The stored event holds each line's unit price, which the catalogue set when the order was placed: `p-1` at 21.99, the price an `ADMIN` gave it in Chapter 9 (Step 7) after Chapter 5 had raised it to 34.99:

```
: keepalive

data: {"orderId":"o-obs-2","customerId":"c-1","lines":[{"productId":"p-1","quantity":1,"unitPrice":{"amount":21.99,"currency":"USD"}}],"total":{"amount":21.99,"currency":"USD"}}
id:22

```

More frames follow as the saga from Chapter 11 drives the order on (`OrderConfirmed`, or `OrderCancelled` when the stock cannot be reserved). The payment and inventory events of the same order do not appear: they belong to other streams. Stop `curl`, start it again, and nothing is replayed — after its opening `: keepalive` the stream stays silent until the next event of `order:o-obs-2` is stored.

The order now has a row in the order read model that names `c-1` as its customer, so `c-1` may open `order:o-obs-2` as well (`-H "X-User-Id: c-1" -H "X-User-Role: CUSTOMER"`), while `c-2` gets `403` — and so would `c-1` have, had they asked before the order was placed.

Two details of the wire. Lines that start with a colon are comments, which an SSE client ignores. Every stream opens with one, `: keepalive`, written as soon as the client is subscribed: it commits the response, so `curl -i` prints `200` and the headers at once, and it tells the client that an event stored from now on will reach it. The same line is the keepalive the controller writes every `streamrune.sse.keep-alive-interval` (30 seconds by default), which is how a client that vanished is noticed. And authorization is decided once, when the stream opens: a refusal is an immediate `403`, and a caller who loses access keeps the stream they have until the server ends it, after `streamrune.sse.timeout` (5 minutes by default) at the latest; the client that reconnects is asked again.

---

## What We Learned

**`MicrometerStreamRuneMetrics`** implements `StreamRuneMetrics` using `io.micrometer.core.instrument.MeterRegistry`. It registers counters, timers, and gauges for commands, events, projections, subscriptions, and the other subsystems, under the names `MetricNames` publishes. The framework's `VirtualThreadCommandBus` and `MultiProjectionRunner` increment these counters at each processing stage **when a `StreamRuneMetrics` collector is wired into their builders (`.metrics(...)`)**. The shipped demo wires its command bus and projection runner by hand without a metrics collector, so their meters are registered and discoverable but stay at zero until you pass the bean in (see the optional step in Step 7 above); its saga runner and timeout runner get the bean, so the saga meters, `streamrune.saga.forward_commands_fenced` among them, count. `StreamRuneAutoConfiguration` registers the `MicrometerStreamRuneMetrics` bean automatically when a `MeterRegistry` is present; you can override it by declaring your own `StreamRuneMetrics` bean. The meter names follow the `streamrune.*` namespace and are dimensional, so they export cleanly to any Micrometer registry — including Prometheus, once you add `micrometer-registry-prometheus` (the demo ships only the in-memory `SimpleMeterRegistry`).

**Tracing** goes through one value, the integration's `StreamRuneTracing` bean, which traces through the application's `OpenTelemetry` bean (here Spring Boot's SDK), or through the global OpenTelemetry the Java agent registers, and is `StreamRuneTracing.NOOP` without either. The integration hands it to what it builds; `StreamRuneConfig` hands it to what it builds itself: `tracing(...)` on the command bus, which adds `TracingCommandInterceptor` in the outermost slot of the chain, on the projection runner, the saga and timeout runners and the subscriptions, and `traced(...)` on the `PgAdvisoryLocker`. A command is one trace, `command/<CommandType>` with `lock/acquire`, `eventstore/load` and `eventstore/append` under it, under the HTTP request's span; the saga steps, subscription deliveries and outbox publishing it sets off are traces of their own, linked to the command whose events they handle. `streamrune.tracing.enabled` and one key per area switch the spans off. The attributes carry no payload, no `@Encrypted` value and nothing taken from the request's user or the crypto subject, but the ids go out as they are: where an aggregate's id is the customer's id, as here, it is in every trace of that customer's commands, and a refused command's span names the refusal by its type alone.

**`StreamRuneHealthIndicator`** implements Spring Boot's `HealthIndicator` and checks things in sequence: the JDBC `DataSource` connection validity, the head of the event stream as the application's `EventStore` reports it (`eventStore.lastGlobalOffset`), the lag and error count of each registered subscription via `SubscriptionHealthContributor`, and the liveness of each background relay registered with `BackgroundRelayHealthContributor`. If the database is unreachable, the status is `DOWN` immediately. If any subscription reports `DOWN`, or a started relay's poll thread has died, the overall status is also `DOWN`. All checks are exposed as named details so that operators can distinguish a database failure from a subscription lag spike at a glance.

**The aggregate lock's pool** reports to Micrometer once `withDedicatedPool` is handed `new MicrometerMetricsTrackerFactory(meterRegistry)`, HikariCP's tracker for a `MeterRegistry`; the locker still owns the pool and closes it. Its meters reach `/actuator/metrics` as `hikaricp.connections.*`, tagged `pool=streamrune-advisory-lock`: `active` at `max` with `pending` above zero is a saturated pool, and `timeout` counts the waits for a connection that ran out, each one an attempt of a command that failed with `LockException`.

**`EventExplorerController`** provides the `GET /api/events` paginated global stream, `GET /api/events/{aggregateType}/{aggregateId}` per-stream event list, and `GET /api/events/sse` live SSE stream. The first two return event payloads as the event store reads them — decrypted — and answer only to an `ADMIN`; that check is a demo shortcut on two client-supplied headers, and a real deployment puts such an endpoint behind real authentication. The SSE endpoint is open, and because it cannot ask who is calling it names no stream and carries no payload: `LiveFeed` runs one reader per app for at most 100 connections: a connection begins at the head of the global stream, the reader polls `EventStore.readGlobalStream` once a second, and each event stored from then on goes to every connected client as an unnamed `ServerSentEvent<String>` with the global offset as the SSE `id` field and a `LiveFeedFrame` — the global offset, the aggregate type, the event type and the timestamp — as its data. A connection is never served the store's history, and its reader ends when the client leaves or the app stops. A view that wants the detail reads it from the guarded endpoints. `Flux.create` bridges the imperative polling thread to the reactive `Flux` the controller returns.

**The framework's SSE endpoint** (`GET /api/sse/{aggregateType}/{aggregateId}`, `streamrune.sse.enabled=true`) streams the events of one aggregate with their payloads. The integration serves it and feeds it: an `SseEventFeed` per application instance reads the global stream from its head every `streamrune.sse.polling-interval`, while a client is connected to that instance, and publishes each event through `SseEventPublisher.publish(EventEnvelope)` to the clients of that event's stream; with no client connected it reads the head of the stream and no event. The application writes no feeder; it supplies the `SseAuthorizer` that decides who may open which stream, and without one every stream answers `403`. The demo's is `OwnerOrAdminStreamAccess`, one framework-agnostic class the three apps share: an authenticated `ADMIN`, or the customer the stream belongs to — the customer themself for a `customer` stream, the customer the order read model names for an `order` stream — and `403` for everyone else, for every other aggregate type, and for a caller without an identity. The rule is asked once, when a stream opens; the stream then opens with a `: keepalive` comment, written as soon as the client is subscribed. Delivery is live, best-effort and at-most-once — no replay, no `Last-Event-ID` — so a frame is a notification, and a consumer that must see every event is a projection.

---

## Next Up

The backend is complete. Let's look at the frontend.
