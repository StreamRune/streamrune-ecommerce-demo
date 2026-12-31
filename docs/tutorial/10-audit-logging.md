# Chapter 10 — Audit Logging

> **What you'll learn:**
> - How to annotate commands with `@Auditable` to opt them into audit recording
> - How `AuditCommandInterceptor` captures who ran a command, what it was, when it ran, and whether it succeeded
> - How `PostgresAuditStore` persists entries to an append-only `audit_log` table
> - How `AuditingQueryBus` transparently logs sensitive queries without touching query handlers
> - How to expose audit data through a REST endpoint and a `ComplianceReportQuery`

---

## What We're Building and Why

Every production e-commerce system needs an audit trail. Regulators ask "who changed this order?" Support teams ask "why did this payment fail?" Security teams ask "which admin accounts were active last Tuesday?" Without an audit log, answering these questions means replaying events and guessing from timestamps. With one, every command execution is a first-class record.

StreamRune's audit system has three parts that work together.

**Command auditing** is handled by `AuditCommandInterceptor`, a `CommandInterceptor` that runs for every command. In `before()` it captures the caller's identity from `StreamRuneContext`. In `after()` it writes an `AuditEntry` with the outcome, the aggregate targeted, and the number of events produced. In `onError()` it writes a `FAILURE` entry with the error message. This happens regardless of whether the command succeeded or failed — an attempted unauthorized action is exactly the kind of thing an audit log should capture.

**Query auditing** is selective. Most queries — list orders, get a product — are routine read traffic and do not need to be recorded. Sensitive queries do. You signal this by placing `@Auditable` on the query class. `AuditingQueryBus` is a decorator that wraps your existing query bus. When it receives a query, it checks for `@Auditable` using a cached reflection lookup. If the annotation is absent, the query passes through untouched. If it is present, the bus records the dispatch to `AuditStore` both on success and on failure. This is the same pattern as the interceptor: it wraps, it delegates, it records.

**Storage** is handled by `PostgresAuditStore`, which writes to an `audit_log` table created by Flyway. The table is append-only — entries are never updated or deleted. The same table is used for both command and query audit entries; queries carry no aggregate type or id and `eventCount=0`.

---

## Step by Step

### Step 1 — Commands need no annotation

`AuditCommandInterceptor` (Step 3) records every command the bus dispatches, so the command records stay as Chapter 9 left them: nothing in `domain` changes in this chapter. `@Auditable` matters on **queries** (Step 4): only a query class that carries it is recorded.

### Step 2 — The PostgresAuditStore bean

The audit interceptor writes through the `PostgresAuditStore` bean that `StreamRuneConfig` declares since Chapter 7, where `ForgetSubjectService` records every forget with it:

```java
@Bean
public PostgresAuditStore auditStore(DataSource ds) {
  return new PostgresAuditStore(ds);
}
```

`PostgresAuditStore` implements the `AuditStore` interface from `streamrune-core`. Its `save(AuditEntry)` method executes a single `INSERT` into the `audit_log` table. The table carries an `id BIGSERIAL` surrogate primary key plus the columns `command_id`, `command_type`, `aggregate_type`, `aggregate_id`, `user_id`, `occurred_at`, `outcome`, `error_message`, `event_count`, and `correlation_id`. `aggregate_type` is the registered type of the command's aggregate (`NULL` for query-origin and subject entries); `idx_audit_aggregate` indexes `(aggregate_type, aggregate_id)`. The framework's `V001__streamrune_baseline.sql` creates the table already in this final shape — including the `correlation_id` column and a nullable `command_id`, so query-origin entries can leave it unset. The event store factory applied that baseline on the application's first start (Chapter 1), so the table is already there.

### Step 3 — Create AuditCommandInterceptor bean and add it to the interceptor chain

Still in `StreamRuneConfig.java`, add a bean for the interceptor:

```java
@Bean
public AuditCommandInterceptor auditInterceptor(PostgresAuditStore store) {
  return new AuditCommandInterceptor(store);
}
```

Then wire it into the `VirtualThreadCommandBus` builder, in front of the two interceptors of chapters 3 and 9 (`AuditCommandInterceptor` comes with `org.streamrune.runtime.*`). The command bus bean now reads:

```java
@Bean
public VirtualThreadCommandBus commandBus(
    EventStore store,
    EventTypeRegistry eventTypeRegistry,
    BeanValidationInterceptor validation,
    AnnotationAuthorizationInterceptor auth,
    AuditCommandInterceptor audit) {
  return VirtualThreadCommandBus.builder()
      .eventStore(store)
      .eventTypeRegistry(eventTypeRegistry)
      .interceptors(audit, auth, validation)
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
      .build();
}
```

Interceptor ordering matters here: `audit` goes first, in front of `auth`. The bus delivers `onError()` only to the interceptors whose `before()` completed. Behind the authorization interceptor, the audit interceptor would never see a refused command: authorization throws before audit's `before()` runs, and the attempt leaves no trace. In front, audit's `before()` has already run when authorization refuses, so its `onError()` records the attempt as a `FAILURE` entry with the caller's id and the refusal message. A command Bean Validation rejects is recorded the same way. An attempt to do something you may not do is exactly what an audit log exists to capture. This is the framework's canonical order (`CommandInterceptorOrdering` in `streamrune-runtime`); the Quarkus and Micronaut apps get it from their integrations, which sort the chain they assemble, and all three apps check it with the same test (`shipOrderWithoutAdminRoleReturns403AndIsAuditedAsAFailure`).

`AuditCommandInterceptor` captures the caller's user ID in `before()` by reading `StreamRuneContext.CURRENT`, and the bound `CorrelationId` with it, so each audit row is tied back to the originating business flow (the correlation id is `null` when no request context was bound). For a command a saga dispatches, and for a command that continues a saga's event (the payment process manager of Chapter 11), that id is the saga's own, `streamrune:saga:<sagaType>:<sagaId>`. The request filter refuses the `streamrune:` prefix from a client (Chapter 9), so a row that carries it was written by a command that ran with that saga's origin bound. It pushes both onto a per-thread stack, so they remain available in `after()` and `onError()`, which run on the same thread after the `ScopedValue` scope may have moved. It is a stack rather than a single slot because a process manager can dispatch a nested command on the same thread before the outer command's callback runs. In `after()`, it writes a `SUCCESS` entry with the event count from `ctx.result()`, or a `VETOED` entry when a later interceptor's `before()` returned `false` and the command did not run. In `onError()`, it writes a `FAILURE` entry with the exception message and `eventCount=0`. Each callback takes its frame off the stack before writing and removes the `ThreadLocal` once the stack is empty, so a pooled thread carries nothing over.

### Step 4 — Wrap the `queryBus` bean with `AuditingQueryBus`

Chapter 5 registered the query handlers on the `cachingQueryBus` bean, and the controllers have injected it as their `QueryBus`. Wrap it: the `queryBus` bean is an `AuditingQueryBus` around the caching bus, and the `cachingQueryBus` bean keeps the registration of Chapter 5 (Step 6 adds a second one). With two `QueryBus` beans in the context, Spring hands `ProductQueryController`'s `QueryBus queryBus` parameter the bean whose name matches it, `queryBus`.

Add the `queryBus` bean to `StreamRuneConfig`:

```java
@Bean
public QueryBus queryBus(CachingQueryBus cachingBus, PostgresAuditStore auditStore) {
  return new AuditingQueryBus(cachingBus, auditStore);
}
```

(The parameter name is arbitrary — Spring injects the `CachingQueryBus` bean by type — but the real demo names it `cachingBus`, so we match that here.)

`AuditingQueryBus` comes with `org.streamrune.runtime.*`. The whole class at the end of this chapter:

<details>
<summary><code>StreamRuneConfig.java</code> at the end of Chapter 10</summary>

```java
package org.streamrune.ecommerce.spring.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import java.util.List;
import javax.sql.DataSource;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.streamrune.core.*;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.projection.ProjectionIndex;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.core.projection.ReadModelStore;
import org.streamrune.core.subscription.AppendSignal;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.types.StreamId;
import org.streamrune.core.upcasting.EventUpcaster;
import org.streamrune.crypto.postgres.PostgresCryptoEngine;
import org.streamrune.ecommerce.commands.customer.CustomerDecider;
import org.streamrune.ecommerce.commands.order.OrderDecider;
import org.streamrune.ecommerce.commands.order.OrderPricing;
import org.streamrune.ecommerce.commands.product.ProductDecider;
import org.streamrune.ecommerce.commands.upcaster.ProductCreatedUpcaster;
import org.streamrune.ecommerce.domain.customer.CustomerCommand;
import org.streamrune.ecommerce.domain.customer.CustomerState;
import org.streamrune.ecommerce.domain.order.OrderCommand;
import org.streamrune.ecommerce.domain.order.OrderState;
import org.streamrune.ecommerce.domain.product.ProductCommand;
import org.streamrune.ecommerce.domain.product.ProductState;
import org.streamrune.ecommerce.projections.*;
import org.streamrune.ecommerce.projections.access.OwnerOrAdminQueries;
import org.streamrune.ecommerce.queries.query.ComplianceReportQuery;
import org.streamrune.ecommerce.queries.query.ListProducts;
import org.streamrune.postgres.*;
import org.streamrune.runtime.*;
import org.streamrune.runtime.gdpr.ForgetSubjectService;
import org.streamrune.spring.StreamRuneProperties;

@Configuration(proxyBeanMethods = false)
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
        // Aggregate states, each named explicitly: the bus snapshots a state under that name and
        // refuses to write a snapshot for a state class that has no registered name.
        .registerState("ProductState", ProductState.class)
        .registerState("OrderState", OrderState.class)
        .registerState("CustomerState", CustomerState.class)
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

  @Bean
  public PostgresAuditStore auditStore(DataSource ds) {
    return new PostgresAuditStore(ds);
  }

  @Bean
  public HeaderUserRoleResolver userRoleResolver() {
    return new HeaderUserRoleResolver();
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
  public VirtualThreadCommandBus commandBus(
      EventStore store,
      EventTypeRegistry eventTypeRegistry,
      BeanValidationInterceptor validation,
      AnnotationAuthorizationInterceptor auth,
      AuditCommandInterceptor audit) {
    return VirtualThreadCommandBus.builder()
        .eventStore(store)
        .eventTypeRegistry(eventTypeRegistry)
        .interceptors(audit, auth, validation)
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

  @Bean(destroyMethod = "close")
  public MultiProjectionRunner projectionRunner(
      EventStore eventStore,
      @Qualifier("streamRuneDefaultReadModelStore") ReadModelStore readModelStore,
      StreamRuneProperties properties,
      AppendSignal appendSignal,
      ProductProjection productProjection,
      OrderProjection orderProjection,
      CustomerProjection customerProjection,
      CacheInvalidator cacheInvalidator) {
    var runner =
        MultiProjectionRunner.builder()
            .eventStore(eventStore)
            .subscriptionConfig(projectionPolling(properties))
            .appendSignal(appendSignal)
            // Every TRANSACTIONAL_LOCAL registration below reads its checkpoint from, and commits
            // its read-model write and its checkpoint in ONE transaction through, the read-model
            // store's pair.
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
            .build();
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
   * The customer and order read models as one caller may see them: an authenticated {@code ADMIN}
   * or the owner, the rule of {@code OwnerOrAdminAccess}. The customer and order controllers answer
   * every read from it.
   */
  @Bean
  public OwnerOrAdminQueries ownerOrAdminQueries(
      CustomerProjection customerProjection, OrderProjection orderProjection) {
    return new OwnerOrAdminQueries(customerProjection, orderProjection);
  }

  /** Prices every order from the product catalogue, as the product streams hold it. */
  @Bean
  public OrderPricing orderPricing(EventStore eventStore) {
    return new OrderPricing(eventStore);
  }
}
```

</details>

The wrapping order is `AuditingQueryBus → CachingQueryBus → SimpleQueryBus`. Dispatched queries hit `AuditingQueryBus` first — every `@Auditable` query dispatch is recorded before being forwarded to the caching bus. If the result is already in the cache, the caching bus returns it immediately and no handler is called. This means cache hits **are** recorded in the audit log (the dispatch happened), but the handler was never reached. If you prefer to audit only cache misses, swap the order — but the real demo wraps `CachingQueryBus` inside `AuditingQueryBus` as shown above.

`AuditingQueryBus` checks each incoming query for `@Auditable` using `Class.isAnnotationPresent`. The result is cached in a `ConcurrentHashMap<Class<?>, Boolean>` so the reflection call only happens once per query type. Queries without the annotation are passed straight to the delegate.

### Step 5 — Create AuditController

Create `spring-app/src/main/java/org/streamrune/ecommerce/spring/controller/AuditController.java`:

```java
package org.streamrune.ecommerce.spring.controller;

import java.sql.ResultSet;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import javax.sql.DataSource;
import org.springframework.web.bind.annotation.*;
import org.streamrune.core.QueryBus;
import org.streamrune.core.audit.ComplianceReport;
import org.streamrune.ecommerce.queries.access.OwnerOrAdminAccess;
import org.streamrune.ecommerce.queries.query.ComplianceReportQuery;

/**
 * The command audit log and the compliance report, for the {@code ADMIN} role ({@code 403}
 * otherwise): a row names the user who sent a command and the aggregate it was sent to, for every
 * customer.
 *
 * <p>The report is a {@link ComplianceReportQuery} dispatched on the application's {@link
 * QueryBus}, whose {@code AuditingQueryBus} records the dispatch, because the query is
 * {@code @Auditable}: asking for a report is itself a row of the audit trail.
 */
@RestController
@RequestMapping("/api/audit")
public class AuditController {

  private final DataSource dataSource;
  private final QueryBus queryBus;

  public AuditController(DataSource dataSource, QueryBus queryBus) {
    this.dataSource = dataSource;
    this.queryBus = queryBus;
  }

  @GetMapping("/commands")
  public List<Map<String, Object>> commandAuditLog(@RequestParam(defaultValue = "100") int limit) {
    OwnerOrAdminAccess.requireAdmin(RequestCaller.current());
    var results = new ArrayList<Map<String, Object>>();
    try (var conn = dataSource.getConnection();
        var ps =
            conn.prepareStatement(
                "SELECT id, command_id, command_type, aggregate_id, user_id, occurred_at, outcome, "
                    + "error_message, event_count FROM audit_log ORDER BY occurred_at DESC LIMIT ?")) {
      ps.setInt(1, limit);
      try (ResultSet rs = ps.executeQuery()) {
        while (rs.next()) {
          results.add(
              Map.of(
                  "id", rs.getLong("id"),
                  "commandId", rs.getString("command_id") != null ? rs.getString("command_id") : "",
                  "commandType", rs.getString("command_type"),
                  "aggregateId",
                      rs.getString("aggregate_id") != null ? rs.getString("aggregate_id") : "",
                  "userId", rs.getString("user_id") != null ? rs.getString("user_id") : "",
                  "occurredAt", rs.getTimestamp("occurred_at").toInstant().toString(),
                  "outcome", rs.getString("outcome"),
                  "eventCount", rs.getInt("event_count")));
        }
      }
    } catch (Exception e) {
      throw new RuntimeException("Failed to query audit log", e);
    }
    return results;
  }

  /**
   * The compliance report of the audit trail between two instants, inclusive: how many commands and
   * queries ran, how many failed, and the counts by type and by user. {@code from} and {@code to}
   * are ISO-8601 instants ({@code 2026-01-01T00:00:00Z}); a missing or unreadable one, or a {@code
   * from} after the {@code to}, is {@code 400}.
   */
  @GetMapping("/compliance-report")
  public ComplianceReport complianceReport(
      @RequestParam(required = false) String from, @RequestParam(required = false) String to) {
    Instant start = instant(from, "from");
    Instant end = instant(to, "to");
    if (start.isAfter(end)) {
      throw new IllegalArgumentException("from must not be after to");
    }
    OwnerOrAdminAccess.requireAdmin(RequestCaller.current());
    return queryBus.dispatch(new ComplianceReportQuery(start, end));
  }

  private static Instant instant(String value, String name) {
    if (value == null || value.isBlank()) {
      throw new IllegalArgumentException(name + " is required");
    }
    try {
      return Instant.parse(value);
    } catch (DateTimeParseException e) {
      throw new IllegalArgumentException(name + " must be an ISO-8601 instant");
    }
  }
}
```

`GET /api/audit/commands` queries `audit_log` directly via JDBC rather than through a query handler. The endpoint is intentionally read-only and paginated — the `limit` parameter prevents runaway result sets. In a production system you would add filtering by date range, user ID, or outcome. The second endpoint, `GET /api/audit/compliance-report`, goes through the query bus instead; Step 6 creates the query it dispatches and registers its handler.

Its guard comes first: the log says who sent which command to which aggregate, for every customer, so it is for operators. `@RequireRole` guards commands, and this is a read, so the controller calls `OwnerOrAdminAccess.requireAdmin` from Chapter 9 with the caller `RequestCaller` hands it, and a request from anyone but an `ADMIN` is answered `403`. The report endpoint reads its `from` and `to` first, so a request without them, with one that is not an ISO-8601 instant, or with a `from` after the `to`, is a `400` whoever sent it, and a well-formed one from anyone but an `ADMIN` is a `403`. The identity and the role are the `X-User-Id` and `X-User-Role` headers — the demo shortcut from Chapter 9, which a real deployment replaces with authentication.

### Step 6 — Create ComplianceReportQuery

Create `queries/src/main/java/org/streamrune/ecommerce/queries/query/ComplianceReportQuery.java`:

```java
package org.streamrune.ecommerce.queries.query;

import java.time.Instant;
import org.streamrune.core.audit.Auditable;

@Auditable
public record ComplianceReportQuery(Instant from, Instant to)
    implements org.streamrune.core.Query<org.streamrune.core.audit.ComplianceReport> {}
```

Notice that the record implements `Query<R>`. That is what makes it dispatchable through `AuditingQueryBus`, whose signature is `<R> R dispatch(Query<R> query)` — a bare record with no `implements` clause could never reach the bus. The result type is `org.streamrune.core.audit.ComplianceReport`, an aggregated report record from `streamrune-core`.

Both the `Query` interface and the `ComplianceReport` result type are fully qualified on purpose. `streamrune-core` already ships an unrelated **interface** named `org.streamrune.core.audit.ComplianceReportQuery` (a service interface for generating reports — nothing to do with this demo record). A wildcard import of `org.streamrune.core.audit.*` would pull that interface into scope and clash with the record you are defining here, so the real demo fully qualifies both `org.streamrune.core.Query` and `org.streamrune.core.audit.ComplianceReport` instead of importing them.

This query represents a compliance report request for a given time window. The `@Auditable` annotation tells `AuditingQueryBus` to record every dispatch — including who requested the report, when, and whether it succeeded. Compliance reports are themselves a sensitive operation that should be auditable: if a regulator asks "who pulled a compliance report last quarter?", you need this trail.

The query needs a handler, and the handler is the report the backend already builds. `streamrune-core` ships the service interface `org.streamrune.core.audit.ComplianceReportQuery` (the one the record's name must not clash with), and the framework's auto-configuration provides a bean of it that reads `audit_log`: `generate(from, to)` returns a `ComplianceReport` with the number of commands and queries in the range, the number of failures, and the counts by type and by user. Register it on the caching bus next to the product list. Replace the `cachingQueryBus` bean of `StreamRuneConfig` with:

```java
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
```

Add the import of the record, `org.streamrune.ecommerce.queries.query.ComplianceReportQuery`, to the class; the service interface stays fully qualified, for the clash described above. The endpoint of Step 5 builds the query from `from` and `to` and dispatches it on the `queryBus` bean, the `AuditingQueryBus` of Step 4, so the dispatch is recorded: asking for a report writes a row to `audit_log` with a `null` `commandId`, `aggregateType` and `aggregateId` — the endpoint of Step 5 shows the `commandId` and the `aggregateId` as empty strings — and an `eventCount` of 0. The Quarkus and Micronaut apps register the same handler in a `ComplianceReportHandler` class that runs when the application starts, on the `SimpleQueryBus` their integrations provide, and dispatch on the `QueryBus` the integration builds; its `AuditingQueryBus` sees the request's caller the same way.

### Step 7 — Verify

Start the application:

```bash
./gradlew :spring-app:bootRun
```

**Dispatch a few commands:**

```bash
# The start of the range the report below covers
FROM=$(date -u +%Y-%m-%dT%H:%M:%SZ)

# Place an order
curl -X POST http://localhost:8080/api/orders \
  -H 'Content-Type: application/json' \
  -H 'X-User-Id: customer-1' \
  -H 'X-User-Role: CUSTOMER' \
  -d '{
    "orderId": "order-audit-1",
    "customerId": "customer-1",
    "lines": [{"productId": "p-1", "quantity": 2}]
  }'

# Attempt to ship as CUSTOMER (will fail authorization)
curl -v -X POST http://localhost:8080/api/orders/order-audit-1/ship \
  -H 'X-User-Id: customer-1' \
  -H 'X-User-Role: CUSTOMER'

# Wait for the order read model: the access rule of Chapter 9 refuses the order's own
# customer until the order's row exists, up to about six seconds after the order was placed
for i in $(seq 30); do
  curl -sf -o /dev/null http://localhost:8080/api/orders/order-audit-1 \
    -H 'X-User-Id: customer-1' -H 'X-User-Role: CUSTOMER' && break
  sleep 1
done

# Cancel it
curl -X POST http://localhost:8080/api/orders/order-audit-1/cancel \
  -H 'Content-Type: application/json' \
  -H 'X-User-Id: customer-1' \
  -H 'X-User-Role: CUSTOMER' \
  -d '{"reason": "changed my mind"}'
```

**Query the audit log:**

```bash
curl -s http://localhost:8080/api/audit/commands \
  -H 'X-User-Id: admin-1' -H 'X-User-Role: ADMIN' | jq .
```

You should see the three rows of these calls among the newest, newest first, together with the commands the order's saga and process managers dispatched for it (they have no `userId`), and below them the older rows: the `GDPR_FORGET` rows that `ForgetSubjectService` wrote in Chapters 7 and 9. The refused ship attempt is one of them: the audit interceptor runs before the authorization interceptor, so the refusal is recorded as a `FAILURE` with the caller's id:

```json
[
  {
    "id": 131,
    "commandId": "...",
    "commandType": "CancelOrder",
    "aggregateId": "order-audit-1",
    "userId": "customer-1",
    "occurredAt": "2026-04-25T...",
    "outcome": "SUCCESS",
    "eventCount": 1
  },
  {
    "id": 124,
    "commandId": "...",
    "commandType": "ShipOrder",
    "aggregateId": "order-audit-1",
    "userId": "customer-1",
    "occurredAt": "2026-04-25T...",
    "outcome": "FAILURE",
    "eventCount": 0
  },
  {
    "id": 120,
    "commandId": "...",
    "commandType": "PlaceOrder",
    "aggregateId": "order-audit-1",
    "userId": "customer-1",
    "occurredAt": "2026-04-25T...",
    "outcome": "SUCCESS",
    "eventCount": 1
  }
]
```

The order of the keys inside an entry is not significant; your answer may print them in another order. Without the wait, the cancel is refused by the access rule in the controller (`403 Only an ADMIN or the customer themself may do this`) before it reaches the bus, and no `CancelOrder` row is written: send it again once the order reads back.

**Ask for the compliance report:**

```bash
curl -s "http://localhost:8080/api/audit/compliance-report?from=$FROM&to=$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
  -H 'X-User-Id: admin-1' -H 'X-User-Role: ADMIN' | jq .
```

```json
{
  "from": "2026-04-25T09:30:07Z",
  "to": "2026-04-25T09:30:19Z",
  "totalCommands": 9,
  "totalQueries": 0,
  "totalFailures": 1,
  "commandCountsByType": {
    "PlaceOrder": 1,
    "ShipOrder": 1,
    "CancelOrder": 1,
    "ReserveStock": 1,
    "InitiatePayment": 1,
    "CapturePayment": 1,
    "ConfirmOrder": 1,
    "CancelPayment": 1,
    "ReleaseStock": 1
  },
  "queryCountsByType": {},
  "activityByUser": {
    "customer-1": 3
  }
}
```

The order of the keys, and of the entries inside the three maps, is not significant.

`from` and `to` are ISO-8601 instants and both are required; a missing or unreadable one, or a `from` after the `to`, answers `400`, and anyone but an `ADMIN` gets `403`. The report counts what the audit trail holds in that range: `totalCommands` is 9, not 3: it also counts the six commands the order's saga and the process managers dispatched for the order (`ReserveStock`, `InitiatePayment`, `CapturePayment`, `ConfirmOrder`, `CancelPayment`, `ReleaseStock`), and `activityByUser` counts only the rows that carry an identity, the three of `customer-1`. The refused `ShipOrder` is the one failure. `ComplianceReportQuery` is `@Auditable`, so the request for the report is a row of the trail. Ask for the log again and it is the newest one, an entry of `ComplianceReportQuery` for `admin-1` with an empty `commandId` and `aggregateId` and an `eventCount` of 0; run the report command again (its `to` is the new current time) and it counts the first request under `queryCountsByType`.

The older `GDPR_FORGET` rows come in groups: a forget writes one row for the key deletion (its `commandId` starts with `gdpr-`, its `aggregateId` is the subject's hash, not the customer id) and one row for each purger it runs, all within the same moment. Which row is which shows in `error_message`, which this endpoint leaves out: the purger rows read `purged read model '<name>'` in the table query below.

Each entry records the command type, the aggregate it targeted, the caller's identity, and the number of events produced. A `PlaceOrder` that creates one `OrderPlaced` event shows `eventCount: 1`. The row of a failed command also holds the exception message in `error_message`, which this endpoint leaves out. Read it from the table:

```bash
docker compose exec postgres psql -U postgres -d streamrune_ecommerce \
  -c "SELECT command_type, user_id, outcome, error_message FROM audit_log WHERE aggregate_id = 'order-audit-1' ORDER BY id"
```

The refused attempt reads `ShipOrder | customer-1 | FAILURE | Required role: ADMIN`. The `error_message` is the exception's message in stored form: each run of line breaks or other control characters becomes one space, and anything past 2048 characters is cut off. This matters because an exception message can echo client input, such as a reused idempotency key. Stored as thrown, a line break in that input could forge a row for anyone reading the table, and a NUL would make the insert fail. The exception your controller receives is not changed.

**What the log does not hold.** The audit interceptor sits in the command bus, so it records what reaches the bus. A `@RequireRole` refusal does, as the `FAILURE` row above shows. A refusal by the access rule of Chapter 9 does not: `OwnerOrAdminAccess` is asked in the controller, as the first line of the handler, and a caller it refuses never dispatches a command. A refused `POST /api/customers/{id}/forget` or `PUT /api/products/{id}/price` answers `403` and leaves no row here. A deployment that must record refused attempts on those routes logs them where they are refused, at the HTTP edge.

The `userId` in each entry is simply what `X-User-Id` said, because the demo runs in the trusted-gateway mode (Chapter 9) with your `curl` standing in for the gateway. An audit trail is only as trustworthy as its identity source: in production that is an authenticated principal, or a gateway that authenticates the caller and sets the header itself. The role you sent in `X-User-Role` is not part of the audit entry; it does travel into each produced event's metadata as the `role` baggage entry, exactly as unverified as the header it came from. (The framework copies that header into the baggage only in the trusted-gateway mode, where a real gateway would set it; in any other mode the entry is absent.)

---

## What We Learned

- **`@Auditable`** is a `@Retention(RUNTIME)` annotation from `streamrune-core` that you place on query classes to opt them into audit recording. Command auditing is unconditional — every command is recorded regardless of whether the command class carries any annotation.

- **`AuditStore`** is a single-method interface from `streamrune-core`: `void save(AuditEntry entry)`. It is an append-only write-only sink. The runtime provides `PostgresAuditStore` as the production implementation.

- **`AuditEntry`** is an immutable record with ten components: `commandId` (nullable — `null` for query-origin entries), `commandType` (the command's name, the one the command bus gives it: `PlaceOrder`, by default the simple name of the command's class, the name the command inbox and the dead-letter queue store too; Chapter 14, Step 3c, shows how to keep it when the class is renamed), `aggregateType` (nullable — `null` for query-origin entries and for the GDPR subject entries, whose `aggregateId` is a subject hash), `aggregateId`, `userId` (nullable for anonymous requests), `occurredAt`, `outcome` (`SUCCESS`, `FAILURE`, or `VETOED` for a command an interceptor's `before()` declined to run), `errorMessage` (nullable; the exception message of a failure, or the name of the vetoing interceptor), `eventCount` (always 0 for failures and queries), and `correlationId` (nullable — the bound `StreamRuneContext` correlation token, or `null` when no request context was bound). Both command and query audit entries are stored in this same shape.

- **`AuditCommandInterceptor`** is a `CommandInterceptor` that intercepts every command execution. It captures the caller's user ID and the bound `CorrelationId` in `before()` on a per-thread stack, records both on the entry, writes a `SUCCESS` (or `VETOED`) entry in `after()`, and writes a `FAILURE` entry in `onError()`, storing the exception message through `LogSanitizer.sanitizeFreeText`. Interceptor position in the chain determines which failures are recorded: in front of authorization and validation, as here, it records the commands they refuse.

- **`AuditingQueryBus`** is a `QueryBus` decorator. It wraps any existing bus and adds selective auditing: only queries annotated with `@Auditable` are recorded. The annotation check uses a `ConcurrentHashMap` cache so reflection is invoked at most once per query type. The real demo wraps `CachingQueryBus` inside `AuditingQueryBus` (`AuditingQueryBus → CachingQueryBus → SimpleQueryBus`), meaning every `@Auditable` dispatch is logged — including cache hits. The wrapping itself replaces only the outer `queryBus` bean; the `cachingQueryBus` bean keeps its registrations.

- **`ComplianceReportQuery`** is a `Query<ComplianceReport>` record that carries `@Auditable`. Implementing `Query<R>` makes it dispatchable, and annotating it with `@Auditable` is all the bus needs to record the dispatch. The demo registers a handler for it, the backend's `org.streamrune.core.audit.ComplianceReportQuery` service asked for the query's range, and `GET /api/audit/compliance-report` dispatches it on the `AuditingQueryBus` for an `ADMIN`, so a request for the report leaves a row in the trail it reports on. (Note: fully qualify the result type — `streamrune-core` has an unrelated `ComplianceReportQuery` interface in the same `org.streamrune.core.audit` package that a wildcard import would clash with.)

### Bonus: `AuditProjection` — event-level audit log

In addition to the command audit interceptor, the demo ships an `AuditProjection` that builds an in-memory event audit trail. Unlike `AuditCommandInterceptor`, which records at the command dispatch layer, `AuditProjection` subscribes to the event store and records every `EventEnvelope` it processes via `MultiProjectionRunner`, keeping the newest 10,000. Create its entry, `projections/src/main/java/org/streamrune/ecommerce/projections/AuditEntry.java`:

```java
package org.streamrune.ecommerce.projections;

import java.time.Instant;

public record AuditEntry(
    String eventId,
    String aggregateType,
    String aggregateId,
    String userId,
    String commandId,
    String correlationId,
    String eventType,
    Object eventData,
    Instant timestamp) {}
```

and the projection, `projections/src/main/java/org/streamrune/ecommerce/projections/AuditProjection.java`:

```java
package org.streamrune.ecommerce.projections;

import java.util.LinkedHashMap;
import java.util.List;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.projection.Projection;
import org.streamrune.core.projection.ProjectionDeliveryMode;

// AT_LEAST_ONCE_IDEMPOTENT, declared: this projection keeps its read model in memory, so its writes
// can never share the runner's checkpoint transaction, and the runner hands it no
// transaction-scoped repository. A batch can be delivered twice WITHOUT a crash — a checkpoint
// commit that fails after process() returned (a lost connection, a failed COMMIT) is retried from
// the unchanged checkpoint, and a dead-letter replay re-applies a range — so the projection must
// be idempotent itself: entries are keyed by eventId and a redelivered event is ignored. (The
// in-memory model also does not survive a restart; it is a demo of the mode, not of durability.)
//
// It keeps the newest CAPACITY events and drops the oldest, so its memory stays the same however
// long the backend that leads it runs: a model that kept every event would hold the whole event log
// on that backend's heap. A redelivered batch is one of the newest, so the ids it carries are among
// the kept ones; an event delivered again after it was dropped would be recorded again, as the
// newest.
@org.streamrune.core.ProjectionConfig(
    name = "audit",
    deliveryMode = ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT)
public class AuditProjection implements Projection {

  /** How many events the projection keeps unless it is told otherwise. */
  public static final int CAPACITY = 10_000;

  private final int capacity;

  /** The kept entries by event id, the oldest first. */
  private final LinkedHashMap<String, AuditEntry> entries = new LinkedHashMap<>();

  public AuditProjection() {
    this(CAPACITY);
  }

  /** A projection that keeps the newest {@code capacity} events. */
  AuditProjection(int capacity) {
    if (capacity < 1) {
      throw new IllegalArgumentException("capacity must be positive, got " + capacity);
    }
    this.capacity = capacity;
  }

  @Override
  public synchronized void process(List<EventEnvelope> events) {
    for (var envelope : events) {
      var meta = envelope.metadata();
      String eventId = meta.eventId().value();
      if (entries.containsKey(eventId)) {
        continue; // redelivered: already recorded
      }
      entries.put(
          eventId,
          new AuditEntry(
              eventId,
              envelope.aggregateType().value(),
              envelope.aggregateId().value(),
              meta.userId() != null ? meta.userId().value() : null,
              meta.commandId().value(),
              meta.correlationId().value(),
              envelope.eventType().value(),
              envelope.event(),
              meta.timestamp()));
      if (entries.size() > capacity) {
        entries.pollFirstEntry();
      }
    }
  }

  public synchronized List<AuditEntry> listByAggregateType(String aggregateType) {
    return entries.values().stream().filter(e -> aggregateType.equals(e.aggregateType())).toList();
  }
}
```

Each entry is an `AuditEntry` record capturing `eventId`, `aggregateType` and `aggregateId` (the envelope's typed parts — the projection never parses the stream id), `userId`, `commandId`, `correlationId`, `eventType`, the raw event object, and the event `timestamp`. For an event a saga caused, the `correlationId` is the saga's `streamrune:saga:<sagaType>:<sagaId>`; for an event a request caused, it is whatever the request carried. Note that this is a **demo-local** `AuditEntry` in package `org.streamrune.ecommerce.projections` — a different type from the framework's `org.streamrune.core.audit.AuditEntry` used by the command interceptor earlier in this chapter. Same name, different package and shape; do not conflate the two. Entries are stored in a `LinkedHashMap` keyed by event id, in the order they were recorded, and `process` and `listByAggregateType` are `synchronized`: the runner's thread writes while a reader lists. The map keeps the newest `CAPACITY` (10,000) events and drops the oldest, so the projection's memory stays the same however long the backend that leads it runs. A model that kept every event would hold the whole event log on that backend's heap, growing with every command for as long as the process lives.

`AuditProjection` declares `@ProjectionConfig(name = "audit", deliveryMode = AT_LEAST_ONCE_IDEMPOTENT)` (the delivery modes are introduced in Chapter 5). It keeps its entries in memory, so they can never share the runner's checkpoint transaction, and the runner hands it no repository at all. A batch can be delivered twice even without a crash — a checkpoint commit that fails after `process` returned (a lost connection, a failed `COMMIT`) is retried from the unchanged checkpoint, and a dead-letter replay re-applies a range — so the projection dedups by `eventId`: an event whose id is already in the map is skipped. A redelivered batch is among the newest events, so its ids are still kept; an event delivered again after the map dropped it would be recorded again, as the newest. Appending blindly would break the guarantee the projection declares.

The projection exposes a `listByAggregateType(String aggregateType)` method that filters entries by aggregate type. If you want to expose this through a REST endpoint, inject `AuditProjection` into a controller and call `listByAggregateType("order")`. Note that `AuditProjection` is not currently registered in the Spring app's `MultiProjectionRunner` (the Quarkus and Micronaut apps discover it through its annotation) — it is provided as an extension point for an audit read model. To activate it in the Spring app, declare an `AuditProjection` bean and register it beside the other four projections, with its own mode and its own checkpoint target: `.register(ProjectionName.of("audit"), auditProjection, ProjectionErrorStrategy.HALT, ProjectionDeliveryMode.AT_LEAST_ONCE_IDEMPOTENT, subscriptionCheckpoint)`, where `subscriptionCheckpoint` is the `CheckpointTarget` bean `streamRuneSubscriptionCheckpoint` the integration registers (or `offsetStore.subscriptionCheckpoint()`). It writes outside the read-model store, so its checkpoint lives in the event store's `subscription_checkpoint`, not in `readmodel_checkpoint` with the read models (Chapter 5). It may share the runner with the four `TRANSACTIONAL_LOCAL` read models.

---

## Next Up

Time for the most complex feature: the Payment aggregate and saga orchestration.
