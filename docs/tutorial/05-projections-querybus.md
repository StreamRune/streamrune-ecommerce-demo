# Chapter 5 — Projections & QueryBus

> **What you'll learn:**
> - What CQRS means in practice and why separate read and write models pay off
> - How `BaseProjection` subscribes to the event stream and builds a denormalized view
> - How `ProjectionRepository` persists those views in PostgreSQL with upsert semantics
> - How to dispatch read queries through a `QueryBus` and implement a `QueryHandler`
> - How `CachingQueryBus` transparently caches responses using `@Cacheable` and `CacheInvalidator`

---

## What We're Building and Why

After four chapters the write side is solid: commands flow through a `CommandBus` to a `Decider`, events are persisted in the event store, and upcast events survive schema evolution. But the query controller we created in chapter 2 still returns an empty list, because it reads nothing yet. Without a read model, every `GET /api/products` would have to go to the event store and rebuild each product's state from its events. That is fine for a single aggregate, but it is the wrong pattern for queries that need to filter, sort, or join across many aggregates.

The solution is **CQRS — Command Query Responsibility Segregation**. The write side owns the canonical source of truth: the event stream. The read side maintains one or more *projections* — denormalized, query-optimized views built by subscribing to those same events. When a `ProductCreated` event lands in the event store, the projection updates a `products` table. When the query controller receives `GET /api/products`, it reads from that table, not from the event stream.

The benefits are tangible:

- **Performance.** A read model is pre-computed. No stream replay on every HTTP request.
- **Flexibility.** You can have many projections — one for listing, one for search, one for admin — all built from the same events without changing the Decider.
- **Resilience.** The read side can be rebuilt from scratch by replaying the event history. No data is ever lost.

The **QueryBus** is to the read side what the `CommandBus` is to the write side: a routing mechanism. It decouples the controller from the projection implementation, and it is the right place to insert cross-cutting concerns like caching and auditing. We add caching in this chapter; auditing comes in chapter 10.

---

## CQRS Architecture

```mermaid
graph TB
    subgraph "Write Side"
        CMD[Command] --> CB[CommandBus]
        CB --> DEC[Decider]
        DEC --> ES[(EventStore)]
    end
    subgraph "Read Side"
        ES -.->|subscribes| PROJ[Projection]
        PROJ --> DB[(Read Model DB)]
        Q[Query] --> QB[QueryBus]
        QB --> QH[QueryHandler]
        QH --> DB
        QH --> RESP[Response]
    end
```

The dotted arrow is the key: the projection subscribes to the event store and reacts every time new events arrive. The write and read sides are fully independent — changing the Decider does not break the query controller, and adding a new projection does not touch the domain layer.

---

## Step by Step

### Step 1 — Create the `ProductView` DTO

`ProductView` is the data that leaves the read side: a flat record containing everything the UI needs to display a product. It lives in the `queries` module because it is part of the query contract, not the domain model.

Create `queries/src/main/java/org/streamrune/ecommerce/queries/dto/ProductView.java`:

```java
package org.streamrune.ecommerce.queries.dto;

import java.time.Instant;
import org.streamrune.ecommerce.domain.common.Money;
import org.streamrune.ecommerce.domain.product.ProductStatus;

public record ProductView(
    String productId,
    String name,
    String description,
    String category,
    Money price,
    ProductStatus status,
    Instant createdAt,
    Instant updatedAt) {}
```

Note that `status` is denormalized here: the projection copies it from the product's events, so the controller never needs to recompute it. The view holds no stock: the units a product holds are the inventory's, which chapter 11 introduces, and chapter 13 adds them to this view.

### Step 2 — Create the `ListProducts` query

A query is a plain record — an immutable description of what data the caller wants.

Create `queries/src/main/java/org/streamrune/ecommerce/queries/query/ListProducts.java`:

```java
package org.streamrune.ecommerce.queries.query;

import org.streamrune.core.Cacheable;
import org.streamrune.ecommerce.domain.product.ProductEvent;

@Cacheable(
    ttlSeconds = 60,
    scope = Cacheable.Scope.GLOBAL,
    invalidateOn = {
      ProductEvent.ProductCreated.class,
      ProductEvent.PriceUpdated.class,
      ProductEvent.ProductDiscontinued.class
    })
public record ListProducts()
    implements org.streamrune.core.Query<
        java.util.List<org.streamrune.ecommerce.queries.dto.ProductView>> {}
```

The record implements the framework's `Query<R>` marker, where `R` is the result type the query resolves to — here `List<ProductView>`. This is what makes the `QueryBus` type-safe: `register(ListProducts.class, ...)` binds the handler's return type to `List<ProductView>` at compile time, and `dispatch(new ListProducts())` returns `List<ProductView>` with no cast at the call site. (`ListProducts` carries no fields, so it uses the fully-qualified type names inline rather than adding imports.)

The `@Cacheable` annotation is picked up automatically by `CachingQueryBus`. It says: cache the result of `ListProducts` for 60 seconds, once for every caller (`Scope.GLOBAL`), and invalidate the cache whenever any of those three event types is written to the store. You do not need to write any cache management code — the bus handles it. The scope matters because the storefront lists products to guests: under the default `Scope.USER` the bus keys an entry by the caller's user id, and a request without one bypasses the cache (the bus logs a `WARN` the first time). The product list is the same for everybody, so one shared entry is right.

### Step 3 — Create `ProductProjection`

`ProductProjection` extends `BaseProjection`, which wires it to a `ProjectionRepository` and gives it the `save`, `findById` and `delete` helpers. All you implement is `process(List<EventEnvelope>)` — the method called by the runtime each time a batch of new events arrives. Inside `process`, read and write only through these helpers: when the runner commits a batch and its checkpoint in one transaction, the helpers work inside that transaction, while the inherited `repository` field is the plain repository outside it. Use the field for the query methods a projection offers its read side, like `listAll()` below.

Create `projections/src/main/java/org/streamrune/ecommerce/projections/ProductProjection.java`:

```java
package org.streamrune.ecommerce.projections;

import java.util.List;
import org.streamrune.core.EventEnvelope;
import org.streamrune.core.projection.BaseProjection;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.ecommerce.domain.product.*;
import org.streamrune.ecommerce.queries.dto.ProductView;

@org.streamrune.core.ProjectionConfig(
    name = "products",
    deliveryMode = ProjectionDeliveryMode.TRANSACTIONAL_LOCAL)
public class ProductProjection extends BaseProjection {

  public ProductProjection(ProjectionRepository repository) {
    super(repository, "products");
  }

  @Override
  public void process(List<EventEnvelope> events) {
    for (var envelope : events) {
      if (envelope.event() instanceof ProductEvent evt) {
        switch (evt) {
          case ProductEvent.ProductCreated e ->
              save(
                  e.productId(),
                  new ProductView(
                      e.productId(),
                      e.name(),
                      e.description(),
                      e.category(),
                      e.price(),
                      ProductStatus.AVAILABLE,
                      envelope.metadata().timestamp(),
                      envelope.metadata().timestamp()));
          case ProductEvent.PriceUpdated e ->
              findById(e.productId(), ProductView.class)
                  .ifPresent(
                      existing ->
                          save(
                              e.productId(),
                              new ProductView(
                                  existing.productId(),
                                  existing.name(),
                                  existing.description(),
                                  existing.category(),
                                  e.newPrice(),
                                  existing.status(),
                                  existing.createdAt(),
                                  envelope.metadata().timestamp())));
          case ProductEvent.ProductDiscontinued e ->
              findById(e.productId(), ProductView.class)
                  .ifPresent(
                      existing ->
                          save(
                              e.productId(),
                              new ProductView(
                                  existing.productId(),
                                  existing.name(),
                                  existing.description(),
                                  existing.category(),
                                  existing.price(),
                                  ProductStatus.DISCONTINUED,
                                  existing.createdAt(),
                                  envelope.metadata().timestamp())));
        }
      }
    }
  }

  public ProductView get(String productId) {
    return findById(productId, ProductView.class).orElse(null);
  }

  public List<ProductView> listAll() {
    return repository.findAll(projectionName(), ProductView.class);
  }
}
```

A few things to notice:

- `ProductCreated` constructs the view from scratch, using `envelope.metadata().timestamp()` for both `createdAt` and `updatedAt`.
- `PriceUpdated` and `ProductDiscontinued` use `findById` to load the existing view and replace only the fields that changed. The `ifPresent` guard is intentional: if somehow an event arrives for an unknown product, the projection ignores it rather than crashing.
- The name `"products"` is passed to `super(repository, "products")`, and `projectionName()` returns it. All projections in this demo use explicit lowercase-plural names: `JdbcProjectionRepository` stores each name in a table of its own (`products_view`) and accepts only lower-case snake_case names (`[a-z_][a-z0-9_]{0,57}`). (`BaseProjection` has no default: every projection passes its name, and the name stays when the class is renamed or moved, because the read-model table is named by it.)
- `@ProjectionConfig(name = "products", deliveryMode = TRANSACTIONAL_LOCAL)` is read by the framework's annotation-driven auto-discovery (the Quarkus and Micronaut apps discover their projections this way, through small `Discoverable*` subclasses that carry the same annotation). The Spring app registers projections explicitly and sets `streamrune.projections.auto-discovery.enabled: false` in `application.yml`, so here only the `deliveryMode` matters, as documentation of what this projection promises — the same value is passed to `register(...)` when you wire the runner at the end of this chapter (see [Delivery modes — what you are promising](#delivery-modes--what-you-are-promising)).

### Step 4 — Register the beans

Open `spring-app/src/main/java/org/streamrune/ecommerce/spring/config/StreamRuneConfig.java`. This chapter adds the read side's beans: the `ProductProjection` in this step, the query bus and the offset store in Step 5, and the projection runner in Step 7, which ends with the whole class. The new types come from `org.streamrune.core.projection`, `org.streamrune.core.subscription`, `org.streamrune.postgres` and `org.streamrune.runtime` (the last two imported whole), from Spring's `org.springframework.beans.factory.annotation.Qualifier` and `javax.sql.DataSource`, and from the `projections` and `queries` modules.

First, where the read models live: the **read-model store**. You do not declare it. With a `DataSource` in the context, the framework's Spring integration registers the default read-model store, a `PostgresReadModelStore` named `postgres` (bean name `streamRuneDefaultReadModelStore`), on the application's database. It bundles three things:

- a `JdbcProjectionRepository`, which keeps each read model in a table of its own (`products_view` for the projection `"products"`);
- the **checkpoints** of the projections that write there — how far into the event stream each one has read — in the table `readmodel_checkpoint`, beside the read models;
- the **processor** that commits a batch, which is that same repository: it runs a batch's read-model writes and its checkpoint in one transaction, so a read model can never be ahead of or behind its checkpoint.

The store creates `readmodel_checkpoint` itself when it is created at startup: it applies the framework's read-model Flyway series (`classpath:db/readmodel-migration`, recorded in the history table `flyway_schema_history_readmodel`), switched by `streamrune.read-model.schema.auto-initialize`, which follows `streamrune.event-store.schema.auto-initialize` when unset. Its repository is also the injectable `ProjectionRepository` bean, so every projection and query handler that takes a `ProjectionRepository` reads and writes the store. The runner you wire at the end of this chapter registers each projection on this store, and startup verifies that each `TRANSACTIONAL_LOCAL` projection writes to exactly the store's repository. Bean proxies are fine — the check compares what the repository writes to, not the Java reference.

Then the `ProductProjection` bean, injecting the repository:

```java
@Bean
public ProductProjection productProjection(ProjectionRepository repo) {
  return new ProductProjection(repo);
}
```

The `ProjectionRepository` is shared across all projections; each projection writes to a table of its own, named after its projection name (`products_view` for `"products"`), so there is no collision.

### Step 5 — Wire the QueryBus and register the handler

The `QueryBus` the controllers inject is a `cachingQueryBus` bean that holds the handler registrations and honours `@Cacheable`. It is the application's only `QueryBus` until Chapter 10 wraps it in an `AuditingQueryBus`, the bean `queryBus`.

Add to `StreamRuneConfig`:

```java
@Bean
public CachingQueryBus cachingQueryBus(ProductProjection productProjection) {
  var simpleQueryBus = new SimpleQueryBus();
  var cachingBus = CachingQueryBus.builder().delegate(simpleQueryBus).build();
  cachingBus.register(ListProducts.class, (ListProducts q) -> productProjection.listAll());
  return cachingBus;
}
```

A few things to notice:

- The handler is registered on `cachingQueryBus`, the bus Chapter 10 wraps. Its registrations survive that change intact — no re-registration needed.
- `cachingBus.register(...)` delegates down to `SimpleQueryBus`, so dispatched queries flow `QueryBus → CachingQueryBus → SimpleQueryBus → handler`.
- `CachingQueryBus` inspects the `@Cacheable` annotation on the query class at dispatch time using a memoized annotation lookup — zero reflection on the hot path after the first call.
- `cachingBus.cacheInvalidator()` returns a `CacheInvalidator` bean that gets wired into `MultiProjectionRunner` (Step 7 below) so the cache is flushed on every relevant event.

> **One `CachingQueryBus` bean.** Several beans take the `CachingQueryBus` by its type — the `CacheInvalidator` below, the forget service of Chapter 7 — so the application declares exactly one bean of that type. A second bean method that returned the same object as a `QueryBus` would be a second bean of type `CachingQueryBus` to Spring, and the context would not start: `expected single matching bean but found 2`. Chapter 10's `queryBus` is an `AuditingQueryBus` around it, a bean of another type.

Also add a dedicated `CacheInvalidator` bean immediately after the `cachingQueryBus` bean — `MultiProjectionRunner` will inject it by type:

```java
@Bean
public CacheInvalidator cacheInvalidator(CachingQueryBus cachingBus) {
  return cachingBus.cacheInvalidator();
}
```

And add the `OffsetStore` bean, the event store's own checkpoints:

```java
@Bean
public OffsetStore offsetStore(DataSource ds) {
  return new PostgresOffsetStore(ds);
}
```

`PostgresOffsetStore` writes a row per subscription name in the `subscription_checkpoint` table, which the framework's event-store baseline created alongside `event_stream` on the application's first start (Chapter 1, Step 8). An event subscription keeps its read position there, so a restart resumes from where it left off: the saga and the process managers of later chapters use it, and so does a projection that writes outside the read-model store (an `AT_LEAST_ONCE_IDEMPOTENT` one, see [Delivery modes](#delivery-modes--what-you-are-promising) below). The read models of this chapter do not: their checkpoints live beside them, in the read-model store's `readmodel_checkpoint`, because a checkpoint commits in one transaction with the rows it covers only when both are in the same database.

**Two checkpoint tables, then.** `readmodel_checkpoint` holds the checkpoints of the projections that commit with their read models; `subscription_checkpoint` holds every other position. A runner reads each registration's checkpoint from the same table its processor writes: never give the runner of a `JdbcProjectionRepository` the `PostgresOffsetStore` as its offset store — it would read a checkpoint the processor never advances, re-read the batches already committed, and halt the projection with a `ProjectionCheckpointDivergedException`.

### Step 6 — Update `ProductQueryController`

Replace the stub controller from chapter 2 with the real implementation. It dispatches the `ListProducts` query through the `QueryBus` and keeps the by-id read direct against the projection (no caching benefit for single-item lookups):

```java
package org.streamrune.ecommerce.spring.controller;

import java.util.List;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.streamrune.core.QueryBus;
import org.streamrune.ecommerce.projections.ProductProjection;
import org.streamrune.ecommerce.queries.dto.ProductView;
import org.streamrune.ecommerce.queries.query.ListProducts;

@RestController
@RequestMapping("/api/products")
public class ProductQueryController {

  private final ProductProjection productProjection;
  private final QueryBus queryBus;

  public ProductQueryController(ProductProjection productProjection, QueryBus queryBus) {
    this.productProjection = productProjection;
    this.queryBus = queryBus;
  }

  @GetMapping("/{id}")
  public ResponseEntity<ProductView> getProduct(@PathVariable String id) {
    ProductView product = productProjection.get(id);
    return product != null ? ResponseEntity.ok(product) : ResponseEntity.notFound().build();
  }

  @GetMapping
  public List<ProductView> listProducts() {
    return queryBus.dispatch(new ListProducts());
  }
}
```

`queryBus.dispatch(new ListProducts())` returns the cached list when the cache is warm and a `ProductCreated` / `PriceUpdated` / `ProductDiscontinued` event has not invalidated it; otherwise it routes to the registered handler, which calls `productProjection.listAll()`.

### Step 7 — Run the projection: `MultiProjectionRunner`

Rather than creating a separate `ContinuousProjectionRunner` bean for each projection, the demo uses a single `MultiProjectionRunner` that manages all projections as a group.

**At this point in the tutorial only `ProductProjection` exists.** Wire the runner with just that projection now. You will expand it in later chapters as new projections are created — `CustomerProjection` (Ch06), `OrderProjection` (Ch08), `InventoryProjection` (Ch13).

Add the runner to `StreamRuneConfig`:

```java
@Bean(destroyMethod = "close")
public MultiProjectionRunner projectionRunner(
    EventStore eventStore,
    @Qualifier("streamRuneDefaultReadModelStore") ReadModelStore readModelStore,
    StreamRuneProperties properties,
    AppendSignal appendSignal,
    ProductProjection productProjection,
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
          .build();
  runner.start();
  return runner;
}
```

`appendSignal(appendSignal)` tells each projection when to read. `AppendSignal` (`org.streamrune.core.subscription`) is a bean of the framework. On PostgreSQL the event store sends a `NOTIFY` when it stores an event, and the bean listens for it on one connection of its own. Each projection waits on the bean and reads the event store when an event is appended.

`projectionPolling(properties)` says how long a projection waits before it reads the event store anyway. Add the helper next to the bean (it uses `org.streamrune.core.subscription.SubscriptionConfig` and `org.streamrune.spring.StreamRuneProperties`):

```java
private static SubscriptionConfig projectionPolling(StreamRuneProperties properties) {
  return new SubscriptionConfig(true, properties.pollingInterval(), properties.pollingJitter());
}
```

`StreamRuneProperties` is the framework's bean for the `streamrune.*` block of `application.yml`. Its `streamrune.polling-interval` and `streamrune.polling-jitter` default to five seconds and one second, so a projection reads at the latest after about six seconds. With the append signal a read model is usually up to date a fraction of a second after a command. PostgreSQL does not guarantee that a notification arrives, for example when the connection breaks, and then the interval applies. So "wait for the projection" in this tutorial means a moment, and at worst these six seconds. Where the framework builds the runner (the Quarkus and Micronaut apps), it reads the two properties and passes the signal itself. Here you build the runner, so you hand them over. The demo's integration tests set `streamrune.polling-interval=500ms` to keep their waits short.

Each registration names the pair it reads its checkpoint from and commits through: `readModelStore.checkpointTarget()` is the store's `readmodel_checkpoint` together with its `JdbcProjectionRepository` as the processor. That five-argument `register(...)` also takes the error strategy: `ProjectionErrorStrategy.HALT` stops the projection on a batch that keeps failing (Chapter 14 introduces the others). The shorter `register(...)` forms take no target and read and commit through a runner-wide `offsetStore(...)` + `atomicProcessor(...)` pair, which this runner does not set: every registration names its own. `@Qualifier("streamRuneDefaultReadModelStore")` asks for the store by its bean name. The store itself is named `postgres` (`ReadModelStore.name()`, the name a projection's health block reports), but the Spring integration registers the default store as a bean called `streamRuneDefaultReadModelStore`, and the qualifier matches the bean name, not the store name. The bean is a `@Fallback`, so with this single store an unqualified `ReadModelStore` parameter would resolve too; the demo names it anyway, so that the choice stays explicit and the runner keeps this store if a second one is ever added.

Each projection is wrapped in a `CacheAwareProjection` decorator that calls `invalidator.onEventsProcessed(batch)` after every successful batch, keeping the `CachingQueryBus` cache in sync with the read model. The `MultiProjectionRunner` assigns each projection its own virtual thread and its own checkpoint row in `readmodel_checkpoint`, so they advance independently and a slow projection does not block the others. Spring destroys the runner (calling `close()`) on application shutdown via `destroyMethod = "close"`: each internal thread is interrupted at once, which cuts its sleeps and reads short but never a batch being committed — that batch finishes and records its checkpoint first — and the runner waits up to 30 seconds per thread for it to exit.

#### Delivery modes — what you are promising

Every `register(...)` call names a `ProjectionDeliveryMode`, and there is no default: the right value depends on where the projection writes. The runner checks each declaration against its processor when it is built, before it reads an event, and refuses with an `IllegalArgumentException` that names the projection, the mode and the fix — for example when a `TRANSACTIONAL_LOCAL` projection writes to a repository other than the one of the store it is registered on.

| mode | what the framework guarantees | what the projection promises | typical write target |
|---|---|---|---|
| `TRANSACTIONAL_LOCAL` | the batch's read-model writes and the checkpoint are all-or-nothing; a redelivered or split-brain batch is rejected before any write | writes only through the handed repository during `process` | the read-model store's `JdbcProjectionRepository` (`<name>_view` tables, checkpoint in `readmodel_checkpoint`) |
| `AT_LEAST_ONCE_IDEMPOTENT` | the checkpoint advances only after `process` returned; a crash or a rejected checkpoint redelivers the batch from the last checkpoint; the projection is never handed a transaction-scoped repository | applying the same event twice yields the same read model | anything: another `DataSource`, JPA, Redis, memory — or the framework's own `JdbcProjectionRepository`, written autocommit through the projection's captured reference |
| `EXTERNAL_EFFECT` | as `TRANSACTIONAL_LOCAL`, for the outbox row | no external call in `process`; the receiver dedups by event id | an outbox row through the handed repository, relayed later by the application's relay |

**An at-least-once projection is never handed the checkpoint transaction** — the runner passes `null` to `process(batch, repository)`, so its writes go where it sends them. One that writes outside the read-model store is registered on the event store's subscription checkpoint instead of the store's pair — `offsetStore.subscriptionCheckpoint()`, which the integration also registers as the `CheckpointTarget` bean `streamRuneSubscriptionCheckpoint` — so its checkpoint lives in `subscription_checkpoint`. **No mode makes an external effect exactly-once** — an HTTP call, a Kafka produce or an e-mail inside `process` is at-least-once under every mode and belongs behind the outbox (Chapter 13). The four PostgreSQL read models in this demo are `TRANSACTIONAL_LOCAL`; the in-memory `AuditProjection` of Chapter 10 is `AT_LEAST_ONCE_IDEMPOTENT`.

The whole class at the end of this chapter:

<details>
<summary><code>StreamRuneConfig.java</code> at the end of Chapter 5</summary>

```java
package org.streamrune.ecommerce.spring.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import javax.sql.DataSource;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.streamrune.core.*;
import org.streamrune.core.projection.OffsetStore;
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.projection.ProjectionErrorStrategy;
import org.streamrune.core.projection.ProjectionRepository;
import org.streamrune.core.projection.ReadModelStore;
import org.streamrune.core.subscription.AppendSignal;
import org.streamrune.core.subscription.SubscriptionConfig;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.core.upcasting.EventUpcaster;
import org.streamrune.ecommerce.commands.product.ProductDecider;
import org.streamrune.ecommerce.commands.upcaster.ProductCreatedUpcaster;
import org.streamrune.ecommerce.domain.product.ProductCommand;
import org.streamrune.ecommerce.domain.product.ProductState;
import org.streamrune.ecommerce.projections.*;
import org.streamrune.ecommerce.queries.query.ListProducts;
import org.streamrune.postgres.*;
import org.streamrune.runtime.*;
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

  // Interceptors
  @Bean
  public BeanValidationInterceptor validationInterceptor() {
    var factory = jakarta.validation.Validation.buildDefaultValidatorFactory();
    return new BeanValidationInterceptor(factory.getValidator());
  }

  @Bean
  public VirtualThreadCommandBus commandBus(
      EventStore store,
      EventTypeRegistry eventTypeRegistry,
      BeanValidationInterceptor validation) {
    return VirtualThreadCommandBus.builder()
        .eventStore(store)
        .eventTypeRegistry(eventTypeRegistry)
        .interceptors(validation)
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
        .build();
  }

  // Projections
  @Bean
  public ProductProjection productProjection(ProjectionRepository repo) {
    return new ProductProjection(repo);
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
            .build();
    runner.start();
    return runner;
  }

  // Query Bus with caching
  @Bean
  public CachingQueryBus cachingQueryBus(ProductProjection productProjection) {
    var simpleQueryBus = new SimpleQueryBus();
    var cachingBus = CachingQueryBus.builder().delegate(simpleQueryBus).build();
    cachingBus.register(ListProducts.class, (ListProducts q) -> productProjection.listAll());
    return cachingBus;
  }

  @Bean
  public CacheInvalidator cacheInvalidator(CachingQueryBus cachingBus) {
    return cachingBus.cacheInvalidator();
  }
}
```

</details>

### Step 8 — Run and verify

Start PostgreSQL (if it is not already up), then run the application:

```bash
docker compose up -d postgres
./gradlew :spring-app:bootRun
```

Create two products. If your database still holds `p-1` from chapter 2, the first request answers `400 Product already exists: p-1` — the decider's creation guard — and that is fine: the product is in the event store, and the new projection reads the stream from its first event, so it lists `p-1` either way.

```bash
curl -X POST http://localhost:8080/api/products \
  -H 'Content-Type: application/json' \
  -d '{"productId":"p-1","name":"Widget","description":"A fine widget","category":"Gadgets","price":29.99}'

curl -X POST http://localhost:8080/api/products \
  -H 'Content-Type: application/json' \
  -d '{"productId":"p-2","name":"Gizmo","description":"A handy gizmo","category":"Gadgets","price":14.99}'
```

> **Heads up for chapter 9:** the product writes are open as written here. Chapter 9 makes them an `ADMIN`'s, and from then on the three writes of this chapter need `-H 'X-User-Id: admin-1' -H 'X-User-Role: ADMIN'` (see the note at the end of Chapter 2).

List them:

```bash
curl http://localhost:8080/api/products
```

You should receive a JSON array that holds both products (and any other product you created in earlier chapters, such as `p-valid` from chapter 3). Both are `"status":"AVAILABLE"`: a product is on sale until it is discontinued.

Fetch a single product:

```bash
curl http://localhost:8080/api/products/p-1
```

Now update the price and verify the projection reflects it:

```bash
curl -X PUT http://localhost:8080/api/products/p-1/price \
  -H 'Content-Type: application/json' \
  -d '{"price":34.99}'

curl http://localhost:8080/api/products/p-1
```

The `price.amount` field should now be `34.99` and `updatedAt` should be later than `createdAt`.

Finally, verify the read model was persisted in PostgreSQL:

```bash
docker compose exec postgres psql -U postgres -d streamrune_ecommerce \
  -c "SELECT id, data->>'name', data->>'status' FROM products_view;"
```

(The table is `products_view` — `JdbcProjectionRepository` derives the table name by appending `_view` to the projection name (`"products"`). The JSONB column is `data`; `->>` extracts a field as text.)

The projection's checkpoint sits beside it, in the read-model store's checkpoint table:

```bash
docker compose exec postgres psql -U postgres -d streamrune_ecommerce \
  -c "SELECT projection_name, last_offset FROM readmodel_checkpoint;"
```

One row, `products`, at the global offset of the last event the projection committed. The event store's `subscription_checkpoint` holds no row for it.

You should see one row per product: `p-1` and `p-2`, `p-valid` from chapter 3 and `p-legacy` from chapter 4, the one the upcaster gives the category `Uncategorized`.

---

## What We Learned

- **`BaseProjection`** provides the `save`, `findById` and `delete` helpers and stores the read model under the projection's name (`"products"`, passed to its constructor). You extend it and implement `process(List<EventEnvelope>)`, writing only through the helpers.
- **`ProjectionRepository`** is the persistence abstraction. The default implementation is `JdbcProjectionRepository`, which stores views as JSONB in PostgreSQL. You do not declare it: it is the repository of the default **read-model store** `postgres`, which the integration registers, and the injectable `ProjectionRepository` bean; all projections share the same instance.
- **Two checkpoint tables.** The read-model store keeps the checkpoints of its projections in `readmodel_checkpoint`, committed in one transaction with their read models; the event store's `subscription_checkpoint` (`PostgresOffsetStore`) keeps the positions of event subscriptions and of projections that write elsewhere. A runner always reads a registration's checkpoint from the table its processor writes.
- **`QueryBus`** and **`QueryHandler`** form the read-side routing layer, mirroring `CommandBus` and `Decider` on the write side. `SimpleQueryBus` is the in-process implementation: register handlers at startup with `register(Class, QueryHandler)`, then dispatch queries at runtime with `dispatch(query)`.
- **`CachingQueryBus`** is a decorator that wraps any `QueryBus`. It caches responses for query types annotated with `@Cacheable` using Caffeine, with TTL and maximum entry count configured by the annotation.
- **`@Cacheable`** declares caching policy directly on the query record. The `ttlSeconds` attribute controls expiry; `invalidateOn` lists the event types that should flush the cache when they are written to the store. A `scope` attribute (default `Scope.USER`) partitions cache entries per calling user so one user's results are never served to another, and a caller without an identity bypasses the cache. `ListProducts` serves guests and its result is identical for every caller, so it declares `Scope.GLOBAL`; use it only when that holds.
- **`CacheInvalidator`** is obtained from the `CachingQueryBus` and wired into the event pipeline. When the event store emits a batch of new events, `CacheAwareProjection` calls `invalidator.onEventsProcessed(batch)`, which checks each event type against every registered `@Cacheable.invalidateOn` list and evicts matching caches.
- **`MultiProjectionRunner`** runs every projection on a virtual thread of its own, each with its own checkpoint in the store it is registered on (`readModelStore.checkpointTarget()`); a `TRANSACTIONAL_LOCAL` registration commits the read-model write and the checkpoint in one transaction.
- The **decoration order** matters: `CachingQueryBus → SimpleQueryBus` in this chapter. In chapter 10 it becomes `AuditingQueryBus → CachingQueryBus → SimpleQueryBus` — the audit bus wraps the caching bus, so cache hits are never logged (only uncached dispatches hit the handler and get audited). Each decorator is independently testable.

---

## Next Up

Our products are working. Time to add customers — and learn about encrypting personal data.
