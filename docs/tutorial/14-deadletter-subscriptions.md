# Chapter 14: Dead Letters and Recovery

> **What you'll learn:** What to do when a projection fails to process an event, how to configure `ProjectionErrorStrategy.DLQ` per projection inside `MultiProjectionRunner` so that failed batches are durably stored instead of halting the system, and how `DeadLetterRetryRunner` replays failed commands: on its own schedule the commands that carry an idempotency key, and the others only when an operator confirms that their effect is absent — because a replay of an unkeyed command whose caller already retried it is a second execution.

---

## What We're Building and Why

Production event-driven systems fail. A downstream database is temporarily unavailable, a deserialization assumption stops holding, or a third-party API returns an unexpected error. The question is not whether failures happen — it is how the system behaves when they do.

StreamRune gives you three choices when a projection fails to process a batch of events. You select one via `ProjectionErrorStrategy`:

- **`HALT`** — the default. The projection retries the batch with a growing backoff and stops after 50 failures in a row, about 45 minutes; its health block then reads `DOWN`, and it goes on from the same batch after a restart. Nothing is skipped, and nothing behind the failing batch is applied either. An outage counts as well: a read-model database that stays away for longer than that stops the projection.
- **`SKIP`** — log the failure and advance the offset past the failing batch. The projection stays live, and its read model misses the events of that batch; `streamrune.projections.skipped` counts them.
- **`DLQ`** — write the failed batch to a `ProjectionDeadLetterStore` and continue. The projection stays live; the failed batch is recorded for later inspection and replay (`streamrune.projections.dead_lettered` counts the batches). A replay (`ProjectionDeadLetterReplayer`, Step 7) takes the lock a live batch of the projection takes, so the two never run at the same time, and under `TRANSACTIONAL_LOCAL` it applies a range all-or-nothing through the replay transaction's repository. It is still at-least-once, and it applies the range after the events that followed it, so `process` must tolerate re-application and an older event after a newer one. Check both before you replay into a projection: of the demo's read models, products, customers and orders tolerate re-application but not an older event after a newer one (a dead-lettered `OrderPlaced` replayed after the live runner has processed that order's `OrderConfirmed` — a no-op then, because the row did not exist — leaves the order `CREATED`), and `InventoryProjection`'s counters tolerate neither. This is the right choice for production.

`SKIP` and `DLQ` give up on a batch only when the batch is at fault. The runner's `ProjectionErrorClassifier` decides: a row the database refuses, an event whose JSON does not bind and an exception your `process` throws are the batch's own, and the batch is skipped or dead-lettered at once. A failure that passes on its own, such as a deadlock, is retried with a backoff, up to 50 times. During an outage of the database or the key store the projection waits for as long as it lasts, so an outage never empties a read model into the dead letters.

In this chapter you will see how to configure `ProjectionErrorStrategy.DLQ` on individual projections inside the `MultiProjectionRunner` with `PostgresProjectionDeadLetterStore` as the persistent store (an optional hardening step: the demo's projections keep the default `HALT`), expose dead letter entries through `AdminController` (together with the outbox's blocked `FAILED` entries and their replay/skip operations, behind an ADMIN role check), look at the command-side `DeadLetterRetryRunner`, which replays keyed failed commands on its schedule and leaves unkeyed ones to an operator, give the stock adjustment an `Idempotency-Key` so that its failures are replayed safely, and wire the saga-side dead-letter admin endpoints (list/faulted/replay/discard) built on a `SagaDeadLetterReplayer` over the saga dead-letter store of Chapter 11.

---

## Step by Step

### Step 1: The `PostgresProjectionDeadLetterStore` (only with Step 4)

A `PostgresProjectionDeadLetterStore` bean is needed only for the optional per-projection DLQ wiring in Step 4. The demo's `StreamRuneConfig` does **not** declare it — its projections keep the default `HALT` strategy — so the listings of this chapter leave it out; add it only if you follow Step 4. It uses the same `DataSource` as the event store. The `projection_dead_letters` table is part of StreamRune's `V001__streamrune_baseline.sql` — the same baseline that creates `event_stream` and `snapshot_store`, applied by the event store factory on the application's first start (`streamrune.event-store.schema.auto-initialize: true`; see Chapter 1).

Add it to `StreamRuneConfig` as a `@Bean` method `projectionDeadLetterStore(DataSource ds)` of type `PostgresProjectionDeadLetterStore` that returns `new PostgresProjectionDeadLetterStore(ds)`, like the `PostgresDeadLetterQueue` of Step 2. The class is `org.streamrune.postgres.PostgresProjectionDeadLetterStore`, which the configuration's `org.streamrune.postgres.*` import already covers.


### Step 2: Create the `PostgresDeadLetterQueue` Bean

The `DeadLetterQueue` is separate from `ProjectionDeadLetterStore`. The projection DLQ stores failed event batches for operator inspection. The `DeadLetterQueue` stores commands that exhausted all retry attempts after being dispatched through the `CommandBus`. Both are needed.

```java
@Bean
public PostgresDeadLetterQueue deadLetterQueue(DataSource ds) {
  return new PostgresDeadLetterQueue(ds);
}
```

The queue on its own records nothing: the command bus writes to it only when the bus is given it. Open the `commandBus` bean and add two parameters, the queue and the crypto engine from chapter 6, and four builder calls: `.deadLetterQueue(deadLetterQueue)`, `.objectMapper(DeadLetterRetryRunner.createObjectMapper(cryptoEngine))`, and the two rules the retry runner of Step 3 replays by, `.deadLetterRetryPolicy(DeadLetterRetryPolicy.DEFAULT)` and `.inboxRetentionMaxAge(properties.inbox().retentionMaxAge())`. The bean now reads:

```java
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
    StreamRuneProperties properties) {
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
```

From now on a command that fails on infrastructure — a database or network error, a lock it could not take within the lock timeout on any attempt, a version conflict on every attempt — is recorded in `dead_letter_queue`, and the bus tells its caller so: it throws `CommandDeadLetteredException` in place of the failure, which is its cause, with the entry's id as `commandId()`, the command's idempotency key, if it ran under one, as `idempotencyKey()`, and what happens to the entry as `pendingOutcome()`: `QUEUED_FOR_REPLAY` while the retry runner of Step 3 replays it on its schedule, `AWAITING_OPERATOR` when an operator decides — for an unkeyed command, and for a keyed one whose entry has used up the policy's replays or was first received longer ago than the command-inbox window. The command is not applied, and a replay of the entry can still apply it: its outcome is pending, not final. A command whose decider returns an event of a class the event type registry cannot name is recorded too (`UnregisteredEventClassException`, chapter 8, Step 4a): nothing is stored, nothing about the command is wrong, and a replay of the entry applies it once the class is registered. Step 3b gives the stock adjustment its key and shows how the app answers such a command. The other refusals of Chapter 12, Step 2b — an open circuit breaker (`CIRCUIT_BREAKER_OPEN`), a closing bus (`COMMAND_BUS_CLOSED`), an overloaded one (`COMMAND_BUS_OVERLOADED`) — are never recorded: nothing was attempted, and they keep their `503`. The lock's and the version conflict's own answers, `AGGREGATE_LOCK_UNAVAILABLE` and `AGGREGATE_VERSION_CONFLICT`, remain for a command whose entry could not be stored, when the failure itself reaches the caller. A business rejection is not: a `DomainException` (for example "Customer not found") or an `IllegalArgumentException` is the domain's final answer, and replaying it later would only repeat it. Two kinds of command never reach this queue, whatever fails: a command a saga sends, and a command a listener dispatches inside `StreamRuneContext.continuing(event)` — the payment process manager's `CapturePayment`, the order cancellation process manager's `ReleaseStock` and `CancelPayment`, the order shipment process manager's `ConfirmReservation`, and just as much a continuation of an event no saga caused — because an entry has no place for the causing event or for the saga origin such a command carries, so a replay would store its events without them. Their caller retries instead: the saga handles its own failures, and a listener's command is run again by the redelivery of the event it reacts to (chapter 11, Step 5b).

**One entry per keyed command.** Before the bus stores an entry for a keyed command, it looks the key up. When the queue holds an entry of the same command under the key — a send under the key failed and was recorded already — the bus stores nothing and answers with that entry: its `commandId` and its outcome. A client that sends a keyed request again and again during an outage leaves one entry, not one per request, and each answer says whether that entry is still replayed: an entry whose replays are used up, or that is older than the inbox window, waits for an operator, and a send against it is answered `AWAITING_OPERATOR`, a `500`. The bus judges the entry by the retry runner's rules, which is why it takes the runner's policy and inbox window, `.deadLetterRetryPolicy(...)` and `.inboxRetentionMaxAge(...)`; the runner logs a `WARN` at startup when its bus answers by other ones. An unkeyed command stores an entry for every send that fails: nothing tells two of its sends apart from two operations.

The bus stores the command as JSON, written by the mapper you pass to `.objectMapper(...)`. `DeadLetterRetryRunner.createObjectMapper(cryptoEngine)` registers the `CryptoShreddingModule`, so the `@Encrypted` fields of `RegisterCustomer` and `UpdateProfile` (chapter 6) are stored as ciphertext under the customer's key, and the forget flow (chapter 7) erases them with the events. Do not pass the application's `ObjectMapper` bean here: it has no crypto module, and the queue would hold the customer's name, email, address and phone in plaintext.

### Step 3: Create the `DeadLetterRetryRunner` Bean

`DeadLetterRetryRunner` polls the `DeadLetterQueue` on a virtual thread, deserializes each stored command, re-dispatches it through the `CommandBus`, and discards the entry on success. When the command fails again it increments a DLQ attempt counter so that poison messages eventually stop being retried. A replay that ends for a cause outside the command counts no attempt: the circuit breaker is open, an interceptor vetoes the command, the database or the key store does not answer, or the stored command has a field this release does not know. The entry moves behind the ones that wait and is replayed again after its backoff, so an outage uses up no entry's attempts.

**Which entries the schedule replays.** A command lands in the queue because its first attempt failed on infrastructure, and the caller saw that failure. The caller may send the request again on its own, and that retry may succeed. A replay of the dead-letter entry afterwards is then a second execution of the same request: for `AdjustInventory`, which changes the stock *by* a quantity, a second, silent change of the stock. The runner cannot tell this case from a command that never ran. It can rely on one thing: the command inbox (Chapter 11, Step 6). A command the caller sent with an idempotency key keeps that key in its entry, and the runner replays it under the same key, so if the caller's own retry already ran, the inbox answers the replay with the recorded result and nothing runs twice. The default policy (`DeadLetterRetryPolicy.DEFAULT`, `UnkeyedReplay.OPERATOR_ONLY`) therefore replays on the schedule only the entries of keyed commands. The bean passes it as `.policy(DeadLetterRetryPolicy.DEFAULT)`, the policy the command bus of Step 2 answers a keyed re-send by. An entry of an unkeyed command waits for an operator, who checks whether its effect is there and then replays it on purpose or discards it (Step 5); an entry nobody decides about is removed by the retention sweeper after `streamrune.dead-letter.retention-max-age` (7 days, the inbox's window). Step 3b gives the demo's stock adjustment and shipment receipt their keys.

The runner turns each entry back into a command of the right class. The entry does not store the class: it stores the command's **name**, the one the command bus gives every command it routes when it is built, and the one the command inbox (Chapter 11) and the audit log (Chapter 10) record too. The bus derives the names from the sealed command roots of its registrations: every concrete command a root permits, recursively, under its simple class name — `ReceiveShipment`, `AdjustInventory`, `PlaceOrder` (Step 3c shows how to choose another). The runner reads the names from the bus it replays on, `.commandBus(commandBus)`, so the bean lists no command: a stored name resolves to the command the bus gives that name, and a command the bus routes is never one the runner cannot read back. An entry under a name no command of the release answers to — one a newer release stored during a rolling deployment, or one of a command class renamed without keeping its stored name — is not replayed and counts no attempt: the runner moves it behind the entries queued after it, counts it in `streamrune.dlq.unknown_command_type` and names it in a `WARN` line, and at its start it logs at `ERROR` every stored name no command answers to.

```java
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
```

**`inboxRetentionMaxAge` closes the window in which a key is gone.** The inbox keeps keys for `streamrune.inbox.retention-max-age`, 7 days unless configured, and then prunes them. A keyed entry first received longer ago than that may not find its key, so the inbox could not recognise the caller's retry. The runner skips such an entry on the schedule, and the operator's Retry answers `STALE_REPLAY_BLOCKED` (Step 5). `properties.inbox().retentionMaxAge()` is the value the inbox sweeper uses, so the two cannot drift apart. The framework also refuses to start when the dead-letter retention is longer than the inbox's.

**`metrics`** is the framework's `StreamRuneMetrics` bean (Chapter 15). The runner reports `streamrune.dlq.pending` (entries not yet exhausted), `streamrune.dlq.awaiting_operator` (entries the schedule will never replay: unkeyed ones, and keyed ones older than the inbox window), `streamrune.dlq.stale_replay_blocked` (operator retries refused for that age) and `streamrune.dlq.not_counted` (replays that ended for a cause outside the command, by `command.type` and `reason`: `circuit_open`, `vetoed`, `outage`, `payload`). Alert on `awaiting_operator` above zero: it is work for a person, not a fault, so it does not turn the health endpoint `DOWN`, and the person's decision — a forced replay or a discard (Step 5) — brings it down again on the next poll. Alert on `not_counted` too when its rate stays above zero: an outage ends by itself, but a field no release knows does not, and such an entry is never exhausted. **`app.dead-letter.poll-interval`** (60 seconds in `application.yml`) is how often it looks for due entries; the integration tests set it to one second. `ObjectProvider`, `StreamRuneMetrics`, `Value` and `Duration` are imported in `StreamRuneConfig` already.

`BackgroundRelayHealthContributor` (from `org.streamrune.runtime`) is the framework bean that tells the health endpoint whether each background relay is still running. The framework registers the relays it builds; this runner replaces the framework's, so the bean method registers it. The `streamRune` health component (Chapter 15) then turns `DOWN` if the runner's poll thread dies, instead of reporting `UP` while dead-letter entries stop being replayed.

The runner reads the entries with the same kind of mapper the bus wrote them with, so the `@Encrypted` fields decrypt to the original values before the command is replayed. A mapper without the crypto module would read the Base64 ciphertext into the command's `String` fields and replay it as the customer's name and email. If the customer was forgotten while the entry waited, the fields decrypt to `[REDACTED]`; the runner then does not replay the command but counts a failed attempt, so the entry ages out under the retry policy.

The bus walks the five sealed roots when it is built. The walk reads `Class#getPermittedSubclasses()`, which a GraalVM native image answers only for a sealed type registered for reflection — for any other it reports the type as sealed with no permitted subclasses, and the bus then refuses to be built rather than naming the root alone. `EcommerceNativeHints`, below, registers the roots through `StreamRuneRuntimeHints.registerDomainPackages`, and the native smoke test (`scripts/native-image-smoke-test.sh spring`) replays a dead-lettered `ReceiveShipment` — a keyed entry, which a plain retry replays — through `POST /api/admin/dead-letters/{id}/retry` to prove it (see Chapter 17, *Deploy to production*). The demo's Quarkus app lists the same five roots in its `reachability-metadata.json`, because Quarkus' `@RegisterForReflection` does not make the image list permitted subclasses; its dead-letter runner reads the names of the framework's command bus, as this one does, and `scripts/native-image-smoke-test.sh quarkus` runs the same replay (see Chapter 17, *Explore Quarkus and Micronaut variants*). The Micronaut app does the same: the five roots are listed in its own `reachability-metadata.json` (Micronaut's `@TypeHint` does not register permitted subclasses either), and `scripts/native-image-smoke-test.sh micronaut` runs the replay.

The Spring app registers its domain types for reflection in one class. Create `spring-app/src/main/java/org/streamrune/ecommerce/spring/config/EcommerceNativeHints.java`:

```java
package org.streamrune.ecommerce.spring.config;

import org.springframework.aot.hint.RuntimeHints;
import org.springframework.aot.hint.RuntimeHintsRegistrar;
import org.streamrune.spring.StreamRuneRuntimeHints;

/**
 * GraalVM native-image reflection hints for the demo's domain types.
 *
 * <p>The StreamRune event store serialises every domain event (and snapshot state) through Jackson,
 * and its {@code CryptoShreddingModule} inspects each serialised record via {@link
 * Class#getRecordComponents()} to discover {@code @Encrypted} components — a call that fails in a
 * native image unless the record's component accessor methods are registered at build time. Spring
 * Boot's AOT engine auto-registers the request/response types reachable from
 * {@code @RestController} signatures, but the event and state records are reached only dynamically
 * through the event store, so it cannot see them.
 *
 * <p>Delegates to the framework helper {@link
 * StreamRuneRuntimeHints#registerDomainPackages(RuntimeHints, ClassLoader, String...)}, which scans
 * the framework-agnostic domain modules and registers every concrete type found — events, commands,
 * aggregate states, value objects (e.g. {@code Money}), query/view DTOs and enums. New records are
 * covered automatically; over-registration (e.g. a never-serialised decider) is harmless.
 *
 * <p>Wired via {@code @ImportRuntimeHints(EcommerceNativeHints.class)} on {@link StreamRuneConfig}.
 */
public class EcommerceNativeHints implements RuntimeHintsRegistrar {

  /** Base packages of the framework-agnostic domain modules shared by all three runtime apps. */
  private static final String[] DOMAIN_PACKAGES = {
    "org.streamrune.ecommerce.domain",
    "org.streamrune.ecommerce.commands",
    "org.streamrune.ecommerce.queries",
    "org.streamrune.ecommerce.projections",
  };

  @Override
  public void registerHints(RuntimeHints hints, ClassLoader classLoader) {
    StreamRuneRuntimeHints.registerDomainPackages(hints, classLoader, DOMAIN_PACKAGES);
  }
}
```

and annotate `StreamRuneConfig` with `@ImportRuntimeHints(EcommerceNativeHints.class)` (import `org.springframework.context.annotation.ImportRuntimeHints`), next to `@Configuration`. A JVM run ignores both; Chapter 17 builds the native image that reads them.

A runner you define yourself **replaces** the framework's default one, on all three frameworks, and the framework then starts nothing of that type: the runner is yours to start and stop. On Spring the bean method above calls `runner.start()` (Spring closes it at shutdown). The demo's Quarkus and Micronaut apps define their runner the same way (the policy the framework builds their command bus with, from `streamrune.dead-letter.*`: 5 attempts, 60 s initial backoff and `OPERATOR_ONLY` unless configured; the inbox window; the metrics bean; `app.dead-letter.poll-interval`; the same crypto-aware mapper) and start it from their `EcommerceSubscriptionLifecycle`, next to the saga subscriptions, closing it at shutdown and, on Quarkus, when the container shuts down after a refused start (Chapter 11); their `DeadLetterRetryRunnerOwnershipIT` checks that the demo's runner is running and that the framework built none of its own. Their command bus comes from the framework, which hands it the `DeadLetterQueue` bean, the crypto-aware mapper and the runner's policy and inbox window by itself. In all three apps `CustomerCommandDeadLetterIT` makes the event store refuse a customer's event, then checks that the dead-lettered command holds no plaintext, that a replay registers the customer with the original values, and that after a forget the queued copy reads `[REDACTED]` and is not replayed. `DeadLetterReplayPolicyIT` makes the store refuse an `InventoryAdjusted` event and checks the policy: a keyed adjustment is replayed on the schedule, and is not applied a second time when its caller already retried it with the same key; an unkeyed one stays in the queue, is counted by `awaiting_operator`, and is refused by a plain Retry.

Without `.pollInterval(...)` the runner polls every minute. The batch size defaults to 10, configurable with `.batchSize(20)`.

The bean reads its interval from `app.dead-letter.poll-interval`, a minute unless configured. Add the key to `spring-app/src/main/resources/application.yml`, under the `app` block of Chapter 11:

```yaml
app:
  dead-letter:
    poll-interval: 60s
```

### Step 3b: Give the stock changes an idempotency key

`POST /api/inventory/{productId}/adjust` sends `AdjustInventory`, a change *by* a quantity, and `POST /api/inventory/{productId}/receive` sends `ReceiveShipment`, which adds to the inventory. A client that sends either request twice — after a timeout, or from a retry button — changes the stock twice, and so would a replay of its dead-letter entry. The other writes of the demo do not have this problem: a create names the id the client chose, and a second create answers `400 already exists`; a price is set, not changed by an amount; shipping, delivering and cancelling move an order from one state to the next, and the decider refuses the second move.

The two endpoints take an optional `Idempotency-Key` header. With it the command goes through `commandBus.execute(command, key)`: the bus runs the command once per key and answers a repeat with the recorded result. Without it the request runs unkeyed, like every other command of the demo. The value comes from the client, and a key is a bearer token for the result recorded under it, so the key is built inside the caller's namespace with `IdempotencyKey.scopedTo` — two admins who happen to send the same value get two keys. The three apps share the helper, in the `commands` module:

```java
package org.streamrune.ecommerce.commands;

import java.util.Objects;
import org.streamrune.core.Command;
import org.streamrune.core.CommandBus;
import org.streamrune.core.types.IdempotencyKey;
import org.streamrune.core.types.UserId;

/**
 * Dispatches a request's command under the {@code Idempotency-Key} the client sent, or without a
 * key when it sent none. The three apps call it from the endpoints whose command changes a quantity
 * by an amount ({@code POST /api/inventory/{productId}/receive}, {@code POST
 * /api/inventory/{productId}/adjust}): applied twice, such a command is a different stock. A client
 * that sends such a request again — after a timeout, from a retry button — sends the same key, and
 * the command bus runs the command once and answers the repeat with the recorded result.
 *
 * <p>The key is also what makes the command safe to replay from the dead-letter queue: an entry
 * keeps the key, and the replay runs under it, so a replay after the caller's own successful retry
 * is answered by the command inbox instead of applying the change a second time. The retry runner
 * therefore replays keyed entries on its schedule and leaves unkeyed ones to an operator.
 *
 * <p><b>The key is the caller's.</b> The value comes from the client, so the bus would hand the
 * result recorded under it to anyone who presents it ({@link IdempotencyKey#scopedTo}). The key is
 * built inside the caller's namespace, their user id: two callers who send the same value get two
 * keys.
 */
public final class IdempotentDispatch {

  /** The request header a client puts the key in. */
  public static final String HEADER = "Idempotency-Key";

  private IdempotentDispatch() {}

  /**
   * The key the bus records the command under, or {@code null} when the request carries no {@code
   * Idempotency-Key} header.
   *
   * @param header the header's value, {@code null} when absent
   * @param caller the identity of the caller; required when a header is present
   * @throws IllegalArgumentException when the value is blank, longer than the framework accepts or
   *     holds a control character, or when the caller has no identity (the apps answer {@code 400})
   */
  public static IdempotencyKey keyFor(String header, UserId caller) {
    if (header == null) {
      return null;
    }
    if (caller == null) {
      throw new IllegalArgumentException("An Idempotency-Key needs the caller's X-User-Id");
    }
    return IdempotencyKey.scopedTo(caller.value(), header);
  }

  /** Runs {@code command} under {@code key}, or unkeyed when {@code key} is {@code null}. */
  public static CommandBus.CommandResult execute(
      CommandBus commandBus, Command command, IdempotencyKey key) {
    Objects.requireNonNull(commandBus, "commandBus is required");
    return key == null ? commandBus.execute(command) : commandBus.execute(command, key);
  }
}
```

The two handlers of `InventoryCommandController` (Chapter 11) bind the header and dispatch through the helper:

```java
package org.streamrune.ecommerce.spring.controller;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Positive;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.streamrune.ecommerce.commands.IdempotentDispatch;
import org.streamrune.ecommerce.commands.product.ProductCatalog;
import org.streamrune.ecommerce.domain.inventory.InventoryCommand;
import org.streamrune.ecommerce.queries.access.OwnerOrAdminAccess;
import org.streamrune.runtime.VirtualThreadCommandBus;

/**
 * The inventory is the one place that holds a product's units: receiving a shipment and adjusting
 * the units on hand change the stock every order reserves from, so both are for an {@code ADMIN}
 * only. Both are refused with {@code 400} for a product the catalogue does not hold ({@link
 * ProductCatalog#requireExists}), so no inventory is opened for a product nobody created.
 */
@RestController
@RequestMapping("/api/inventory")
public class InventoryCommandController {
  private final VirtualThreadCommandBus commandBus;
  private final ProductCatalog catalog;

  public InventoryCommandController(VirtualThreadCommandBus commandBus, ProductCatalog catalog) {
    this.commandBus = commandBus;
    this.catalog = catalog;
  }

  /**
   * Adds {@code quantity} to the inventory: applied once per {@code Idempotency-Key} the client
   * sends, and every time without one.
   */
  @PostMapping("/{productId}/receive")
  public ResponseEntity<Void> receiveShipment(
      @PathVariable String productId,
      @RequestHeader(name = IdempotentDispatch.HEADER, required = false) String idempotencyKey,
      @Valid @RequestBody ReceiveShipmentRequest req) {
    var caller = RequestCaller.current();
    OwnerOrAdminAccess.requireAdmin(caller);
    var key = IdempotentDispatch.keyFor(idempotencyKey, caller.userId());
    catalog.requireExists(productId);
    IdempotentDispatch.execute(
        commandBus, new InventoryCommand.ReceiveShipment(productId, req.quantity()), key);
    return ResponseEntity.ok().build();
  }

  /**
   * Changes the units on hand by a signed {@code quantityChange}, a stocktake for example, with the
   * reason the operator gives. Like a shipment, it is applied once per {@code Idempotency-Key}, and
   * every time without one. A change to zero, without a reason, or one that would leave fewer than
   * no units available is refused with {@code 400}.
   */
  @PostMapping("/{productId}/adjust")
  public ResponseEntity<Void> adjustInventory(
      @PathVariable String productId,
      @RequestHeader(name = IdempotentDispatch.HEADER, required = false) String idempotencyKey,
      @Valid @RequestBody AdjustInventoryRequest req) {
    if (req.quantityChange() == null) {
      throw new IllegalArgumentException("quantityChange is required");
    }
    var caller = RequestCaller.current();
    OwnerOrAdminAccess.requireAdmin(caller);
    var key = IdempotentDispatch.keyFor(idempotencyKey, caller.userId());
    catalog.requireExists(productId);
    IdempotentDispatch.execute(
        commandBus,
        new InventoryCommand.AdjustInventory(productId, req.quantityChange(), req.reason()),
        key);
    return ResponseEntity.ok().build();
  }

  public record ReceiveShipmentRequest(@Positive int quantity) {}

  public record AdjustInventoryRequest(Integer quantityChange, String reason) {}
}
```

A key that is blank, that is longer than 512 characters together with the caller's id (the scoped key is `<userId>|<key>`), or that holds a control character is refused with `400`, and so is a key presented again for another product: the bus never hands one stream's result to another. Try it — the second request answers `200` and leaves the stock of `p-1` as the first one set it. The product's own view shows only its `availability`, not the count; the count is the inventory's, which an `ADMIN` reads (Chapter 13). Read it before the two requests and again about five seconds after them, once the inventory projection has polled: `available` is five higher, not ten:

```bash
# One key for one intended change, this restock of five: mint it once, and send the request again
# with the same key after a lost answer or a 5xx, until a 2xx or a 4xx answers it.
curl -s -H "X-User-Id: admin-1" -H "X-User-Role: ADMIN" http://localhost:8080/api/inventory/p-1
KEY=$(uuidgen)
for i in 1 2; do
  curl -s -o /dev/null -w '%{http_code}\n' -X POST http://localhost:8080/api/inventory/p-1/adjust \
    -H "X-User-Id: admin-1" -H "X-User-Role: ADMIN" -H "Idempotency-Key: $KEY" \
    -H "Content-Type: application/json" -d '{"quantityChange": 5, "reason": "restock"}'
done
sleep 6
curl -s -H "X-User-Id: admin-1" -H "X-User-Role: ADMIN" http://localhost:8080/api/inventory/p-1
```

**One key per intended change.** The key belongs to the change you mean, not to a request: the block mints `KEY` once for the restock of five, and every request of that restock carries it. A request that fails is sent again with the same key. A new key would be a new restock.

**A failure that left an entry is pending.** The key is what makes a failed adjustment safe to replay: the bus stores it with the dead-letter entry, the runner replays the entry under it, and a request sent again with the same key meets the replay in the command inbox — whichever comes first runs the command, and the other is answered with the recorded result. So a `5xx` to a keyed request does not say "not applied, start over": the command may be queued for a replay that applies it. A request sent under a new key is a second operation, which the replay applies beside the first one: the stock goes up by ten. The answer therefore says what happened. `CommandRefusal` (Chapter 12) answers `CommandDeadLetteredException` before it looks at anything else, whatever the command failed on — a lock timeout or a version conflict that left an entry is pending as well — and by what happens to the entry, the exception's `pendingOutcome()`:

| What the bus did | Status | Body | What the client does |
|---|---|---|---|
| Dead-lettered a keyed command whose entry the runner replays (`QUEUED_FOR_REPLAY`) | `503` with `Retry-After: 60` | `{"reason": "QUEUED_FOR_REPLAY", "commandId": ..., "message": ...}` | Waits for the replay, or sends it again with the same key. Either way the command runs once. |
| Dead-lettered an unkeyed command (`AWAITING_OPERATOR`) | `500`, no `Retry-After` | `{"reason": "AWAITING_OPERATOR", "commandId": ..., "message": ...}` | Does not send it again: an operator replays or discards the entry (Step 5), and a request sent as well would apply it a second time. |
| Answered a keyed command sent again, which failed again, from the entry an operator holds: its replays are used up, or it is older than the inbox window (`AWAITING_OPERATOR`) | `500`, no `Retry-After` | `{"reason": "AWAITING_OPERATOR", "commandId": ..., "message": ...}`, the entry's `commandId` | Waits for the operator, who replays or discards the entry; the queue keeps the one entry for the key. |
| Refused it without an entry (Chapter 12, Step 2b) | `503` with `Retry-After: 5` | `{"reason": "CIRCUIT_BREAKER_OPEN", ...}` and the others | Sends it again later. |
| Failed without an entry: a business rejection, a store error with the entry's write failing too | `400`, or `500` | the error | Treats a `400` as final; a `500` says nothing was recorded. |

Neither answer is `202 Accepted`: a client takes a `2xx` for done and never sends the request again, while a replay can fail in its turn and be kept for an operator. The `commandId` is the entry's id, the one `POST /api/admin/dead-letters/{id}/retry` takes (Step 5). An answer that awaits an operator is a `500` without `Retry-After` rather than a `503`: a client that retries every `503` on its own would send the command again while the entry waits, and for an unkeyed command an operator's replay would then apply it twice. The queued answer's `Retry-After` is a minute, not the five seconds of a refusal: the retry runner polls for due entries once a minute (`app.dead-letter.poll-interval`) and an entry is due after the policy's initial delay, so a request sent again sooner finds the entry still queued and gains nothing; waiting for the replay applies the command as a send under the same key does. A send under the key that fails again stores nothing: the bus answers it from the entry the queue holds (Step 2).

`CommandDeadLetteredException` is in `streamrune-runtime`. Add it to `commands/build.gradle.kts`, inside the `dependencies { }` block:

```kotlin
// commands/build.gradle.kts — inside the dependencies { } block
implementation("org.streamrune:streamrune-runtime:$sr")
```

`CommandRefusal` with the two new reasons, the entry's id and the status of each answer, the whole file:

```java
package org.streamrune.ecommerce.commands;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import org.streamrune.core.CircuitBreakerOpenException;
import org.streamrune.core.CommandBusClosedException;
import org.streamrune.core.CommandBusOverloadedException;
import org.streamrune.core.LockException;
import org.streamrune.core.OptimisticLockException;
import org.streamrune.runtime.CommandDeadLetteredException;

/**
 * A command the framework did not apply, for a reason that passes or with an outcome that is still
 * pending, and how the three apps answer it: a status, {@code Retry-After} when the client may send
 * the request again, and a JSON body that names the reason and says what happened, {@code
 * {"reason": "CIRCUIT_BREAKER_OPEN", "message": "..."}}. Every other failure keeps its own answer:
 * a broken business rule is {@code 400}, a refused caller {@code 403}, and a genuine failure that
 * left nothing behind, a store error with no dead-letter queue to record it, {@code 500}.
 *
 * <p>The five refusals are answered {@code 503 Service Unavailable} with {@code Retry-After:}
 * {@value #RETRY_AFTER_SECONDS}: the same request succeeds later.
 *
 * <ul>
 *   <li>{@link CircuitBreakerOpenException} — the command bus's circuit breaker is open (or
 *       half-open with its probe in flight) after consecutive infrastructure failures, and refuses
 *       every command until a probe succeeds. Nothing was attempted. The breaker does not say how
 *       long it stays open, so {@code Retry-After} is the same short wait as for the others.
 *   <li>{@link CommandBusOverloadedException} — the bus's budget of in-flight asynchronous commands
 *       is used up. Nothing was attempted. Only {@code executeAsync} has the budget; the demo's
 *       routes run commands synchronously, so it is mapped for completeness.
 *   <li>{@link CommandBusClosedException} — the bus is closing (the application is shutting down)
 *       and admits no new command. Nothing was attempted; another instance, or this one restarted,
 *       runs the command when it is sent again.
 *   <li>{@link LockException} — the command's aggregate lock could not be taken within the lock
 *       timeout ({@code streamrune.lock-timeout}), on every attempt of the bus's retry policy: a
 *       command on the same aggregate held it all along, or the locker could not reach its store.
 *       The decider never ran and nothing was written. A later attempt takes the lock once it is
 *       free; nothing in the request is wrong, so the answer is {@code 503} with {@code
 *       Retry-After} and not {@code 409 Conflict}, which tells a client its request conflicts with
 *       the state of the resource. With a dead-letter queue the bus records the command there and
 *       throws {@link CommandDeadLetteredException} instead (below); the lock's own exception
 *       reaches a controller when there is no queue or the entry could not be stored.
 *   <li>{@link OptimisticLockException} — the aggregate's stream had moved past the version the
 *       command was decided on, on every attempt of the bus's retry policy: another writer appended
 *       to the stream between the command's load and its append each time (an instance whose lock
 *       is its own, a writer outside the command bus). Nothing was written. The bus reloads the
 *       aggregate on each attempt, and the client sent no version that could conflict, so the
 *       answer is the lock's: {@code 503} with {@code Retry-After}, the same request succeeding
 *       later, and with a dead-letter queue the bus records the command there like the lock's. Only
 *       the command bus's append conflict reaches a controller; the subtypes the framework raises
 *       for projections and saga rows are thrown on the threads of subscriptions.
 * </ul>
 *
 * <p>{@link CommandDeadLetteredException} is not a refusal: the command failed, its entry is in the
 * dead-letter queue, and a replay of the entry can still apply it. Its outcome is pending, and the
 * answer says what the client does about it, whatever the failure was, a lock timeout and a version
 * conflict included: what happens to the entry, the exception's {@code pendingOutcome()}, decides
 * it. The body carries the entry's {@code commandId}. The queue keeps one entry for a keyed
 * command: a send under the key that fails again stores nothing new and is answered from the entry
 * the first one stored.
 *
 * <ul>
 *   <li><b>Queued for replay</b> ({@code QUEUED_FOR_REPLAY}): a command that ran under an {@code
 *       Idempotency-Key}, whose entry the retry runner replays on its schedule under the key.
 *       {@code 503} with {@code Retry-After:} {@value #QUEUED_RETRY_AFTER_SECONDS}: the client
 *       waits for the replay, or sends the request again with the same key. The command inbox runs
 *       the command once, whichever of the two comes first. A new key is a new operation, and the
 *       replay applies the first one beside it.
 *   <li><b>Awaiting an operator</b> ({@code AWAITING_OPERATOR}), who replays or discards the entry:
 *       a command that ran without a key, since nothing pairs a replay with a request the client
 *       sends again and the two would apply the command twice, and a keyed command whose entry the
 *       schedule does not replay, its replays used up or its command first received longer ago than
 *       the command-inbox window. {@code 500} without {@code Retry-After}: the client does not send
 *       it again on its own, and a send under the key meanwhile is answered the same.
 * </ul>
 *
 * <p>Neither is {@code 202 Accepted}: a client takes a {@code 2xx} for done and never sends the
 * request again, while a replay can fail in its turn and be kept for an operator.
 *
 * @param reason what refused the command, or what happens to it now
 * @param message what the body tells the client
 * @param commandId the dead-letter entry's id, the {@code id} of {@code POST
 *     /api/admin/dead-letters/{id}/retry}; {@code null} for a refusal, which leaves no entry
 */
public record CommandRefusal(Reason reason, String message, String commandId) {

  /** How long a client waits before it sends a refused command again, in seconds. */
  public static final int RETRY_AFTER_SECONDS = 5;

  /**
   * How long a client waits before it sends a command queued for replay again, in seconds. The
   * retry runner polls for due entries once a minute ({@code app.dead-letter.poll-interval}) and an
   * entry is due after the policy's initial delay, so a send before then finds the entry still
   * queued and gains nothing; waiting for the replay applies the command as a send under the same
   * key does.
   */
  public static final int QUEUED_RETRY_AFTER_SECONDS = 60;

  /** What refused the command, or what happens to it now; the body's {@code reason}. */
  public enum Reason {
    CIRCUIT_BREAKER_OPEN,
    COMMAND_BUS_OVERLOADED,
    COMMAND_BUS_CLOSED,
    AGGREGATE_LOCK_UNAVAILABLE,
    AGGREGATE_VERSION_CONFLICT,
    QUEUED_FOR_REPLAY,
    AWAITING_OPERATOR
  }

  /**
   * The answer {@code failure} gets, or empty when it is none of these: a failure the app answers
   * otherwise. A dead-lettered command is told apart before its cause is looked at: a lock timeout
   * that left an entry is pending, not refused.
   *
   * @param failure what the command bus threw
   */
  public static Optional<CommandRefusal> of(Throwable failure) {
    return switch (failure) {
      case CommandDeadLetteredException deadLettered -> Optional.of(pending(deadLettered));
      case CircuitBreakerOpenException _ ->
          refusal(
              Reason.CIRCUIT_BREAKER_OPEN,
              "The command bus refuses commands while its circuit breaker is open.");
      case CommandBusOverloadedException _ ->
          refusal(Reason.COMMAND_BUS_OVERLOADED, "The command bus admits no more commands now.");
      case CommandBusClosedException _ ->
          refusal(
              Reason.COMMAND_BUS_CLOSED,
              "The application is shutting down and admits no more commands.");
      case LockException _ ->
          refusal(
              Reason.AGGREGATE_LOCK_UNAVAILABLE,
              "The aggregate's lock could not be taken in time.");
      case OptimisticLockException _ ->
          refusal(
              Reason.AGGREGATE_VERSION_CONFLICT,
              "The aggregate changed while the command ran; nothing was written.");
      case null, default -> Optional.empty();
    };
  }

  /**
   * The HTTP status: {@code 500 Internal Server Error} for a command that awaits an operator,
   * {@code 503 Service Unavailable} for every other answer.
   */
  public int status() {
    return reason == Reason.AWAITING_OPERATOR ? 500 : 503;
  }

  /**
   * Whether the client may send the request again: the answer then carries {@code Retry-After}
   * ({@link #retryAfterSeconds()}). A command that awaits an operator is not sent again.
   */
  public boolean retryLater() {
    return status() == 503;
  }

  /**
   * The answer's {@code Retry-After}, in seconds, when {@link #retryLater()}: {@value
   * #QUEUED_RETRY_AFTER_SECONDS} for a command queued for replay, {@value #RETRY_AFTER_SECONDS} for
   * a refusal.
   */
  public int retryAfterSeconds() {
    return reason == Reason.QUEUED_FOR_REPLAY ? QUEUED_RETRY_AFTER_SECONDS : RETRY_AFTER_SECONDS;
  }

  /**
   * The JSON body: {@code reason}, then {@code commandId} when there is an entry, {@code message}.
   */
  public Map<String, String> body() {
    Map<String, String> body = new LinkedHashMap<>();
    body.put("reason", reason.name());
    if (commandId != null) {
      body.put("commandId", commandId);
    }
    body.put("message", message);
    return body;
  }

  /** The answer to a dead-lettered command, by what happens to its entry. */
  private static CommandRefusal pending(CommandDeadLetteredException deadLettered) {
    String commandId = deadLettered.commandId().value();
    return switch (deadLettered.pendingOutcome()) {
      case QUEUED_FOR_REPLAY ->
          new CommandRefusal(
              Reason.QUEUED_FOR_REPLAY,
              "The command is not applied yet: it is queued for a replay under its Idempotency-Key."
                  + " Wait for the replay, or send it again with the same key; a new key is a new"
                  + " operation.",
              commandId);
      // The framework may add outcomes in a minor release: one this code does not know waits for
      // an operator, the answer that never invites a second send of the command.
      default ->
          new CommandRefusal(
              Reason.AWAITING_OPERATOR,
              "The command failed and is recorded for an operator, who replays or discards it: it"
                  + " ran without a key, or its entry's replays are used up or it is older than the"
                  + " inbox window. Do not send it again until then.",
              commandId);
    };
  }

  private static Optional<CommandRefusal> refusal(Reason reason, String message) {
    return Optional.of(new CommandRefusal(reason, message, null));
  }
}
```

`GlobalExceptionHandler` maps the new type in the handler of Chapter 12, which now takes its status from the refusal and sends `Retry-After` only when the client may send the request again. Spring picks a handler by the thrown type before it looks at the cause, so the dead-lettered command reaches this handler as itself:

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

The Quarkus and Micronaut apps answer the same: JAX-RS and Micronaut pick a mapper by the thrown type, so each app has one more, `CommandDeadLettered`, nested in `CommandRefusalExceptionMappers` and `CommandRefusalExceptionHandlers`; a lock timeout or a version conflict that the bus dead-lettered reaches it, not the lock's mapper. `CommandRefusalStatusIT` in each app sends a keyed and an unkeyed stock adjustment while the product's lock is held, and again while every append meets a version conflict, and checks the two answers and the entries they name; with the entry's write refused as well, the version conflict reaches the caller as itself, `AGGREGATE_VERSION_CONFLICT`. `DeadLetterReplayPolicyIT` checks the answer to every adjustment it dead-letters.

The frontend's Adjust and Receive Shipment dialogs of Admin → Inventory keep the key of a change until it is answered for good, and say that a `QUEUED_FOR_REPLAY` change will be applied (Chapter 16). `IdempotencyKeyIT` in each app checks the rules above.

### Step 3c: The names that stored data carries

A dead-letter entry is read back by a name, and it is not the only stored row that is. Three kinds of name outlive the release that wrote them, and each is chosen once, in one place:

- **Event and snapshot state names** — the `event_type` of every event and the state name of every snapshot. The event type registry gives them (Chapter 2, Chapter 8).
- **Command names** — the `command_type` of the command inbox (Chapter 11), of `dead_letter_queue` (Step 2) and of `audit_log` (Chapter 10). The command bus gives each command its name once, when it is built, and that one string is what every record of the command carries: the inbox row, the dead-letter entry, the audit row, the `ctx.commandType()` an interceptor reads, the `command.type` tag of the command metrics and the `command/<name>` span (Chapter 15). By default a command's name is its simple class name, `ShipOrder` for `OrderCommand.ShipOrder`, for every concrete command of the five sealed roots the bus routes; the bus logs the names it uses at `INFO` when it is built. Two commands of one simple name in two roots would make the bus refuse to be built, with a message that says which of the two to give a name of its own; the demo's 21 commands have 21 different simple names.
- **The saga's name** — `order-fulfillment`, what `OrderFulfillmentSaga.sagaType()` declares (Chapter 11, Step 3). The saga's rows in `saga_state`, its entries in `saga_dead_letters`, the idempotency keys of its commands (`saga:order-fulfillment:fulfillment-o-100:<offset>:<index>` for a forward command, `saga:order-fulfillment:fulfillment-o-100:episode:<version>:comp:<index>` for a compensation), its correlation id `streamrune:saga:order-fulfillment:fulfillment-o-100`, its lease `saga:order-fulfillment` and the `sagaOrigin` in the metadata of every event it causes carry it.

**Renaming a class keeps the stored names when you pin them.** Moving a command class to another package changes nothing. Renaming it changes its default name: a `ShipOrder` renamed to `DispatchOrder` would be written as `DispatchOrder`, and the inbox rows and dead-letter entries stored under `ShipOrder` would have no command to answer to them — an entry waits in the queue as `UNKNOWN_COMMAND_TYPE`. Pin the name as stored, the old name and not the old class, and give the names to the command bus:

```java
VirtualThreadCommandBus.builder()
    // ...
    .commandNames(
        CommandNames.builder()
            // The class was renamed; the command keeps the name its rows are stored under.
            .name("ShipOrder", OrderCommand.DispatchOrder.class)
            .build())
```

The Spring app builds its command bus itself, so the names go to that builder; in the Quarkus and Micronaut apps the framework builds the bus, and a `CommandNames` bean is what it takes. Renaming or moving `OrderFulfillmentSaga` or `OrderFulfillmentState` changes nothing stored: the saga's name is what `sagaType()` returns, not a class name. Changing a name itself — a command's or the saga's — while rows are stored under it takes more than one release, and the framework's guide page [Event, command and saga names](https://github.com/StreamRune/streamrune/blob/main/docs/guide/advanced/type-names.md) gives the steps: an alias for a command name, a drain and a switch for a saga's.

**A test holds the names.** Each of the three apps compares every name it writes with `src/test/resources/stored-names.txt`, a file the repository commits, through the test kit's `StoredNamesAssertion` (in `streamrune-test`, which `spring-app`'s test classpath has from Chapter 1). The test and the file are in the demo's repository, not in the listings: the test builds the configuration's command bus with mocked stores, and its parameters change with every chapter. Read them at `spring-app/src/test/java/org/streamrune/ecommerce/spring/config/StoredNamesTest.java` and `spring-app/src/test/resources/stored-names.txt`. The core of such a test is one assertion:

```java
StoredNamesAssertion.of(Path.of("src/test/resources/stored-names.txt"))
    .commands(commandBus.commandTypes())
    .events(eventTypeRegistry)
    .sagas(List.of(new OrderFulfillmentSaga()))
    .assertMatches();
```

The command names are read from the command bus the application builds, with whatever names it is given: `StoredNamesTest` builds the Spring app's bus through `StreamRuneConfig.commandBus(...)`, and `StoredCommandNamesIT` takes the bus the framework builds in the running Quarkus or Micronaut app, a `CommandNames` bean included. The event, state and saga names come from the event type registry and the saga (`StoredNamesTest`). The notifications service pins its own names the same way (`StoredNamesIT`). The file holds one name per line with its kind in front, `command`, `event`, `state` or `saga`; lines starting with `#` are comments. An excerpt (the demo's file has 56 lines):

```text
command AdjustInventory
command CancelOrder
...
event CustomerForgotten
...
state CustomerState
...
saga order-fulfillment
```

A rename without a pin fails it, and its message gives the line that keeps the stored name. A new command, event or saga fails it as well, until its line is added: a name enters the file when it is first written. To write the file for your own project, start with an empty one: the first run fails and names every missing line, or `StoredNamesAssertion.render()` gives the whole file for the registries as they are.

**The framework checks the saga's name at startup too.** The Spring, Quarkus and Micronaut integrations refuse to start an application while the saga store holds sagas that have not ended, or saga dead letters, under a name no saga runner of the application drives — the rows a renamed `sagaType()` would strand — unless another process holds that saga's lease live or `streamrune.saga.other-service-types` lists the name as one another service drives. The `relay.saga-types` block of the health component (Chapter 15) turns `DEGRADED` and names such a saga when the process that drove it stops.

### Step 4: Configure `ProjectionErrorStrategy.DLQ` per projection (optional production hardening)

> **The real demo's `MultiProjectionRunner` does not use `PostgresProjectionDeadLetterStore`.** All four projections use the default error strategy (`HALT`). The per-projection DLQ wiring below is an optional production hardening step — include it in your project if you want failed event batches stored durably instead of halting the projection.

The error strategy is set **per registration**: it is the third argument of the five-argument `register` overload the runner has used since Chapter 5 — name, projection, error strategy, delivery mode, checkpoint target. To enable DLQ for the orders projection, give the `projectionRunner` bean a `PostgresProjectionDeadLetterStore projectionDlq` parameter, hand it to the builder, and register the orders projection with `ProjectionErrorStrategy.DLQ` instead of `HALT`. The lines of the builder that change:

```java
.deadLetterStore(projectionDlq) // required when any registration uses DLQ
.register(
    ProjectionName.of("orders"),
    new CacheAwareProjection(orderProjection, cacheInvalidator),
    ProjectionErrorStrategy.DLQ,
    ProjectionDeliveryMode.TRANSACTIONAL_LOCAL,
    readModelStore.checkpointTarget())
```

Two things to note:

- **`deadLetterStore` on the builder is shared** across all registrations that use `DLQ` strategy. The builder validates at `build()` time that a `deadLetterStore` is supplied whenever any registration requests `DLQ` — it throws `IllegalArgumentException` otherwise.
- **If you are not using DLQ**, omit the `projectionDlq` parameter and the `.deadLetterStore(...)` call and leave every `register` call on `ProjectionErrorStrategy.HALT` (as in Chapters 5–13).

When `orderProjection.process(batch)` throws, the internal runner writes a `ProjectionDeadLetterEntry` containing the projection name, the offset range of the failed batch, the exception class, the exception message, and the timestamp — then continues processing the next batch. The other three projections are unaffected.

### Step 5: Extend `AdminController` with Dead-Letter and Outbox Endpoints

`AdminController` was created in Chapter 12 with only the circuit-breaker endpoint and the payment gateway's two switches. Now that both `DeadLetterQueue` and `OutboxStore` beans exist, extend it to add the dead-letter and outbox endpoints. Step 5b below adds a further round of saga dead-letter endpoints once the `SagaDeadLetterReplayer` bean exists.

Replace the existing `AdminController` with the full version:

```java
package org.streamrune.ecommerce.spring.controller;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;
import org.streamrune.core.DeadLetterQueue;
import org.streamrune.core.audit.AuditEntry;
import org.streamrune.core.audit.AuditOutcome;
import org.streamrune.core.outbox.OutboxEntry;
import org.streamrune.core.outbox.OutboxEntryId;
import org.streamrune.core.outbox.OutboxStatus;
import org.streamrune.core.outbox.OutboxStore;
import org.streamrune.core.saga.SagaDeadLetterStore;
import org.streamrune.core.saga.SagaId;
import org.streamrune.core.saga.SagaStatus;
import org.streamrune.core.saga.SagaStore;
import org.streamrune.core.types.CommandId;
import org.streamrune.core.types.GlobalOffset;
import org.streamrune.ecommerce.commands.saga.OrderFulfillmentSaga;
import org.streamrune.ecommerce.queries.access.OwnerOrAdminAccess;
import org.streamrune.ecommerce.spring.config.PaymentGatewayCircuitBreaker;
import org.streamrune.ecommerce.spring.config.PaymentGatewaySimulator;
import org.streamrune.postgres.PostgresAuditStore;
import org.streamrune.runtime.CircuitBreakerCommandInterceptor;
import org.streamrune.runtime.DeadLetterRetryRunner;
import org.streamrune.runtime.OutboxFailedReplayer;
import org.streamrune.runtime.SagaDeadLetterReplayer;

@RestController
@RequestMapping("/api/admin")
public class AdminController {

  /**
   * What the operator does with an entry the runner refused: look at the command's effect, then
   * replay it ({@code ?force=true}) or discard it ({@code DELETE /api/admin/dead-letters/{id}}).
   */
  private static final String REMEDY =
      " Check whether its effect is present: if it is missing, retry with ?force=true; if it is"
          + " present, discard the entry (DELETE /api/admin/dead-letters/{id}).";

  private static final String NOT_DEDUPLICATED_MESSAGE =
      "The command ran without an idempotency key: if its caller already retried it, a replay"
          + " applies it twice."
          + REMEDY;

  private static final String STALE_REPLAY_MESSAGE =
      "The entry is older than the command-inbox retention window, so a replay may not be"
          + " deduplicated."
          + REMEDY;

  /**
   * Why an entry is {@code NOT_ROUTED}: the command bus of this backend names the command and no
   * decider of it handles the command, so a retry here cannot run it.
   */
  private static final String NOT_ROUTED_MESSAGE =
      "No decider of this backend's command bus handles the entry's command: another command bus"
          + " of the application dead-lettered it, and the dead-letter runner on that bus replays"
          + " it. A retry here does not run it, with or without ?force=true.";

  /**
   * Why a replay is {@code NOT_COUNTED}: it ended for a cause outside the command. The framework
   * does not say which one in the outcome; its log line does.
   */
  private static final String NOT_COUNTED_MESSAGE =
      "The replay ended for a cause outside the command, so no attempt was counted and the entry"
          + " stays: the circuit breaker is open, an interceptor refused the command, the key store"
          + " did not answer, the database failed for a moment, or the stored command has a field"
          + " this release does not know. The backend's log names the cause. Retry once it is over.";

  private final CircuitBreakerCommandInterceptor circuitBreaker;
  private final PaymentGatewayCircuitBreaker paymentGatewayCircuitBreaker;
  private final PaymentGatewaySimulator paymentGateway;
  private final DeadLetterQueue deadLetterQueue;
  private final DeadLetterRetryRunner deadLetterRetryRunner;
  private final OutboxStore outboxStore;
  private final SagaDeadLetterStore sagaDeadLetterStore;
  private final SagaStore sagaStore;
  private final SagaDeadLetterReplayer sagaDeadLetterReplayer;
  private final ObjectProvider<OutboxFailedReplayer> outboxFailedReplayer;
  private final PostgresAuditStore auditStore;

  public AdminController(
      CircuitBreakerCommandInterceptor circuitBreaker,
      PaymentGatewayCircuitBreaker paymentGatewayCircuitBreaker,
      PaymentGatewaySimulator paymentGateway,
      DeadLetterQueue deadLetterQueue,
      DeadLetterRetryRunner deadLetterRetryRunner,
      OutboxStore outboxStore,
      SagaDeadLetterStore sagaDeadLetterStore,
      SagaStore sagaStore,
      SagaDeadLetterReplayer sagaDeadLetterReplayer,
      ObjectProvider<OutboxFailedReplayer> outboxFailedReplayer,
      PostgresAuditStore auditStore) {
    this.circuitBreaker = circuitBreaker;
    this.paymentGatewayCircuitBreaker = paymentGatewayCircuitBreaker;
    this.paymentGateway = paymentGateway;
    this.deadLetterQueue = deadLetterQueue;
    this.deadLetterRetryRunner = deadLetterRetryRunner;
    this.outboxStore = outboxStore;
    this.sagaDeadLetterStore = sagaDeadLetterStore;
    this.sagaStore = sagaStore;
    this.sagaDeadLetterReplayer = sagaDeadLetterReplayer;
    this.outboxFailedReplayer = outboxFailedReplayer;
    this.auditStore = auditStore;
  }

  @GetMapping("/circuit-breaker")
  public Map<String, Object> circuitBreakerState() {
    requireAdmin();
    // "state" = the command-bus breaker; "paymentGateway" = the breaker around the payment gateway
    // call, which is the one the payment-failure toggle exercises.
    return Map.of(
        "state", circuitBreaker.circuitState(),
        "paymentGateway", paymentGatewayCircuitBreaker.state().name());
  }

  @GetMapping("/dead-letters")
  public List<DeadLetterQueue.DeadLetterEntry> listDeadLetters(
      @RequestParam(defaultValue = "50") int limit) {
    requireAdmin();
    return deadLetterQueue.read(limit);
  }

  @PostMapping("/dead-letters/{id}/retry")
  public ResponseEntity<Map<String, String>> retryDeadLetter(
      @PathVariable String id, @RequestParam(defaultValue = "false") boolean force) {
    requireAdmin();
    // Re-dispatch the dead-lettered command through the bus (under DLQ_REPLAY + its original
    // request context); discarded on success, attempt count bumped when the command fails again. A
    // replay the inbox cannot deduplicate waits for the operator's ?force=true. A forced replay is
    // audited first: if the audit write fails, nothing is replayed.
    var commandId = new CommandId(id);
    if (force) {
      var entry = deadLetterQueue.find(commandId);
      if (entry.isEmpty()) {
        return ResponseEntity.notFound().build();
      }
      auditOperatorDecision("DLQ_FORCED_REPLAY", entry.get());
    }
    var outcome = deadLetterRetryRunner.retry(commandId, force);
    return retryAnswer(outcome);
  }

  /**
   * The answer to a retry: its outcome, with the reason when the operator has to decide or cannot
   * replay the entry here.
   */
  static ResponseEntity<Map<String, String>> retryAnswer(
      DeadLetterRetryRunner.RetryOutcome outcome) {
    return switch (outcome) {
      case REPLAYED -> ResponseEntity.ok(Map.of("outcome", outcome.name()));
      case NOT_FOUND -> ResponseEntity.notFound().build();
      case NOT_DEDUPLICATED ->
          ResponseEntity.status(HttpStatus.CONFLICT)
              .body(Map.of("outcome", outcome.name(), "message", NOT_DEDUPLICATED_MESSAGE));
      case STALE_REPLAY_BLOCKED ->
          ResponseEntity.status(HttpStatus.CONFLICT)
              .body(Map.of("outcome", outcome.name(), "message", STALE_REPLAY_MESSAGE));
      // Nothing ran and the entry keeps its attempt count, so the operator tries again later: the
      // bus admits no more work (ADMISSION_REFUSED), this replica's code reads the command's
      // aggregate at an older event schema than one it holds, during a rolling deployment
      // (READER_BEHIND), or no command of this replica's release answers to the entry's stored
      // command name: an entry a newer release stored, or a command class renamed without keeping
      // its stored name (UNKNOWN_COMMAND_TYPE).
      case ADMISSION_REFUSED, READER_BEHIND, UNKNOWN_COMMAND_TYPE ->
          ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
              .header("Retry-After", "5")
              .body(Map.of("outcome", outcome.name()));
      // The replay ended for a cause outside the command: an open circuit breaker, an interceptor
      // that refused it, a key store that did not answer, a database that failed for a moment, a
      // stored field this release does not know (NOT_COUNTED). The entry keeps its attempt count
      // and can be replayed once the
      // cause is over, so this is a 503 too, with the reason.
      case NOT_COUNTED ->
          ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
              .header("Retry-After", "5")
              .body(Map.of("outcome", outcome.name(), "message", NOT_COUNTED_MESSAGE));
      // The command bus names the command and routes it to no decider: another bus of the
      // application dead-lettered it, and a retry here never runs it, so the answer is not a 503
      // to retry later, and not a 409, which asks the operator for a forced replay that cannot
      // help either (NOT_ROUTED). Nothing ran and the entry keeps its attempt count.
      case NOT_ROUTED ->
          ResponseEntity.status(422)
              .body(Map.of("outcome", outcome.name(), "message", NOT_ROUTED_MESSAGE));
      case FAILED ->
          ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
              .body(Map.of("outcome", outcome.name()));
      // The framework may add outcomes in a minor release: one this code does not know is answered
      // as a failure, 500 with its name, so the operator sees that the replay did not succeed.
      default ->
          ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
              .body(Map.of("outcome", outcome.name()));
    };
  }

  /**
   * Discards a dead-letter entry whose effect is present: the command already ran (its caller
   * retried it), so a replay would apply it a second time. {@code 404} when no entry exists. The
   * decision is audited ({@code DLQ_DISCARDED}) before the entry is removed.
   */
  @DeleteMapping("/dead-letters/{id}")
  public ResponseEntity<Map<String, String>> discardDeadLetter(@PathVariable String id) {
    requireAdmin();
    var commandId = new CommandId(id);
    var entry = deadLetterQueue.find(commandId);
    if (entry.isEmpty()) {
      return ResponseEntity.notFound().build();
    }
    auditOperatorDecision("DLQ_DISCARDED", entry.get());
    deadLetterQueue.discard(commandId);
    return ResponseEntity.ok(Map.of("outcome", "DISCARDED"));
  }

  /**
   * Records an operator's decision about a dead-letter entry in the audit log ({@code audit_log},
   * beside the command's own rows): {@code DLQ_FORCED_REPLAY} or {@code DLQ_DISCARDED}, the entry's
   * command id and stream, and the operator. The row is written before the decision is acted on, so
   * it is the durable record of it: an audit write that fails throws, and nothing is replayed or
   * discarded. The outcome of a forced replay shows elsewhere — a replayed entry is gone and its
   * command has an audit row of its own, a failed one is still listed.
   */
  private void auditOperatorDecision(String decision, DeadLetterQueue.DeadLetterEntry entry) {
    var caller = RequestCaller.current();
    var stream = entry.streamId();
    auditStore.save(
        new AuditEntry(
            entry.commandId(),
            decision,
            stream == null ? null : stream.aggregateType(),
            stream == null ? null : stream.aggregateId(),
            caller.userId(),
            Instant.now(),
            AuditOutcome.SUCCESS,
            null,
            0,
            caller.correlationId()));
  }

  /** Read-only listing: findByStatus never claims; loadPending did — it stalled delivery. */
  @GetMapping("/outbox")
  public List<OutboxEntry> listOutboxEntries(@RequestParam(defaultValue = "50") int limit) {
    requireAdmin();
    return outboxStore.findByStatus(OutboxStatus.PENDING, limit);
  }

  /**
   * Unresolved FAILED entries, oldest first. On this STRICT channel each one blocks its aggregate.
   */
  @GetMapping("/outbox/failed")
  public List<OutboxEntry> listFailedOutboxEntries(@RequestParam(defaultValue = "50") int limit) {
    requireAdmin();
    return outboxStore.findByStatus(OutboxStatus.FAILED, limit);
  }

  /**
   * Replays one FAILED entry to PENDING at its original position (delivered before its successors).
   */
  @PostMapping("/outbox/failed/{id}/replay")
  public Map<String, String> replayFailedOutboxEntry(@PathVariable String id) {
    requireAdmin();
    var outcome = replayer().replay(OutboxEntryId.of(id));
    return Map.of("outcome", outcome.name());
  }

  public record SkipRequest(String reason) {}

  /**
   * Skips one FAILED entry: it will never be delivered; the row records who, when and why, and the
   * aggregate's later entries are claimable on the next poll. {@code skippedBy} is the request
   * identity the framework filter resolved ({@code X-User-Id} in this demo's trusted-gateway mode)
   * — never a header this controller reads itself. An ADMIN always has one: {@code requireAdmin()}
   * refuses a caller without an identity.
   */
  @PostMapping("/outbox/failed/{id}/skip")
  public Map<String, String> skipFailedOutboxEntry(
      @PathVariable String id, @RequestBody SkipRequest request) {
    requireAdmin();
    String by = currentUserId();
    if (request.reason() == null || request.reason().isBlank()) {
      throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "reason is required");
    }
    var outcome = replayer().skip(OutboxEntryId.of(id), by, request.reason());
    return Map.of("outcome", outcome.name());
  }

  private OutboxFailedReplayer replayer() {
    OutboxFailedReplayer r = outboxFailedReplayer.getIfAvailable();
    if (r == null) {
      throw new ResponseStatusException(
          HttpStatus.SERVICE_UNAVAILABLE, "outbox disabled (streamrune.outbox.enabled=false)");
    }
    return r;
  }

  /** The request identity: the ADMIN who is calling, once {@code requireAdmin()} has passed. */
  private static String currentUserId() {
    return OwnerOrAdminAccess.identityOf(RequestCaller.current());
  }

  /**
   * Answers {@code 403} unless the caller is an ADMIN: a caller with an identity whose request
   * carries the ADMIN role ({@code OwnerOrAdminAccess#isAdmin}, the demo's one definition of it).
   * Every route of this controller but {@code /health} asks: the reads show operational state and,
   * in the dead-letter and outbox lists, payloads of other people's commands and events.
   *
   * <p>DEMO SHORTCUT, the gateway stand-in ch. 9 describes: the identity and the role are whatever
   * the client sent in X-User-Id and X-User-Role (the framework filter puts them into the request
   * context). They are checked here so the tutorial does not model an admin surface anyone can
   * call; a real deployment authenticates.
   */
  private static void requireAdmin() {
    OwnerOrAdminAccess.requireAdmin(RequestCaller.current());
  }

  /**
   * Lists quarantined saga dead-letter entries (poison events that could not be processed by the
   * order-fulfillment saga — a routing method that throws ({@code extractSagaId}, {@code
   * correlateByEventData}) or an exception in the saga's own logic). Mapped to a JSON-friendly
   * shape since {@code SagaDeadLetterEntry} carries value-object fields; the offending event's
   * payload is never included here — see {@code eventOffset} and read {@code event_stream} directly
   * if inspection is needed (see {@link SagaDeadLetterStore} javadoc).
   */
  @GetMapping("/saga-dead-letters")
  public List<Map<String, Object>> listSagaDeadLetters(
      @RequestParam(defaultValue = "50") int limit) {
    requireAdmin();
    return sagaDeadLetterStore.findAll(limit).stream().map(this::toJson).toList();
  }

  /** Maps a {@code SagaDeadLetterEntry} to a JSON-friendly shape for the admin API. */
  private Map<String, Object> toJson(SagaDeadLetterStore.SagaDeadLetterEntry entry) {
    var json = new LinkedHashMap<String, Object>();
    json.put("sagaId", entry.sagaId() == null ? null : entry.sagaId().value());
    json.put("sagaType", entry.sagaType().value());
    json.put("eventOffset", entry.eventOffset().value());
    json.put("eventType", entry.eventType().value());
    json.put("errorType", entry.errorType());
    json.put("errorMessage", entry.errorMessage());
    json.put("faultedAt", entry.faultedAt().toString());
    return json;
  }

  /**
   * Lists the ids of order-fulfillment sagas in {@code FAULTED} status, newest first. That covers
   * both kinds of fault: a saga a poison event faulted, which owns dead-letter entries ({@code
   * /saga-dead-letters/replay-all} drains them), and a compensation faulted without an entry — the
   * compensation retry sweeper gave up on it ({@code /sagas/faulted/resume} resumes it).
   */
  @GetMapping("/sagas/faulted")
  public List<String> listFaultedSagas(@RequestParam(defaultValue = "50") int limit) {
    requireAdmin();
    return sagaStore
        .findByStatus(OrderFulfillmentSaga.SAGA_TYPE, SagaStatus.FAULTED, limit)
        .stream()
        .map(SagaId::value)
        .toList();
  }

  /**
   * Replays one quarantined saga dead-letter entry through {@link SagaDeadLetterReplayer#replay}:
   * the event is fed through the saga runner's normal step, against the saga row as it stands. The
   * replayer never un-faults a saga itself — a {@code FAULTED} row is cleared only by the fed
   * step's own successful write. Call it once the cause of the poison (an orchestrator bug) is
   * fixed and deployed; {@code /saga-dead-letters/replay-all} is the usual way to drain a saga,
   * because a single replay is refused while an older entry of the same saga is pending.
   *
   * <p>The response is {@code {"outcome": "<ReplayOutcome>"}}, any of the replayer's outcomes:
   * {@code REPLAYED}, {@code STILL_POISON}, {@code ENTRY_NOT_FOUND}, {@code EVENT_NOT_FOUND},
   * {@code STALE_REDRIVE_BLOCKED}, {@code STALE_COMPENSATION_BLOCKED}, {@code TARGET_PENDING},
   * {@code SAGA_ROW_PENDING} or {@code OLDER_ENTRY_PENDING}.
   *
   * @param sagaId the saga the entry is quarantined under, or omitted for an entry whose saga could
   *     never be identified
   * @param eventOffset the quarantined event's global offset
   * @param force lifts only the two key-age refusals, {@code STALE_REDRIVE_BLOCKED} and {@code
   *     STALE_COMPENSATION_BLOCKED}. Send it only after checking which of the saga's commands
   *     already executed: a forced replay may run a command whose deduplication key has expired a
   *     second time.
   */
  @PostMapping("/saga-dead-letters/replay")
  public Map<String, String> replaySagaDeadLetter(
      @RequestParam(required = false) String sagaId,
      @RequestParam long eventOffset,
      @RequestParam(defaultValue = "false") boolean force) {
    requireAdmin();
    var outcome =
        sagaDeadLetterReplayer.replay(
            sagaId == null ? null : SagaId.of(sagaId), GlobalOffset.of(eventOffset), force);
    return Map.of("outcome", outcome.name());
  }

  /**
   * Drains every quarantined entry of one saga through {@link SagaDeadLetterReplayer#replayAll},
   * oldest event first, and stops at the first entry it cannot feed (nothing is fed ahead of it).
   * The response lists one outcome per attempt in attempt order, as {@code {"outcomes": [...]}}; a
   * deferred entry that is fed later in the same drain appears twice. {@code force} has the meaning
   * it has for a single replay, for every entry of the drain.
   */
  @PostMapping("/saga-dead-letters/replay-all")
  public Map<String, List<String>> replayAllSagaDeadLetters(
      @RequestParam String sagaId, @RequestParam(defaultValue = "false") boolean force) {
    requireAdmin();
    var outcomes = sagaDeadLetterReplayer.replayAll(SagaId.of(sagaId), force);
    return Map.of("outcomes", outcomes.stream().map(Enum::name).toList());
  }

  /**
   * Resumes a compensation that was faulted without a dead-letter entry, through {@link
   * SagaDeadLetterReplayer#resumeFaulted}. The compensation retry sweeper faults a compensation it
   * has re-driven past {@code streamrune.saga.compensation-retry-give-up-after}; such a saga shows
   * in {@code GET /sagas/faulted} but has nothing to replay. The resume re-dispatches the
   * compensation under its original keys (a compensation that already executed deduplicates) and
   * only its final write clears the fault.
   *
   * <p>The response is {@code {"outcome": "<ResumeOutcome>"}}: {@code RESUMED}, {@code
   * STILL_POISON}, {@code NO_PROGRESS}, {@code STALE_COMPENSATION_BLOCKED}, {@code SAGA_NOT_FOUND},
   * {@code NOT_FAULTED}, {@code FORWARD_FAULT} (use {@code replay-all}) or {@code ENTRIES_PENDING}
   * (use {@code replay-all}). {@code force} lifts only {@code STALE_COMPENSATION_BLOCKED}, after
   * the operator has checked which compensations already executed.
   */
  @PostMapping("/sagas/faulted/resume")
  public Map<String, String> resumeFaultedSaga(
      @RequestParam String sagaId, @RequestParam(defaultValue = "false") boolean force) {
    requireAdmin();
    var outcome = sagaDeadLetterReplayer.resumeFaulted(SagaId.of(sagaId), force);
    return Map.of("outcome", outcome.name());
  }

  /**
   * Discards a quarantined saga dead-letter entry without replaying it (e.g. an operator has
   * manually resolved it out-of-band) via {@link SagaDeadLetterReplayer#discard}: the removal is
   * scoped to the order-fulfillment saga type, and once the saga's backlog is empty the replayer
   * releases its dead-letter shield, so the saga's live events are not held. Omit {@code sagaId}
   * for an entry whose saga could never be identified (a routing method threw); a {@code null} saga
   * id matches only such entries.
   */
  @DeleteMapping("/saga-dead-letters")
  public Map<String, Boolean> discardSagaDeadLetter(
      @RequestParam(required = false) String sagaId, @RequestParam long eventOffset) {
    requireAdmin();
    boolean discarded =
        sagaDeadLetterReplayer.discard(
            sagaId == null ? null : SagaId.of(sagaId), GlobalOffset.of(eventOffset));
    return Map.of("discarded", discarded);
  }

  @PostMapping("/payment-failure/toggle")
  public Map<String, Boolean> togglePaymentFailure() {
    requireAdmin();
    boolean current = paymentGateway.isFailureInjected();
    paymentGateway.setFailureInjected(!current);
    return Map.of("failureInjected", !current);
  }

  @GetMapping("/payment-failure")
  public Map<String, Boolean> paymentFailureState() {
    requireAdmin();
    return Map.of("failureInjected", paymentGateway.isFailureInjected());
  }

  /**
   * Switches the payment gateway's outage on or off. While it is on the gateway answers no call: a
   * new payment stays {@code PENDING} and its event is delivered again, the gateway breaker opens
   * after three calls without an answer, and the payments go through once it is off again.
   */
  @PostMapping("/payment-outage/toggle")
  public Map<String, Boolean> togglePaymentOutage() {
    requireAdmin();
    boolean current = paymentGateway.isOutage();
    paymentGateway.setOutage(!current);
    return Map.of("outage", !current);
  }

  @GetMapping("/payment-outage")
  public Map<String, Boolean> paymentOutageState() {
    requireAdmin();
    return Map.of("outage", paymentGateway.isOutage());
  }

  /** Open to every caller: the answer says that the application runs and nothing else. */
  @GetMapping("/health")
  public Map<String, String> health() {
    return Map.of("status", "UP");
  }
}
```

> The constructor also injects `PaymentGatewayCircuitBreaker` (from Chapter 12), so `/circuit-breaker` reports both the command-bus breaker (`state`) and the payment-gateway breaker (`paymentGateway`). It takes the outbox replayer as an `ObjectProvider<OutboxFailedReplayer>` rather than the replayer itself: the framework auto-configures `OutboxFailedReplayer` only while `streamrune.outbox.enabled` is `true`, so with the outbox switched off the controller still starts and the two outbox operations answer `503`.

`deadLetterQueue.read(limit)` returns entries ordered newest-first. Each `DeadLetterEntry` carries the original command payload as a JSON string, the command's name (`commandType`, Step 3), error details, the number of original attempts, and the number of DLQ retry attempts so far. The `/retry` endpoint **re-dispatches the command through the bus on demand**: it calls `deadLetterRetryRunner.retry(new CommandId(id), force)`, which loads the entry, reads its command name back as a class, deserializes its command, and executes it under a `DLQ_REPLAY` marker plus the entry's original request context (correlation id, user). A guarded command such as `ShipOrder` replays too: the replay has no request for `HeaderUserRoleResolver` to read the role from, so the framework does not repeat the role check, and the command, authorized once before it was dead-lettered, runs under the dead-letter-replay system principal as the recorded user, with a `WARN` naming it (Chapter 9 explains why the resolver declares `requiresRequestContext()`). On success the entry is discarded; when the command fails again its DLQ attempt count is incremented. The endpoint maps the runner's `RetryOutcome`:

| `RetryOutcome` | Answer | What it means |
|---|---|---|
| `REPLAYED` | `200 OK` | The command ran, or the inbox recognised its key; the entry is gone. |
| `NOT_FOUND` | `404 Not Found` | No entry has that id. |
| `NOT_DEDUPLICATED` | `409 Conflict` with a message | The command carries no idempotency key: if its caller already retried it, a replay applies it twice. |
| `STALE_REPLAY_BLOCKED` | `409 Conflict` with a message | A keyed entry older than the inbox window. |
| `ADMISSION_REFUSED` | `503` with `Retry-After: 5` | The command bus admits no more work. Nothing ran; the entry is unchanged. |
| `READER_BEHIND` | `503` with `Retry-After: 5` | This backend's code reads the command's aggregate at an older event schema than one the aggregate holds — a backend still on the previous release during a rolling deployment of an event-schema change. Nothing was appended, and the entry keeps its attempt count, so the deployment can neither exhaust nor discard it: only the time of its last replay changes, and it is replayed again after its backoff, by the schedule or a later retry, until a backend that reads the event runs it. |
| `UNKNOWN_COMMAND_TYPE` | `503` with `Retry-After: 5` | No command of this backend's release answers to the entry's stored command name: an entry a newer release stored, during a rolling deployment, or one of a command class renamed without keeping its stored name (Step 3c). Nothing ran, and the entry keeps its attempt count: it is replayed again after its backoff, until a backend whose release answers to the name runs it. `?force=true` changes nothing. |
| `NOT_ROUTED` | `422` with a message | The command bus names the entry's command and routes it to no decider: another command bus of the application, over the same dead-letter queue, dead-lettered it, and the dead-letter runner on that bus replays it. Nothing ran, and the entry keeps its attempt count. A retry here never runs it, so the answer is neither a `503` to try again later nor a `409` that asks for `?force=true`. The demo has one command bus per application, so its runner never answers this. |
| `NOT_COUNTED` | `503` with `Retry-After: 5` and a message | The replay ended for a cause outside the command: an open circuit breaker, an interceptor that refused it, a key store that did not answer, a database that failed for a moment, or a stored field this backend's release does not know. The message says that no attempt was counted and lists these causes; the backend's `WARN` line (`Not counting the DLQ replay of ...`) names the one it met. The entry keeps its attempt count and can be replayed once the cause is over. The demo keeps its dead letters in the same database as its events: while that database is down, the endpoint cannot read the entry and answers `500`, at the latest when the connection pool gives up (30 seconds in the Spring app), and the entry is unchanged. |
| `FAILED` | `500` | The command failed again; the entry's attempt count went up. |
| any outcome the framework adds later | `500` with the outcome's name | The `switch` ends in a `default` branch, because the framework may add outcomes in a minor release; nothing is assumed about what an unknown outcome did. |

Without `force` the endpoint refuses exactly what the schedule leaves alone, so a plain click is never the second execution the policy of Step 3 prevents. A keyed, fresh entry the endpoint replays at once, as the schedule would on its next poll.

**The operator's two ways out.** A `409` leaves the decision to the operator, who looks at the command's effect — for an inventory adjustment, whether the product's available units changed — and the message names both remedies. When the effect is missing, `?force=true` replays the entry, and the runner logs a `WARN` naming the operator. When it is present, the command already ran (its caller retried it), and `DELETE /api/admin/dead-letters/{id}` removes the entry through `deadLetterQueue.discard(commandId)`, so that nothing replays it; it answers `200 {"outcome": "DISCARDED"}`, or `404` when the entry is gone. Either way the entry leaves `streamrune.dlq.awaiting_operator`.

**The decision is audited before it is acted on.** `auditOperatorDecision` writes the decision into Chapter 10's `audit_log` (beside the command's own rows, shown by `GET /api/audit/commands`): command type `DLQ_FORCED_REPLAY` or `DLQ_DISCARDED`, the entry's command id and stream, and the operator. Both endpoints look the entry up first — that answers the `404` and supplies the stream — then write the row, and only then replay or discard. A row that cannot be written throws, so nothing is replayed or removed without its record; written afterwards, a crash or an audit store that is down for a moment would leave a second execution that names nobody. The row records the request, not its result: a forced replay that fails leaves the entry listed with one more attempt, and one that succeeds shows as the replayed command's own audit row. A `?force=true` for an entry the runner would have replayed anyway (a keyed, fresh one) is recorded too, because the operator asked for it. `DeadLetterReplayPolicyIT` makes the audit store refuse the row and checks that the entry is then neither replayed nor discarded.

**Try it: make a command fail.** A healthy application dead-letters nothing, so make the event store refuse one kind of event for a while, as the repository's `DeadLetterReplayPolicyIT` does: a trigger on `event_stream` that raises for every `InventoryAdjusted` of `p-1`:

```bash
docker compose exec -T postgres psql -U postgres -d streamrune_ecommerce <<'SQL'
CREATE OR REPLACE FUNCTION tutorial_refuse_adjust() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.aggregate_id = 'p-1' AND NEW.event_type = 'InventoryAdjusted' THEN
    RAISE EXCEPTION 'tutorial: adjustments of p-1 are refused';
  END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER tutorial_refuse_adjust BEFORE INSERT ON event_stream
  FOR EACH ROW EXECUTE FUNCTION tutorial_refuse_adjust();
SQL
```

Send one keyed and one unkeyed adjustment, and list the queue:

```bash
KEY=$(uuidgen)
curl -i -X POST http://localhost:8080/api/inventory/p-1/adjust \
  -H "X-User-Id: admin-1" -H "X-User-Role: ADMIN" -H "Idempotency-Key: $KEY" \
  -H "Content-Type: application/json" -d '{"quantityChange": 3, "reason": "recount"}'
# HTTP/1.1 503, Retry-After: 60, {"reason":"QUEUED_FOR_REPLAY","commandId":"...",...}

curl -i -X POST http://localhost:8080/api/inventory/p-1/adjust \
  -H "X-User-Id: admin-1" -H "X-User-Role: ADMIN" \
  -H "Content-Type: application/json" -d '{"quantityChange": 2, "reason": "recount"}'
# HTTP/1.1 500, {"reason":"AWAITING_OPERATOR","commandId":"...",...}

curl -s -H "X-User-Id: admin-1" -H "X-User-Role: ADMIN" http://localhost:8080/api/admin/dead-letters | jq .
```

The listing holds the two entries, with the `commandId`s of the two answers. Sending the keyed request again with the same `KEY` adds no entry. While the trigger is in place a replay fails as the commands did, so drop it first:

```bash
docker compose exec -T postgres psql -U postgres -d streamrune_ecommerce \
  -c "DROP TRIGGER tutorial_refuse_adjust ON event_stream; DROP FUNCTION tutorial_refuse_adjust();"
```

Now the keyed entry is replayed by the retry runner on its next poll (within about a minute), or at once by a plain `retry` of its `commandId`, which answers `REPLAYED`. The unkeyed one waits for you: a plain `retry` answers `409` (`NOT_DEDUPLICATED`), and the two ways out are below, with the unkeyed entry's `commandId` in place of `<commandId>`. Both leave a `DLQ_FORCED_REPLAY` or `DLQ_DISCARDED` row in `GET /api/audit/commands`.

**Failures count on the command-bus breaker.** A replay goes through the command bus, so its failures count like any other command's. The two failed sends count two; one more failure opens the breaker of Chapter 12 (three failures) — a `retry` you send while the trigger is still in place, or the runner's own replay of the keyed entry if its poll comes first. Then every command, a replay included, is refused for 30 seconds — a send answers `503 CIRCUIT_BREAKER_OPEN` and leaves no entry, and a `retry` answers `503` (`NOT_COUNTED`) with the reason and leaves the entry's attempt count as it is. `GET /api/admin/circuit-breaker` shows the breaker's `state`. Send the `retry` again after the 30 seconds: the breaker lets one command through as a probe, and closes when it succeeds.

```bash
# An unkeyed entry: 409 and the reason
curl -s -X POST -H "X-User-Id: admin-1" -H "X-User-Role: ADMIN" \
  http://localhost:8080/api/admin/dead-letters/<commandId>/retry
# Its effect is missing: replay it
curl -s -X POST -H "X-User-Id: admin-1" -H "X-User-Role: ADMIN" \
  "http://localhost:8080/api/admin/dead-letters/<commandId>/retry?force=true"
# Its effect is present: discard it instead
curl -s -X DELETE -H "X-User-Id: admin-1" -H "X-User-Role: ADMIN" \
  http://localhost:8080/api/admin/dead-letters/<commandId>
```

The `/outbox` endpoint lists `PENDING` entries with `outboxStore.findByStatus(OutboxStatus.PENDING, limit)`. It deliberately does **not** call `loadPending`: that method *claims* — it moves every returned row to `IN_PROGRESS` under the caller's lease, so an admin page refreshing the list would stall delivery of every listed aggregate for two minutes. `findByStatus` is read-only and safe while the relay polls.

`GET /api/admin/outbox/failed` lists the `FAILED` entries, oldest first — on the demo's strict channel each one is blocking its order, payment or product. Two mutating endpoints resolve them, both delegating to the framework's auto-configured `OutboxFailedReplayer`:

- `POST /api/admin/outbox/failed/{id}/replay` → `{"outcome":"REPLAYED"}` — the entry goes back to `PENDING` at its original position and is delivered before the entries that waited behind it. `NOT_FAILED` means someone already resolved it; `NOT_FOUND` means the id is unknown.
- `POST /api/admin/outbox/failed/{id}/skip` with `{"reason":"…"}` → `{"outcome":"SKIPPED"}` — the entry will never be delivered; the row records who, when and why, and the aggregate's later entries flow again. The **who** is `skippedBy`, and the controller does not read it from a header: it takes the user id the framework's request filter already resolved into `StreamRuneContext.CURRENT` — in this demo's trusted-gateway mode that is `X-User-Id` (Chapter 9) — exactly as `CustomerCommandController.currentRequesterId()` does for the GDPR audit. An `ADMIN` always has one: `requireAdmin()` refuses a caller without an identity before the handler reads it. `reason` is required.

**Every route of the controller but `/health` asks for an `ADMIN`.** `requireAdmin()` is the helper Chapter 12 gave the controller: it calls `OwnerOrAdminAccess.requireAdmin` (Chapter 9), which wants an identity and the `ADMIN` role — the `role` entry of the request context's baggage, the same entry `HeaderUserRoleResolver` reads, copied by the framework filter from `X-User-Role` — and answers `403` otherwise, also to `X-User-Role: ADMIN` without `X-User-Id`. It guards the operations — `dead-letters/{id}/retry`, `DELETE dead-letters/{id}`, the three saga recovery operations (`saga-dead-letters/replay`, `saga-dead-letters/replay-all`, `sagas/faulted/resume`), `DELETE saga-dead-letters`, `payment-failure/toggle`, `payment-outage/toggle` and the two new outbox operations — and the listings too: a dead-lettered command and an outbox entry carry the payload of somebody's command or event, and the saga listings name other people's orders. One route outside this controller flips the same switch as `payment-failure/toggle`: `SagaController`'s `POST /api/saga/fulfillments/{id}/inject-failure` shorthand (Chapter 11) calls `requireAdmin` too, so the payment-failure flag cannot be flipped without the role through either route. This is the same demo shortcut Chapter 9 is honest about: the role is whatever the client claims, so the check is a stand-in for the gateway that would authenticate the caller in a real deployment — without it the chapter would teach an admin surface that lets anyone read or drop a message. The frontend already sends `X-User-Role` on every call, so the Admin page keeps working when you pick the ADMIN persona.

Try it (the ids come from the `failed` listing). On a healthy application the listing is `[]`: an entry becomes `FAILED` only after the publisher refused that one message on every attempt of the retry ladder, ten by default (Chapter 13, *When delivery fails*), and the demo writes no message a publisher refuses, so the tutorial has no command that produces one. With an id that has no entry both operations answer `200 {"outcome":"NOT_FOUND"}`, not a `404` as the dead-letter `retry` does: the outcome is the replayer's answer, which the endpoint returns as it is. `reason` is required: an empty one is a `400`.

```bash
curl -s -H "X-User-Id: admin-1" -H "X-User-Role: ADMIN" "http://localhost:8080/api/admin/outbox/failed" | jq .
curl -s -X POST -H "X-User-Id: ops-1" -H "X-User-Role: ADMIN" -H "Content-Type: application/json" \
  -d '{"reason":"the consumer schema rejected the payload"}' \
  "http://localhost:8080/api/admin/outbox/failed/<entry-id>/skip"
# {"outcome":"SKIPPED"}
```

### Step 5b: Saga Dead-Letter Admin Endpoints

Chapter 11 introduced the `sagaDeadLetterStore` bean and explained that a poison saga event is quarantined in `saga_dead_letters` with the saga marked `FAULTED`. Without them, the only way to find a `FAULTED` saga or inspect its quarantine reason is a direct database query. The saga endpoints of the controller above close that gap — two listings (`listSagaDeadLetters`, `listFaultedSagas`), three recovery operations (`replayAllSagaDeadLetters`, `replaySagaDeadLetter`, `resumeFaultedSaga`) and `discardSagaDeadLetter` — on top of a new `SagaDeadLetterReplayer` bean added to `StreamRuneConfig` next to `orderFulfillmentSagaRunner`:

```java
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
```

`ObjectProvider` and `StreamRuneProperties` are imported since Chapter 11; `SagaDeadLetterReplayer` and `StreamRuneMetrics` come with the `org.streamrune.runtime.*` and `org.streamrune.core.*` wildcards. That is the last change to `StreamRuneConfig` in this chapter. The whole class:

<details>
<summary><code>StreamRuneConfig.java</code> at the end of Chapter 14</summary>

```java
package org.streamrune.ecommerce.spring.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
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
import org.streamrune.ecommerce.queries.query.ComplianceReportQuery;
import org.streamrune.ecommerce.queries.query.ListProducts;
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
   * Spring closes with it.
   */
  @Bean(destroyMethod = "close")
  public PgAdvisoryLocker aggregateLocker(
      @Value("${spring.datasource.url}") String url,
      @Value("${spring.datasource.username}") String username,
      @Value("${spring.datasource.password}") String password,
      @Value("${spring.datasource.hikari.maximum-pool-size:10}") int applicationPoolSize) {
    return PgAdvisoryLocker.withDedicatedPool(url, username, password, applicationPoolSize);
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
      StreamRuneProperties properties) {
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
   * role}.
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
      ObjectProvider<SubscriptionHealthContributor> health) {
    var runner =
        MultiProjectionRunner.builder()
            .eventStore(eventStore)
            .subscriptionConfig(projectionPolling(properties))
            .appendSignal(appendSignal)
            .leadership(leadership.getIfAvailable(() -> SubscriptionLeadership.NOOP))
            .healthContributor(health.getIfAvailable(() -> SubscriptionHealthContributor.NOOP))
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
   * The customer and order read models as one caller may see them: an authenticated {@code ADMIN}
   * or the owner, the rule of {@code OwnerOrAdminAccess}. The customer and order controllers answer
   * every read from it.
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
   */
  @Bean
  public SagaRunner<?> orderFulfillmentSagaRunner(
      OrderFulfillmentSaga orderFulfillmentSaga,
      PostgresSagaStore sagaStore,
      VirtualThreadCommandBus commandBus,
      PostgresSagaDeadLetterStore sagaDeadLetterStore,
      ObjectProvider<StreamRuneMetrics> metrics,
      ObjectProvider<SubscriptionLeadership> leadership) {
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
   * STANDBY}.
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
      ObjectProvider<SubscriptionHealthContributor> health) {
    var subscription =
        PollingEventSubscription.builder()
            .subscriptionName(SubscriptionName.of("order-fulfillment-saga"))
            .eventStore(eventStore)
            .offsetStore(offsetStore)
            .config(SubscriptionConfig.pollingOnly(Duration.ofMillis(500)))
            .sagaRunner(orderFulfillmentSagaRunner)
            .startAt(StartPosition.BEGINNING)
            .healthContributor(health.getIfAvailable(() -> SubscriptionHealthContributor.NOOP))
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
      ObjectProvider<SubscriptionHealthContributor> health) {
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
      ObjectProvider<SubscriptionHealthContributor> health) {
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
      ObjectProvider<SubscriptionHealthContributor> health) {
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
            .build();
    subscription.start();
    return subscription;
  }
}
```

</details>

There is deliberately no polling runner behind this bean — poison failures are deterministic orchestrator bugs that only resolve once a fix is deployed, so recovery is always operator-triggered. The replayer reuses the same `orderFulfillmentSagaRunner` + stores + event store the live saga subscription uses, so a replayed event is fed through the identical orchestrator path (poison guard included).

**Why `inboxRetentionMaxAge` is not optional.** Every command a saga dispatches carries an idempotency key, and the command inbox recognises a repeated key (Chapter 11, Step 6). The inbox keeps keys for `streamrune.inbox.retention-max-age` — 7 days unless you configure it — and then prunes them. Picture an order saga whose `CapturePayment` and `ReserveStock` committed before a bug faulted it. An operator replays on day 1, before the fix, and gets `STILL_POISON`; the fix ships on day 9. By then the two commands' keys are gone: a replay would dispatch them again, the inbox would not recognise them, and the customer would be charged twice. The replayer records when an entry's first replay started, and with the inbox window it refuses a re-drive whose first attempt is older than the window (`STALE_REDRIVE_BLOCKED`) — and likewise a faulted compensation whose episode is older (`STALE_COMPENSATION_BLOCKED`: a refund could run twice). Without the window both refusals are off, and nothing else guards the forward path. `properties.inbox().retentionMaxAge()` is the same value the inbox sweeper uses, so the two cannot drift apart. `metrics` counts every outcome (`streamrune.saga.replayed`, `streamrune.saga.resume_faulted`).

**The replayer never un-faults a saga.** It feeds the event through the saga runner's normal step against the row as it stands; a `FAULTED` row is cleared only by that step's own successful write, and a feed that poisons again re-records the fault.

**Two kinds of `FAULTED` saga.** `GET /api/admin/sagas/faulted` lists both:

- **A saga a poison event faulted.** It owns dead-letter entries: the poison event, and every later event of the saga, which the live runner holds behind the fault so that nothing is applied out of order. `replay-all` drains them.
- **A compensation faulted without an entry.** A compensation command that fails *transiently* — a store blip, an open circuit breaker — leaves the saga `COMPENSATING`, not `FAILED`. The compensation retry sweeper, which the Spring integration starts for every `SagaRunner` bean (that is why `orderFulfillmentSagaRunner` is a bean), re-drives it every `streamrune.saga.compensation-retry-interval` (10 s in the demo, one minute by default) under the same keys — with several backends, on the one whose saga subscription leads, since the sweeper follows the saga runner's lease (Chapter 11, Step 6); the admin endpoints below run on whichever backend receives the request. After `streamrune.saga.compensation-retry-give-up-after` (1 hour by default) it gives up and faults the saga, with no dead-letter entry, because there is no event to quarantine. `resume` runs that compensation again once the cause is fixed.

| Method | Path | Description |
|---|---|---|
| `GET` | `/api/admin/saga-dead-letters?limit=50` | Lists quarantined saga dead-letter entries, newest first. Each entry: `sagaId` (nullable), `sagaType`, `eventOffset`, `eventType`, `errorType`, `errorMessage`, `faultedAt`. |
| `GET` | `/api/admin/sagas/faulted?limit=50` | Lists the ids of order-fulfillment sagas in `FAULTED` status, both kinds. |
| `POST` | `/api/admin/saga-dead-letters/replay-all?sagaId=…` | Drains one saga's entries through `replayAll`, oldest event first, and stops at the first entry it cannot feed. Returns `{"outcomes": [...]}`, one outcome per attempt in attempt order. |
| `POST` | `/api/admin/saga-dead-letters/replay?sagaId=…&eventOffset=…` | Replays one entry through `replay`. Refused with `OLDER_ENTRY_PENDING` while an older entry of the same saga is pending. `sagaId` is omitted for an entry whose saga could never be identified. Returns `{"outcome": "..."}`. |
| `POST` | `/api/admin/sagas/faulted/resume?sagaId=…` | Resumes a compensation faulted without an entry, through `resumeFaulted`. Returns `{"outcome": "..."}`. |
| `DELETE` | `/api/admin/saga-dead-letters?sagaId=…&eventOffset=…` | Discards a quarantined entry without replaying it, through `SagaDeadLetterReplayer.discard`. `sagaId` is omitted for an entry whose saga could never be identified. Returns `{"discarded": true/false}`. |

The three `POST` operations also take `force=true` (below). The four mutating endpoints carry the ADMIN role header from Step 5. With the state the earlier chapters left — any saga id answers as below when nothing of it is quarantined; `fulfillment-o-100` completed, `fulfillment-o-101` failed, nothing quarantined — each call finds nothing to do, and answers so; the comment after it says what a saga in the situation it is made for answers:

```bash
# List quarantined saga dead-letters
curl -s -H "X-User-Id: admin-1" -H "X-User-Role: ADMIN" "http://localhost:8080/api/admin/saga-dead-letters?limit=50" | jq .

# Enumerate FAULTED sagas
curl -s -H "X-User-Id: admin-1" -H "X-User-Role: ADMIN" "http://localhost:8080/api/admin/sagas/faulted?limit=50" | jq .

# Drain a saga after redeploying the fix
curl -s -X POST -H "X-User-Id: admin-1" -H "X-User-Role: ADMIN" "http://localhost:8080/api/admin/saga-dead-letters/replay-all?sagaId=fulfillment-o-100"
# {"outcomes":[]}
# A saga with two quarantined entries: {"outcomes":["REPLAYED","REPLAYED"]}

# Resume a compensation the sweeper gave up on
curl -s -X POST -H "X-User-Id: admin-1" -H "X-User-Role: ADMIN" "http://localhost:8080/api/admin/sagas/faulted/resume?sagaId=fulfillment-o-101"
# {"outcome":"NOT_FAULTED"}
# A FAULTED saga whose compensation then runs to its end: {"outcome":"RESUMED"}

# Discard an entry without replaying it
curl -s -X DELETE -H "X-User-Id: admin-1" -H "X-User-Role: ADMIN" "http://localhost:8080/api/admin/saga-dead-letters?sagaId=fulfillment-o-100&eventOffset=42"
# {"discarded":false}
# An entry at that offset: {"discarded":true}
```

A replay answers with one of nine outcomes — `replay` once, `replay-all` once per attempt:

- `REPLAYED` — the event was fed and the step succeeded, or the feed was moot (the saga is already terminal, or the event was already applied). The entry is discarded.
- `STILL_POISON` — the step poisoned again (or a resumed compensation made no durable progress). The entry stays and the saga stays `FAULTED`: the fix has not resolved the failure.
- `ENTRY_NOT_FOUND` — no entry of the order-fulfillment saga type at that `(sagaId, eventOffset)`.
- `EVENT_NOT_FOUND` — the event store cannot read that offset. Nothing was fed; `DELETE` the entry.
- `STALE_REDRIVE_BLOCKED`, `STALE_COMPENSATION_BLOCKED` — the key-age refusals above. Find out which of the saga's commands already executed (the payment, inventory and order streams, the `command_inbox` table), then repeat with `force=true`.
- `OLDER_ENTRY_PENDING` — a single replay with an older entry of the saga still pending; use `replay-all`.
- `SAGA_ROW_PENDING` — deferred, not fed: the saga has no row yet, or its start has not been applied. `replay-all` feeds it once the saga's start entry lands in the same drain.
- `TARGET_PENDING` — an entry whose saga could not be identified now resolves to a saga that is itself `FAULTED` or has older entries pending; drain that saga with `replay-all`.

A resume answers `RESUMED` (the compensation ran to its end: `COMPENSATED`, or `FAILED` when a compensation was rejected for a business reason), `NO_PROGRESS` (a compensation failed transiently again; the sweeper never re-drives a `FAULTED` saga, so resume again later — compensations that already ran deduplicate), `STILL_POISON` (`compensate()` still throws), `STALE_COMPENSATION_BLOCKED`, `FORWARD_FAULT` or `ENTRIES_PENDING` (the saga has dead-letter entries: use `replay-all`, whose first feed resumes the compensation), `NOT_FAULTED` or `SAGA_NOT_FOUND`.

**`force=true` lifts only the two `STALE_*` refusals.** It never overrides ordering. It is your acknowledgement that a command whose key was already pruned may run a second time, so send it only after you have checked what executed; the framework logs a `WARNING` naming the saga, and counts `streamrune.saga.forced_stale_resume` when a forced compensation passes the runner's own key-age guard. The full outcome tables are in the framework's saga guide (`docs/guide/advanced/saga.md` in the StreamRune repository, sections "Replaying quarantined events" and "Resuming a give-up fault").

`discardSagaDeadLetter` goes through the same `SagaDeadLetterReplayer` bean rather than the store, for two reasons. The removal is scoped to the replayer's saga type (the saga's name, `order-fulfillment`), so an id that another saga type happens to share can never lose its quarantine record through this endpoint. And a saga with quarantined entries carries a dead-letter shield (`saga_state.dead_letter_pending`) that makes the live `SagaRunner` hold every later event of that saga in the quarantine instead of applying it out of order; `discard` releases the shield once the saga has no entry left (for an entry whose saga could not be identified, the shield of the saga the replayer resolved it to). Deleting the row with a bare `sagaDeadLetterStore` call would leave that shield set, and the saga's live events would keep being held behind a backlog that is gone.

The demo's Quarkus and Micronaut apps are wired the same way. Their `orderFulfillmentSagaRunner` is a bean (`StreamRuneProducer`, `StreamRuneFactory`) that `EcommerceSubscriptionLifecycle` subscribes to the event stream, so their integrations start its sweeper, arm its key-age guard and apply `streamrune.saga.parallelism` to it too (Chapter 11, Step 6); their replayer reads the window from `StreamRuneQuarkusProperties.inbox().retentionMaxAge()` and `StreamRuneMicronautProperties.inboxRetentionMaxAge()`; and their `AdminController` exposes the same six saga endpoints. Their `SagaRecoveryAdminIT` also checks that the framework armed the runner's guard with the 7-day window and that the sweeper finishes a compensation left `COMPENSATING`.

`SagaDeadLetterAdminIT` exercises each endpoint against the running app: a replay whose first attempt is eight days old answers `STALE_REDRIVE_BLOCKED` and goes through with `force=true`; a single replay behind an older entry answers `OLDER_ENTRY_PENDING` while `replay-all` drains both; a compensation faulted out of `COMPENSATING` resumes to `COMPENSATED`, and one whose episode is eight days old needs `force=true`.

### Step 6: Projection lifecycle via `MultiProjectionRunner`

`MultiProjectionRunner` exposes coordinated lifecycle control for all registered projections:

- **`runner.start()`** — launches every projection on its own virtual thread. The demo calls this immediately after building the runner in the `@Bean` method.
- **`runner.stop()`** — signals every internal `ContinuousProjectionRunner` to stop and waits up to 30 seconds for each projection's thread to exit (the builder's `stopTimeout`). A batch that is being committed when the stop arrives finishes and records its checkpoint first; only sleeps and reads are cut short. Spring calls `close()` (the same as `stop()`) through the `destroyMethod = "close"` on the `@Bean` annotation, so projections stop gracefully on application shutdown.
- **`runner.status()`** — returns a `Map<String, ProjectionStatus>` keyed by projection name. Each `ProjectionStatus` carries the projection name, its current `ProjectionState` (`PENDING`, `CATCHING_UP`, `LIVE`, `STANDBY` — another instance holds the projection's leadership — `ERROR`, or `STOPPED`), the last committed offset (a `GlobalOffset`, read from the `OffsetStore` on every call) and the last error message, or `null`.

The `AdminController` already exposes a `/api/admin/circuit-breaker` endpoint for the circuit breaker state. The real demo's `AdminController` does **not** expose a projection-status endpoint, but you can add a similar one by injecting `MultiProjectionRunner`. The fragment below is illustrative — to use it, add a `private final MultiProjectionRunner runner;` field with constructor injection (alongside the existing dependencies) and `import org.streamrune.runtime.MultiProjectionRunner;`:

```java
@GetMapping("/projections")
public Map<String, Object> projectionStatus() {
    return runner.status().entrySet().stream()
        .collect(java.util.stream.Collectors.toMap(
            Map.Entry::getKey,
            e -> Map.of(
                "state", e.getValue().state().name(),
                "lastOffset", e.getValue().lastOffset().value())));
}
```

`MultiProjectionRunner` does not expose per-projection pause/resume — it operates on the whole group. If you need to pause an individual projection in production (for example to replay it from a specific offset), the correct approach is to stop the entire runner, correct the projection's checkpoint in the read-model store's `readmodel_checkpoint`, and start a new `MultiProjectionRunner`. Every checkpoint is persisted there, so the other projections resume exactly where they left off.

### Step 7: Verify End-to-End

**Scenario 1: Projection failure routes to DLQ**

This scenario needs the Step 1 bean and the Step 4 wiring. On the demo as shipped (`HALT`) the same failure does not reach `projection_dead_letters`: the orders projection retries the batch with a growing backoff and, after 50 consecutive failures, stops with state `ERROR` (visible in `runner.status()`, Step 6), while the other projections keep running.

Temporarily introduce a failure into `OrderProjection.process` by throwing a `RuntimeException` for any `OrderPlaced` event. Place an order:

```bash
curl -s -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -H "X-User-Id: c-1" -H "X-User-Role: CUSTOMER" \
  -d '{"orderId":"o-fail-1","customerId":"c-1","lines":[{"productId":"p-1","quantity":1}]}'
```

Check the projection dead letters table directly:

```sql
SELECT projection_name, from_offset, to_offset, error_type, error_message, failed_at
FROM projection_dead_letters
ORDER BY failed_at DESC
LIMIT 5;
```

```
 projection_name | from_offset | to_offset | error_type                 | error_message              | failed_at
-----------------+-------------+-----------+----------------------------+----------------------------+--------------------------
 orders          | 42          | 43        | java.lang.RuntimeException | Simulated failure          | 2026-04-25 09:14:22.134
```

The range is that of the whole batch the runner had read in one poll — the order's events and the saga's, payment and inventory events stored with them — so it is usually wider than the one failing event, and the offsets are those of your database.

The projection runner is still alive — it logged the failure, persisted the entry, and continued polling. Its checkpoint has moved past the failed batch, so removing the artificial failure and restarting the application does not re-read it. Applying the range after the fix is a replay through `ProjectionDeadLetterReplayer`. The names below are the beans the `projectionRunner` bean method receives (Step 4): the `EventStore eventStore`, the `PostgresProjectionDeadLetterStore projectionDlq` of Step 1, the `ReadModelStore readModelStore` (the `streamRuneDefaultReadModelStore` qualifier), the `OrderProjection orderProjection` and the `CacheInvalidator cacheInvalidator`. Inject them into the class that calls the replayer — an admin endpoint of your own, like the one Step 6 sketches — and import `org.streamrune.runtime.CacheAwareProjection` and `org.streamrune.core.projection.ReadModelStore` there besides the three types below:

```java
import org.streamrune.core.projection.ProjectionDeliveryMode;
import org.streamrune.core.types.ProjectionName;
import org.streamrune.runtime.ProjectionDeadLetterReplayer;

var replayer =
    new ProjectionDeadLetterReplayer(
        eventStore,
        projectionDlq,
        name -> readModelStore.checkpointTarget());   // the target the runner registers with

ProjectionDeadLetterReplayer.ReplayResult result =
    replayer.replay(
        ProjectionName.of("orders"),
        new CacheAwareProjection(orderProjection, cacheInvalidator),  // as registered
        ProjectionDeliveryMode.TRANSACTIONAL_LOCAL,                   // as registered
        100);
// result.replayed(), result.failed(), result.fenced()
```

- **The constructor takes the checkpoint target of each projection.** Its third argument is a `Function<ProjectionName, CheckpointTarget>`: for a projection name it returns the `CheckpointTarget` the projection's runner registration reads its checkpoint from and commits through — here `readModelStore.checkpointTarget()` (Step 4), for every projection of this demo's single store. With several read-model stores the function returns each projection's own store's target, so one replayer serves them all and a replay never runs on another store's processor; it returns `null` for a projection it does not know, and the replay is then refused. A replay uses only the target's processor — here the `JdbcProjectionRepository` of the store — and takes its per-projection lock (the projection's checkpoint row in `readmodel_checkpoint`, `FOR UPDATE`), the lock a live batch takes, so a replay and a live batch of one projection never run at the same time, in one process or across replicas, and the replay is safe while the runner is live. A different target here serializes nothing. (A constructor taking one `AtomicBatchProcessor`, as `readModelStore.processor()`, remains for a runner with a single default pair.) The function must follow the runner's routing, and nothing checks it: an at-least-once projection that writes outside every store — the in-memory `AuditProjection` of Chapter 10, once registered on the `streamRuneSubscriptionCheckpoint` target — must map to that target, while an at-least-once `BaseProjection` over the injected `ProjectionRepository` is routed to this store by its `writeTarget()` and maps to `readModelStore.checkpointTarget()` like the others; mapped to the wrong one, its replay locks another checkpoint row than its live batches, and a read-modify-write update can be lost.
- **`replay(name, projection, mode, maxEntries)`** names the projection, passes the projection as it is registered (with its `CacheAwareProjection` wrapper, so the replay invalidates the cache too) and the delivery mode it is registered with. The mode decides what the projection is handed, exactly as for a live batch: under `TRANSACTIONAL_LOCAL` it is the replay transaction's repository, so a range is applied all-or-nothing. The call replays up to `maxEntries` entries, oldest range first, discards each entry it applied, and never moves the checkpoint: it fills the hole behind it. `ReplayResult` counts the entries replayed, the entries that failed and were kept, and the entries a self-fencing projection applied nothing of and were kept.
- **Replay is refused for the non-atomic at-least-once processor.** `AtomicBatchProcessor.nonAtomicAtLeastOnce()` holds no per-projection lock, so `replay` throws an `IllegalStateException` for it before it reads an entry: beside a live batch both sides could read a row before either saves it, and one of the two writes would be lost. For such a registration stop the projection's runner and call `replayWithRunnerStopped(name, projection, maxEntries)`. The demo's runner commits through `JdbcProjectionRepository`, so `replay` is the method to call.

The lock does not lift the requirements on `process` described under `DLQ` at the top of this chapter: a replay is at-least-once (a crash after the replay commits and before the entry is discarded leaves the entry queued, and the next replay applies the range again) and out of order. The demo does not wire a replayer; call it from an admin endpoint or a maintenance task of your own, or inspect the entry and remove it from `projection_dead_letters` directly in the database.

**Scenario 2: Restart and catch up**

A projection keeps its place in the read-model store's `readmodel_checkpoint`, one row per projection, updated in the same transaction as the read-model rows of every batch it commits. The subscriptions — the saga's and the process managers' — keep theirs in the event store's `subscription_checkpoint` (Chapter 5, Step 5). Read both and the head of the store:

```bash
docker compose exec postgres psql -U postgres -d streamrune_ecommerce \
  -c "SELECT projection_name, last_offset FROM readmodel_checkpoint ORDER BY projection_name;" \
  -c "SELECT projection_name, last_offset FROM subscription_checkpoint ORDER BY projection_name;" \
  -c "SELECT max(global_offset) AS head FROM event_stream;"
```

With the application running and idle, every `last_offset` is at the head, or one poll behind it. Stop the application and start it again: on startup `MultiProjectionRunner.start()` reads each projection's checkpoint from `readmodel_checkpoint` (through the store's `checkpointTarget()` it is registered with) and reads only the events stored after it, so nothing applied before the restart is applied twice. The event store keeps every event a writer appends while this application is down — with two backends on one database (Chapter 17), the other one goes on writing — and the projections apply them, in one or more batches, before they report `LIVE` again (Step 6).

---

## What We Learned

**`ProjectionErrorStrategy`** is an enum with three values: `HALT`, `SKIP`, and `DLQ`. It is set per projection with `MultiProjectionRunner.builder().register(name, projection, strategy, mode, target)`; the demo registers every projection with `HALT`, the default. `HALT` keeps the read model complete and lets it fall behind; `SKIP` and `DLQ` keep it moving and leave out a batch that is itself at fault. An outage never makes them give up a batch.

**`ProjectionDeadLetterStore`** is the interface for persisting failed projection batches. `PostgresProjectionDeadLetterStore` is the durable implementation backed by a `projection_dead_letters` table. Each `ProjectionDeadLetterEntry` carries the projection name, the global offset range of the failed batch, the event count, the exception class and message, the consecutive error count at the time of failure, and the timestamp.

**`DeadLetterQueue`** is the interface for storing failed commands. `PostgresDeadLetterQueue` is the Postgres implementation. It is separate from `ProjectionDeadLetterStore` because commands and projection batches are different units of failure: a command lands in the queue because an infrastructure error failed it (a rejection by the aggregate is never recorded); a projection batch fails because the read-side handler threw. The command bus writes to the queue only when it is built with `.deadLetterQueue(...)`, and it stores the command record as JSON through the mapper given to `.objectMapper(...)`. Use `DeadLetterRetryRunner.createObjectMapper(cryptoEngine)` on both the bus and the runner, so a command's `@Encrypted` fields are stored as ciphertext and are erased with the customer.

**`DeadLetterRetryRunner`** polls the `DeadLetterQueue` on a virtual thread. For each retryable entry it reads the command's stored name back as a class through the registry of the command bus it replays on (`commandTypes()`), deserializes the command, re-dispatches it through the `CommandBus`, and discards the entry on success. When the command fails again it increments `dlqAttempts`; a replay that ends for a cause outside the command (`RetryOutcome.NOT_COUNTED`) does not count. Once `dlqAttempts` reaches the policy's `maxRetries`, the entry is either discarded (if `discardAfterMaxRetries` is true) or left in place as a permanent record of a poison message. The default policy (`DeadLetterRetryPolicy.DEFAULT`) retries up to five times with exponential backoff, does **not** auto-discard, and replays on its schedule only entries whose command ran under an idempotency key (`UnkeyedReplay.OPERATOR_ONLY`): a keyed replay is deduplicated by the command inbox against the caller's own retry, an unkeyed one could be a second execution. An unkeyed entry waits for an operator, who replays it (`retry(commandId, true)`) when its effect is missing or discards it (`deadLetterQueue.discard(commandId)`) when it is present, each decision audited before it is acted on; a keyed entry older than the inbox window (`inboxRetentionMaxAge`) is refused as `STALE_REPLAY_BLOCKED` until forced. `streamrune.dlq.awaiting_operator` counts the entries waiting for a person.

**Stored names** are chosen once and outlive the release that wrote them: a command's name, which the command bus gives it (the simple class name unless `CommandNames` names it) and the inbox, the dead-letter queue and the audit log store; the saga's name, which `sagaType()` declares; the event and state names of the event type registry. A renamed command class keeps its stored name through `CommandNames.name(...)`, and the stored-names tests of Step 3c fail on a rename that would change one.

**`Idempotency-Key`** on `POST /api/inventory/{productId}/adjust` and `POST /api/inventory/{productId}/receive` turns the two relative writes into keyed commands (`IdempotentDispatch`, `commandBus.execute(command, key)`): a repeat of the request is answered with the recorded result, and a failed one is replayed on the schedule. The key is scoped to the caller with `IdempotencyKey.scopedTo`.

**`SagaDeadLetterReplayer`** is the saga-side counterpart introduced in this chapter: manual, operator-triggered recovery of `FAULTED` sagas. Unlike `DeadLetterRetryRunner`, it has no polling loop — poison saga failures are deterministic orchestrator bugs that only resolve once a fix is deployed, so recovery is always explicit. `replayAll` drains a saga's quarantined events oldest first and `replay` feeds one, through the same saga runner; `resumeFaulted` re-runs a compensation the retry sweeper gave up on. It never un-faults a saga itself: only the fed step's own write clears the fault. Built with the deployment's inbox retention window, it refuses a re-drive or a compensation older than that window (`STALE_REDRIVE_BLOCKED`, `STALE_COMPENSATION_BLOCKED`) until an operator who has checked what already ran repeats it with `force`.

**The outbox admin endpoints** sit on the same controller. Listing the outbox is `findByStatus`, never `loadPending` (which claims). A blocked aggregate is resolved by `replay` or an audited `skip`; `skippedBy` is the request identity; mutating admin endpoints require the ADMIN role.

**`MultiProjectionRunner`** manages all projections as a group. `start()` launches each projection on its own virtual thread. `stop()` (aliased as `close()`) signals all runners and waits up to 30 seconds for graceful shutdown. `status()` returns a `Map<String, ProjectionStatus>` with the current `ProjectionState`, last committed offset and last error for each projection.

**`ProjectionState`** is the enum returned per projection by `status()`. Its values are `PENDING`, `CATCHING_UP`, `LIVE`, `STANDBY`, `ERROR`, and `STOPPED`.

**Poison message handling** is the scenario where a command or event batch can never succeed, regardless of how many times it is retried. The `DeadLetterRetryRunner` handles this by capping retries at `maxRetries` for the entries it replays on its schedule. A projection registered with `DLQ` strategy writes the batch to the dead letter store and continues — the poison batch is isolated and does not block all subsequent events; once the cause is fixed, `ProjectionDeadLetterReplayer.replay(name, projection, mode, maxEntries)` applies the range under the lock of the processor the runner commits through. Saga poison events follow the same principle via `SagaDeadLetterStore` + `SagaDeadLetterReplayer` (Step 5b), except replay there is always operator-triggered rather than polled.

---

## Next Up

Our system handles failures gracefully — dead letters are stored, projections recover automatically, failed keyed commands are replayed on a schedule, and the unkeyed ones wait for an operator who confirms the replay. But how do we know what is happening inside at runtime? Next: observability.
