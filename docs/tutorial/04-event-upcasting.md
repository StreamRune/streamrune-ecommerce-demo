# Chapter 4 — Event Upcasting

> **What you'll learn:**
> - Why stored events cannot be changed and what upcasting does instead
> - How to implement `EventUpcaster` to migrate a v1 event to v2 at read time
> - How to test an upcaster with plain JUnit before wiring it into the store
> - How to register an upcaster as an `EventUpcaster` bean picked up by Spring auto-config
> - How `UpcasterChain` and `EventTypeRegistry` interact during stream replay

---

## What We're Building and Why

In chapter 2 we defined `ProductCreated` with a `category` field from the start. In a real project, though, it is common to ship the first version of an event without a field — and only add it later when a new requirement arrives. Suppose the original `ProductCreated` record looked like this:

```java
// v1 — shipped without a category field
record ProductCreated(
    String productId, String name, String description,
    Money price)
    implements ProductEvent {}
```

After v1 events are stored in PostgreSQL, you cannot alter them. The raw JSON rows on disk are immutable facts — that is the entire point of an event store. You also cannot simply change the Java record and add `category`, because the deserialiser would fail when it reads an old row that has no `"category"` key.

The solution is an **upcaster**: a small function that is called when the event store reads a raw event payload, *before* deserialisation. The upcaster receives the raw `Map<String, Object>` payload and the version number of the stored event, and returns a transformed `Map` that matches the current schema. In our case: if the stored version is 1 and the payload has no `category`, add `"category": "Uncategorized"`.

Nothing changes on disk. Every old event is upgraded in memory as it is loaded. Events written once the upcaster is registered are stamped with schema version 2, so the store does not call the upcaster for them at all.

---

## Step by Step

### Step 1 — Understand the scenario

Our current `ProductCreated` record has `category` in it (as built in chapter 2). For this chapter, imagine you are adding upcasting retroactively: events written before the `category` field was introduced are still sitting in the database without it. When the `CommandBus` replays those events to rebuild `ProductState`, the deserialiser would set `category` to `null`. An upcaster fills in the default so the rest of the system never sees a null category.

The upcast contract:

- **`eventType()`** — the event type name that this upcaster handles (must match the name registered in `SimpleEventTypeRegistry`).
- **`currentVersion()`** — the version this upcaster produces. The event store uses this to decide whether to call the upcaster for a given stored event.
- **`upcast(Map<String, Object> eventData, int fromVersion) → Map`** — transforms a v`fromVersion` payload into v`fromVersion+1`. The `UpcasterChain` calls it once per version step until it reaches `currentVersion()`.

**What the stored version means.** When the event store writes an event, it records in the `schema_version` column the `currentVersion()` of the upcaster registered for that event type *at that moment* — `1` when there is none. It does not look at the payload. That matters right here: the products you created in chapters 2 and 3 already carry a `category`, but they were written before this upcaster existed, so they are stamped `1`, and from now on every load runs the v1→v2 step on them too. A step that unconditionally `put`s the default would replace their real category (say `"Gadgets"`) with `"Uncategorized"` on every read — silently, and in the read model as well. Any deployment that adds a field in one release and registers its upcaster in a later one has the same window. The rule: every step must leave a payload that already has the target shape unchanged. For a new field with a default, that means `putIfAbsent`, not `put`.

### Step 2 — Write the test first

Create `commands/src/test/java/org/streamrune/ecommerce/commands/upcaster/ProductCreatedUpcasterTest.java`:

```java
package org.streamrune.ecommerce.commands.upcaster;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.streamrune.core.types.EventType;
import org.streamrune.ecommerce.domain.common.Money;
import org.streamrune.ecommerce.domain.product.ProductEvent;
import org.streamrune.test.EventPayloadAssertions;

class ProductCreatedUpcasterTest {

  private final ProductCreatedUpcaster upcaster = new ProductCreatedUpcaster();

  @Test
  void eventType() {
    assertThat(upcaster.eventType()).isEqualTo(new EventType("ProductCreated"));
  }

  @Test
  void currentVersion() {
    assertThat(upcaster.currentVersion()).isEqualTo(2);
  }

  @Test
  void upcast_v1_to_v2_addsCategoryField() {
    Map<String, Object> v1 = new HashMap<>();
    v1.put("productId", "p-1");
    v1.put("name", "Widget");
    v1.put("description", "A widget");
    v1.put("price", Map.of("amount", 10, "currency", "USD"));

    Map<String, Object> v2 = upcaster.upcast(v1, 1);

    assertThat(v2).containsEntry("category", "Uncategorized");
    assertThat(v2).containsEntry("productId", "p-1");
    assertThat(v2).containsEntry("name", "Widget");
  }

  @Test
  void upcast_v1_keepsACategoryThePayloadAlreadyCarries() {
    // schema_version records the upcaster chain in effect when the event was written, not the
    // payload's shape: a product created before this upcaster was registered is stamped 1 even
    // though its payload already has a category. The step must leave that category alone.
    Map<String, Object> stampedV1 = new HashMap<>();
    stampedV1.put("productId", "p-2");
    stampedV1.put("category", "Gadgets");

    Map<String, Object> v2 = upcaster.upcast(stampedV1, 1);

    assertThat(v2).containsEntry("category", "Gadgets");
  }

  @Test
  void upcast_v1_fillsANullCategory() {
    Map<String, Object> v1 = new HashMap<>();
    v1.put("productId", "p-3");
    v1.put("category", null);

    Map<String, Object> v2 = upcaster.upcast(v1, 1);

    assertThat(v2).containsEntry("category", "Uncategorized");
  }

  @Test
  void aStoredV1Payload_bindsToTheCurrentRecord() {
    // Reads the JSON and binds the result as the event store does, so a misspelled key or a value
    // of the wrong type fails here and not on the first load of an old product.
    ProductEvent.ProductCreated created =
        EventPayloadAssertions.assertUpcastBinds(
            upcaster,
            """
            {"productId": "p-legacy", "name": "Old Widget", "description": "Pre-category product",
             "price": {"amount": 9.99, "currency": "USD"}}""",
            1,
            ProductEvent.ProductCreated.class);

    assertThat(created.category()).isEqualTo("Uncategorized");
    assertThat(created.price()).isEqualTo(Money.usd(new BigDecimal("9.99")));
  }
}
```

The tests cover the event type name (so the upcaster is matched to the right events), the current version `2` (so the store calls it only for events stamped below 2), a v1 payload without `category` getting `"Uncategorized"`, a v1-stamped payload that already carries a category keeping it — the chapter 2 and 3 products from Step 1 — and a `null` category being filled in like a missing one.

Run it now — the module will not compile until you create `ProductCreatedUpcaster` in Step 3:

```bash
./gradlew :commands:test --tests "*.ProductCreatedUpcasterTest"
```

Expected: compilation error. This is our starting point — the test exists but its subject does not.

### Step 3 — Implement the upcaster

Create `commands/src/main/java/org/streamrune/ecommerce/commands/upcaster/ProductCreatedUpcaster.java`:

```java
package org.streamrune.ecommerce.commands.upcaster;

import java.util.Map;
import org.streamrune.core.types.EventType;
import org.streamrune.core.upcasting.EventUpcaster;

/**
 * Upcasts ProductCreated events from v1 (no category) to v2 (with category field). A v1 event
 * without a category gets "Uncategorized".
 *
 * <p>The stored schema version records the upcaster chain in effect when the event was written, not
 * the payload's shape: products created before this upcaster was registered are stamped v1 although
 * their payload already carries a category. The step therefore only fills a missing (or null)
 * category and never replaces one the payload already has.
 */
public class ProductCreatedUpcaster implements EventUpcaster {

  @Override
  public EventType eventType() {
    return new EventType("ProductCreated");
  }

  @Override
  public int currentVersion() {
    return 2;
  }

  @Override
  public Map<String, Object> upcast(Map<String, Object> eventData, int fromVersion) {
    if (fromVersion == 1) {
      eventData.putIfAbsent("category", "Uncategorized");
    }
    return eventData;
  }
}
```

A few implementation notes:

- The method mutates `eventData` in place and returns it. This is acceptable because the map is a transient copy created by the deserialisation layer — no caller holds a reference to the original.
- `putIfAbsent` sets the category only when the payload has none (or `null`), so the step changes nothing on a v1-stamped payload that already carries one.
- The `if (fromVersion == 1)` guard ties the change to the v1→v2 step. The store never calls the upcaster for an event already stamped at `currentVersion()`, but once a v3 exists the chain calls this same method again with `fromVersion == 2`.
- The chain hands every step for an event type to this one upcaster and refuses a second upcaster for the same type. A future v3 therefore adds an `if (fromVersion == 2)` block here (or turns the method into a `switch` on `fromVersion`); it does not get a class of its own.

### Step 4 — Run the test

```bash
./gradlew :commands:test --tests "*.ProductCreatedUpcasterTest"
```

All six tests pass. Green phase. The first five call the upcaster with a map. The last one starts from the JSON text of a stored row: `EventPayloadAssertions.assertUpcastBinds` from `streamrune-test` reads it as the event store does (a decimal number arrives as a `BigDecimal`), runs the upcaster and binds the result strictly to `ProductCreated`. Write one such test for every version of a payload you have stored.

The upcaster is a pure function with no Spring context, no database, and no mocks needed — just a map in, a map out. This is intentional: upcasters run on every event store read and must be as fast as a map lookup.

### Step 5 — Register the upcaster

Open `spring-app/src/main/java/org/streamrune/ecommerce/spring/config/StreamRuneConfig.java` and add a `productCreatedUpcaster` bean, with the imports of `org.streamrune.core.upcasting.EventUpcaster` and `org.streamrune.ecommerce.commands.upcaster.ProductCreatedUpcaster`. StreamRune's Spring auto-configuration discovers every `EventUpcaster` bean via `ObjectProvider` and wraps them in an `UpcasterChain` when it builds the `EventStore` — no changes to any other bean are needed:

```java
@Bean
public EventUpcaster productCreatedUpcaster() {
  return new ProductCreatedUpcaster();
}
```

The whole class at the end of this chapter:

<details>
<summary><code>StreamRuneConfig.java</code> at the end of Chapter 4</summary>

```java
package org.streamrune.ecommerce.spring.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.streamrune.core.*;
import org.streamrune.core.types.AggregateId;
import org.streamrune.core.upcasting.EventUpcaster;
import org.streamrune.ecommerce.commands.product.ProductDecider;
import org.streamrune.ecommerce.commands.upcaster.ProductCreatedUpcaster;
import org.streamrune.ecommerce.domain.product.ProductCommand;
import org.streamrune.ecommerce.domain.product.ProductState;
import org.streamrune.runtime.*;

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
}
```

</details>

That is the complete change for this chapter. The auto-configured event store already holds the `EventTypeRegistry` from chapter 2; now it also discovers this upcaster bean and includes it in the chain. No `PostgresEventStore.create(...)` call to modify.

> The `CryptoEngine` is still absent at this point — chapter 6 adds the `cryptoEngine` bean, which the auto-config also discovers and wires in automatically. No further structural changes to `StreamRuneConfig` are needed to enable encryption.

### Step 6 — Verify end-to-end

Start the application:

```bash
./gradlew :spring-app:bootRun
```

Insert a product *without* a category field by writing a raw v1 event directly into PostgreSQL — a row with no `category` key in its JSON payload:

```bash
docker compose exec -T postgres psql -U postgres -d streamrune_ecommerce <<'SQL'
WITH lane AS (
  SELECT streamrune_take_offsets(1) AS last
)
INSERT INTO event_stream
  (global_offset, aggregate_type, aggregate_id, version, event_type, payload, metadata, schema_version)
SELECT
  lane.last,
  'product',
  'p-legacy',
  1,
  'ProductCreated',
  '{"productId":"p-legacy","name":"Old Widget","description":"Pre-category product","price":{"amount":9.99,"currency":"USD"}}'::jsonb,
  jsonb_build_object(
    'eventId',       gen_random_uuid()::text,
    'commandId',     'tutorial-legacy-insert',
    'correlationId', 'tutorial-legacy-insert',
    'timestamp',     extract(epoch FROM now()),
    'baggage',       '{}'::jsonb),
  1
FROM lane;
SQL
```

The `SELECT` lists one value per column, in the order of the column list. A few notes on the columns:

- `global_offset` is the row's position in the global stream. It has no default: the framework's append takes the global write lane by calling `streamrune_take_offsets(n)`, which locks the single row of `global_offset_lock` and returns the last offset of a block of `n` numbers above `max(global_offset)`; the append numbers its events `last - n + 1 .. last` and holds the lock until the transaction commits, which keeps offsets gapless and in commit order. The hand-written insert calls the same function, once, from a CTE, under the default `READ COMMITTED`, and inserts exactly one row, so the row gets the next offset and the application's own appends carry on after it without a collision. Take the offsets of a row you write by hand this way only: a call per row, or a number of your own, leaves gaps or collides with a concurrent append.
- `aggregate_type` is the name the product decider was registered under (`ProductState.TYPE`, `product`) and `aggregate_id` is the id — together they are the stream; there is no composed stream-id column, and a `CHECK` refuses a type outside `[a-z][a-z0-9_]{0,31}`.
- `version` is the per-stream sequence number (NOT NULL, no default): `1` for the first event of the `p-legacy` stream.
- `payload` is the v1 JSON — no `category` key.
- `metadata` is the event's causal metadata, which the store reads back on every load (see below).
- `schema_version` defaults to `1`; we set it explicitly to make it clear this is a v1 row — exactly the rows the upcaster targets.

**The metadata must be complete.** The store binds the `metadata` column to the framework's `EventMetadata` record each time it reads the row. Required are `eventId`, `commandId` and `correlationId` (non-blank strings) and `timestamp` (epoch seconds, the form the framework itself writes, or an ISO-8601 instant such as `"2026-01-01T00:00:00Z"`). `traceId`, `causationId`, `userId`, `baggage` and `sagaOrigin` are optional. A hand-written row leaves `sagaOrigin` out: the command bus writes it for an event a saga's command produced (Chapter 11), and this event has no such cause. A key `EventMetadata` does not define is refused as well.

> **An incomplete object poisons the stream.** The `INSERT` accepts any JSON — say `'{}'` — but the row then cannot be read: every command on `p-legacy` fails with a server error, and so does every retry. Because the row is also part of the global stream, every projection and saga subscription that reads past its offset fails on it too, from chapter 5 on. Nothing in the application repairs such a row, so get the metadata right before you insert it.

Now send a command that forces the aggregate to be replayed from the event store:

```bash
curl -X PUT http://localhost:8080/api/products/p-legacy/price \
  -H 'Content-Type: application/json' \
  -d '{"price": 12.99}'
```

> **Heads up for chapter 9:** the product writes are open as written here. Chapter 9 makes them an `ADMIN`'s, and from then on this call needs `-H 'X-User-Id: admin-1' -H 'X-User-Role: ADMIN'` (see the note at the end of Chapter 2).

The `CommandBus` loads the `p-legacy` stream, finds the v1 `ProductCreated` row, passes it through the `UpcasterChain`, and the `ProductCreatedUpcaster` inserts `"category": "Uncategorized"` before the JSON is deserialised into a `ProductEvent.ProductCreated` record. The `evolve` function receives a fully-formed record with a non-null `category`, and state is rebuilt correctly.

If you query the product in a later chapter (once the read-side projection is wired up), it will show `category: "Uncategorized"` — populated by the upcaster, never written back to disk.

---

## What We Learned

- **Event upcasting** transforms raw event payloads at read time, allowing the Java domain model to evolve without modifying stored events.
- **`EventUpcaster`** is the interface with three methods: `eventType()`, `currentVersion()`, and `upcast(Map, int)`. The implementation is a pure function — fast, stateless, and trivially unit-testable.
- **`UpcasterChain`** is the internal component that the event store wraps around your upcaster list. When a stored event has a `schema_version` lower than `currentVersion()`, the chain calls `upcast` before deserialisation. Events already at the current version are passed through untouched. Event types with no registered upcaster default to `currentVersion()` of 1, so all the other event types (orders, customers, payments, inventory) have their payloads passed through unchanged.
- **`schema_version` records the upcaster in effect when the event was written, not the payload's shape.** An event written before its upcaster was registered is stamped 1 even if it already has the new field, so every step must leave an already-upgraded payload unchanged — `putIfAbsent`, not `put`.
- **Hand-written events need complete metadata.** The store reads the `metadata` column back into `EventMetadata` on every load; a row whose metadata lacks a required field fails every reader of its stream and of the global stream.
- **`EventTypeRegistry`** (specifically `SimpleEventTypeRegistry`) provides the mapping from wire type name (e.g. `"ProductCreated"`) to Java class. The registry and the upcaster chain work together: the chain transforms the raw map, then the registry deserialises the result into the correct record.
- **Registration** is done by declaring an `EventUpcaster` bean. The auto-configured `postgresEventStoreFactory` collects every such bean via `ObjectProvider<EventUpcaster>` and wraps them in an `UpcasterChain`. Adding a new upcaster is one bean declaration. Keep it registered for as long as the store holds events of its type: upcasting never rewrites stored rows, and a store whose chain does not reach a row's stamped `schema_version` refuses to read that row.
- **Schema evolution strategy**: one upcaster class per event type owns every step; use `fromVersion == N` guards (or a `switch`) so it applies multiple sequential migrations.

---

## Next Up

So far we can only write data. Next, we will build the read side with Projections and QueryBus.
