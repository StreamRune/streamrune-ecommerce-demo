# Chapter 3 — Bean Validation

> **What you'll learn:**
> - What command interceptors are and how they compose around `decide()`
> - How to annotate command fields with Jakarta Validation constraints
> - How to wire `BeanValidationInterceptor` into the `VirtualThreadCommandBus`
> - How `ValidationException` propagates to a 400 response automatically
> - How to verify the interceptor with a curl call before any domain logic runs

---

## What We're Building and Why

In chapter 2 we built the `Product` aggregate and verified that a `POST /api/products` call stores a `ProductCreated` event in PostgreSQL. The controller's `CreateProductRequest` DTO already carries some `@Valid` constraints — `@NotBlank` on the product ID and name, `@NotNull @Positive` on the price — so Spring rejects those at the web layer before a command is even constructed. But that DTO is only one entry point. Any command issued programmatically (a test, a batch importer, a future message consumer) bypasses the DTO layer entirely and reaches the `CommandBus` with no structural checks at all.

We want a single guarantee: a command that reaches the `Decider` is structurally well-formed, no matter how it entered the system. That separation is intentional; business invariants belong in `decide()`, but structural constraints ("name must not be blank", "price must be present") belong earlier and should hold regardless of entry point.

StreamRune solves this with **command interceptors** — middleware that wraps the `CommandBus` execution pipeline. Before the bus calls `decide(command, state)`, it calls `before(ctx)` on every registered interceptor in order. If any interceptor throws, the command never reaches the `Decider`.

`BeanValidationInterceptor` is the built-in interceptor for Jakarta Bean Validation (JSR-380). It reads the constraint annotations on the command record's fields, runs the validator, and throws a `ValidationException` — which extends `DomainException` (itself a `RuntimeException`) — carrying a structured list of every violation. The `GlobalExceptionHandler` you created in Chapter 1 (Step 7a) maps `DomainException` to a 400 response via its `handleDomainException` handler, so the `ValidationException` thrown by the interceptor is caught there and nothing else needs to change in the web layer.

The interceptor chain looks like this:

```
HTTP Request
    └─> ProductCommandController
            └─> CommandBus.execute(command)
                    ├─> BeanValidationInterceptor.before()  ← throws here on bad input
                    └─> ProductDecider.decide(cmd, state)    ← only reached on valid input
```

---

## Step by Step

### Step 1 — Add validation annotations to ProductCommand

Open `domain/src/main/java/org/streamrune/ecommerce/domain/product/ProductCommand.java` and add the Jakarta Validation imports and field annotations:

```java
package org.streamrune.ecommerce.domain.product;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.streamrune.core.Command;
import org.streamrune.ecommerce.domain.common.Money;

public sealed interface ProductCommand extends Command {
  record CreateProduct(
      @NotBlank String productId,
      @NotBlank String name,
      String description,
      String category,
      @NotNull Money price)
      implements ProductCommand {}

  record UpdatePrice(@NotBlank String productId, @NotNull Money newPrice)
      implements ProductCommand {}

  record DiscontinueProduct(@NotBlank String productId) implements ProductCommand {}
}
```

A few decisions worth noting:

- `description` and `category` are deliberately left unconstrained. They are optional fields and the domain accepts a product with no description.
- `@NotBlank` on `productId` and `name` repeats what the controller's DTO already checks. That is the point: the DTO guards the HTTP entry point, the command's own constraints guard every other one.
- `@NotNull` on `price` prevents a null `Money` object. On the HTTP path the controller always builds `new Money(req.price(), "USD")` from a DTO-validated `BigDecimal`, so the command's price is never null there; this constraint is a defense-in-depth net for callers that construct the command directly. The `Money` record's own fields (`amount`, `currency`) could be validated further with `@Valid`, but for now a non-null price is sufficient.

The `domain` module already has `jakarta.validation-api` on its classpath as an `implementation` dependency (added in Chapter 1, Step 3). Using `implementation` rather than `compileOnly` ensures the annotation types are available at runtime so `BeanValidationInterceptor` can read them reflectively. The validator implementation (`hibernate-validator`) lives in `spring-app` via `spring-boot-starter-validation`; the Quarkus and Micronaut apps bring their own (Step 5).

### Step 2 — Create the BeanValidationInterceptor bean

The interceptor is a bean of `StreamRuneConfig`, next to the `eventTypeRegistry` and `commandBus` beans of chapter 2. `BeanValidationInterceptor` is in `org.streamrune.runtime`, which the file imports whole, so the import list does not change:

```java
@Bean
public BeanValidationInterceptor validationInterceptor() {
  var factory = jakarta.validation.Validation.buildDefaultValidatorFactory();
  return new BeanValidationInterceptor(factory.getValidator());
}
```

`Validation.buildDefaultValidatorFactory()` is the standard JSR-380 bootstrap. It discovers the Hibernate Validator implementation (which is on the classpath via the Spring Boot starter) and builds a `ValidatorFactory`. We build the factory once at startup and inject the resulting `Validator`; the interceptor holds it as a `final` field, so there is no per-command factory allocation.

### Step 3 — Wire the interceptor into the CommandBus

The `commandBus` bean takes the interceptor as a parameter and registers it in the builder chain:

```java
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
```

The `.interceptors(...)` call takes a varargs list. Order matters: the bus calls `before()` left to right and `after()`/`onError()` right to left, and only on the interceptors whose `before()` completed. With only one interceptor for now the order is trivial. Later chapters put the audit and authorization interceptors in front of validation and a circuit breaker behind it, in the framework's canonical order (`CommandInterceptorOrdering` in `streamrune-runtime`): authorization runs before validation, so a caller who may not send a command learns nothing about its validation rules, and audit runs before authorization, so a refused command is still recorded.

Replace `StreamRuneConfig.java` with the class as it stands at the end of this chapter:

<details>
<summary><code>StreamRuneConfig.java</code> at the end of Chapter 3</summary>

```java
package org.streamrune.ecommerce.spring.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.streamrune.core.*;
import org.streamrune.core.types.AggregateId;
import org.streamrune.ecommerce.commands.product.ProductDecider;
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

### Step 4 — Verify: valid command still works

Start the application and confirm the happy path still passes through:

```bash
./gradlew :spring-app:bootRun
```

```bash
curl -X POST http://localhost:8080/api/products \
  -H 'Content-Type: application/json' \
  -d '{"productId":"p-valid","name":"Sprocket","description":"A sturdy sprocket","category":"Gadgets","price":4.99}'
```

> **Heads up for chapter 9:** the product writes are open as written here. Chapter 9 makes them an `ADMIN`'s, and from then on the calls of this chapter need `-H 'X-User-Id: admin-1' -H 'X-User-Role: ADMIN'` (see the note at the end of Chapter 2).

Expected: `200 OK` with empty body. The interceptor validated the command, found no violations, and execution proceeded to the `Decider` as before. (The request uses a new id because `p-1` exists since chapter 2: its decider would refuse a second `CreateProduct` with `400 Product already exists: p-1` — also a 400, but from the business rule, after validation passed.)

### Step 5 — Verify: the interceptor rejects an invalid command

Over HTTP the controller's DTO checks the same fields as the command, so a request cannot show the interceptor firing: the DTO refuses first (Step 5a). The interceptor is for the commands that never meet a DTO, so the test builds one in code and hands it to the interceptor the way the bus does. Add `spring-app/src/test/java/org/streamrune/ecommerce/spring/ProductCommandValidationTest.java` (the demo ships the same file):

```java
package org.streamrune.ecommerce.spring;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import jakarta.validation.Validation;
import java.math.BigDecimal;
import java.time.Instant;
import org.junit.jupiter.api.Test;
import org.streamrune.core.CommandInterceptor.CommandContext;
import org.streamrune.core.ValidationException;
import org.streamrune.core.types.AggregateId;
import org.streamrune.ecommerce.domain.common.Money;
import org.streamrune.ecommerce.domain.product.ProductCommand;
import org.streamrune.ecommerce.domain.product.ProductState;
import org.streamrune.runtime.BeanValidationInterceptor;

class ProductCommandValidationTest {

  private final BeanValidationInterceptor interceptor =
      new BeanValidationInterceptor(Validation.buildDefaultValidatorFactory().getValidator());

  private static CommandContext contextOf(ProductCommand command, String productId) {
    return new CommandContext(
        command,
        command.getClass().getSimpleName(),
        null,
        ProductState.TYPE,
        AggregateId.of(productId),
        null,
        Instant.now());
  }

  @Test
  void aCommandWithoutAViolationPasses() {
    var command =
        new ProductCommand.CreateProduct(
            "p-valid", "Sprocket", null, null, new Money(new BigDecimal("4.99"), "USD"));

    assertTrue(interceptor.before(contextOf(command, "p-valid")));
  }

  /** The controller's DTO would refuse this name; a command built in code never meets the DTO. */
  @Test
  void aBlankNameIsRefusedBeforeTheDecider() {
    var command =
        new ProductCommand.CreateProduct(
            "p-blank", " ", null, null, new Money(new BigDecimal("5.00"), "USD"));

    var refused =
        assertThrows(
            ValidationException.class, () -> interceptor.before(contextOf(command, "p-blank")));

    assertEquals("Command validation failed for CreateProduct", refused.getMessage());
    assertEquals("name", refused.errors().getFirst().field());
    assertEquals("NotBlank", refused.errors().getFirst().code());
  }
}
```

```bash
./gradlew :spring-app:test --tests '*ProductCommandValidationTest'
```

Both tests pass. The blank name never reaches a `Decider`: `before()` throws a `ValidationException` whose message is `Command validation failed for CreateProduct` and whose error list names the field (`name`) and the violated constraint (`NotBlank`). On the HTTP path the `GlobalExceptionHandler`'s `handleDomainException` handler answers such an exception with `400 Bad Request` and that message as plain text, and no event reaches the store.

The Quarkus and Micronaut apps put the same `BeanValidationInterceptor` on their command bus, and on both the validator is Hibernate Validator too. On Quarkus it comes from `quarkus-hibernate-validator` in `quarkus-app/build.gradle.kts`, the interceptor the framework puts on the command bus uses it, and it knows the constraints of the classes in Quarkus' index only: the commands are compiled in the `domain` module, which ships no index, so `quarkus-app`'s `application.properties` has Quarkus index it (`quarkus.index-dependency.domain.group-id` and `quarkus.index-dependency.domain.artifact-id`). Without that index the interceptor finds no constraint and every command passes. On Micronaut, `micronaut-app` depends on `org.hibernate.validator:hibernate-validator`, and `StreamRuneFactory#validationInterceptor` builds the `BeanValidationInterceptor` on it, which replaces the framework's. Micronaut's own validator sees the constraints of a type only through the introspection its annotation processor writes while compiling that type, and the commands are compiled in `domain`, so it would check none of them. Without a validator the framework logs at startup that command validation is disabled. Each app's suite proves its own wiring with `CommandBusValidationIT`: the test takes the command bus the app built, executes the same blank-named `CreateProduct` built in code, and expects that `ValidationException` and no event in the product's stream.

### Step 5a — Two layers of validation

The two negative requests below are rejected with a 400 too, but by the other layer — Spring's `@Valid` check on the controller DTO, which runs *before* a command is ever constructed. Send a command with a blank name:

```bash
curl -i -X POST http://localhost:8080/api/products \
  -H 'Content-Type: application/json' \
  -d '{"productId":"p-3","name":"","price":9.99}'
```

```bash
curl -i -X POST http://localhost:8080/api/products \
  -H 'Content-Type: application/json' \
  -d '{"productId":"p-4","name":"Gadget"}'
```

Both return `400 Bad Request`, but not with the plain-text `Command validation failed for CreateProduct` message. `CreateProductRequest` carries `@NotBlank String name` and `@NotNull @Positive BigDecimal price`, so Spring rejects the blank name and the missing price at the web layer, raising a `MethodArgumentNotValidException` before `commandBus.execute(...)` is ever called. No handler of `GlobalExceptionHandler` takes that exception, so Spring Boot answers with its default error body, which names neither the field nor the constraint:

```
HTTP/1.1 400 Bad Request
Content-Type: application/json

{"timestamp":"2026-10-26T10:15:30.000Z","status":400,"error":"Bad Request","path":"/api/products"}
```

The Quarkus and Micronaut apps answer the same two requests with `400` too: they check the request fields in the handler and answer with a plain-text message that names the field, such as `name must not be blank`.

This is defense in depth, not redundancy:

- The **DTO `@Valid` layer** guards the HTTP entry point: a malformed body is refused before any command exists.
- The **command-bus interceptor** is the safety net that validates the command itself — it fires for any command constructed in code that bypasses the controller entirely (tests, importers, message consumers), and for any field a DTO leaves open. It guarantees that whatever reaches the `Decider` is structurally well-formed.

---

## What We Learned

- **Command interceptors** implement `CommandInterceptor` and are called by the `CommandBus` before and after `decide()`. They are the right place for cross-cutting concerns that should not pollute domain logic.
- **`BeanValidationInterceptor`** reads JSR-380 annotations on command fields, runs the Jakarta Validator, and throws a **`ValidationException`** — which extends `DomainException` (a `RuntimeException`) — carrying a list of `ValidationError` records (`field`, `message`, `code`) before the command reaches the `Decider`.
- **Interceptor chain ordering**: `before()` fires left-to-right, `after()` and `onError()` fire right-to-left (like servlet filters). Validation is not first: from Chapter 9 on it sits behind authorization, so a caller without the required role is refused before validation runs, and from Chapter 10 on behind audit, so that refusal is recorded.
- **Two validation layers**: the controller's DTO `@Valid` check rejects malformed HTTP bodies at the web layer (a Spring `MethodArgumentNotValidException` → 400 with Spring Boot's default error body), while the command-bus interceptor is the defense-in-depth net that validates the command regardless of entry point, so a command built in code is checked as a request is.
- **`GlobalExceptionHandler`** maps `DomainException` (and therefore `ValidationException`) to `400 Bad Request` via its `handleDomainException` handler. No changes to the web layer were needed.
- **Every failure has its status.** Over the tutorial the handler grows into this table, the same in the Spring, Quarkus and Micronaut apps:

  | A request ends with | Answer | Added in |
  |---|---|---|
  | `DomainException` (incl. `ValidationException`), `IllegalArgumentException` | `400` with the message | Chapter 1 |
  | `SubjectForgottenException` | `410` | Chapters 1 and 7 |
  | `AuthorizationException`, `AccessRefusedException` | `403` | Chapter 9 |
  | `CircuitBreakerOpenException`, `CommandBusOverloadedException`, `CommandBusClosedException`, `LockException`, `OptimisticLockException` — the command bus's refusals that pass | `503` with `Retry-After: 5` and `{"reason": ..., "message": ...}` | Chapter 12 |
  | `LiveFeedFullException` — the open feed is full | `503` with `Retry-After: 5`, plain text | Chapter 15 |
  | anything else, e.g. an event store failure | `500` | — |
- The **domain module uses `implementation` for `jakarta.validation-api`** (not `compileOnly`) so that annotation types are present at runtime for the interceptor to read reflectively. The actual validator implementation stays in the applications (`hibernate-validator` through `spring-boot-starter-validation` in `spring-app`, `quarkus-hibernate-validator` in `quarkus-app`, `hibernate-validator` in `micronaut-app`) — the domain jar never pulls in the validator engine.

---

## Next Up

What happens when we need to change the shape of an event that's already stored? Next: event upcasting.
