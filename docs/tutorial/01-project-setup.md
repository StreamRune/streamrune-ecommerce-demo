# Chapter 1 — Project Setup

> **What you'll learn:**
> - What CQRS and Event Sourcing are, and why they matter
> - How StreamRune implements these patterns
> - How to scaffold a multi-module Gradle project for an e-commerce application
> - How to wire StreamRune's Spring Boot integration and verify that schema migrations run automatically

---

## What We're Building and Why

Over the next 17 chapters you will build a production-grade e-commerce backend from scratch. By the end you will have a system that handles products, customers, orders, payments, and inventory — all backed by a full event history that you can replay, project, and query independently on the read side.

Why not start with a REST controller and a JPA entity like most tutorials? Because when your domain grows, that approach accumulates invisible costs: read-optimised queries fighting write-optimised transactions, audit logs bolted on as afterthoughts, integrations that break when you add a new field. CQRS and Event Sourcing solve these problems at the architecture level. StreamRune gives you a tested implementation of both patterns so you can focus on your domain logic, not the plumbing.

---

## What is CQRS/Event Sourcing?

### The Problem with Traditional CRUD

In a typical CRUD application you have one model that serves both reads and writes. A `Product` entity is loaded from a row, mutated, and saved back. This works well when the domain is small, but it starts to break down as complexity grows:

- Read queries want denormalised, pre-joined data; writes want a normalised, consistent structure.
- Adding a new read concern (e.g. "how many times has this product been viewed this week?") forces changes to the write model.
- There is no intrinsic audit trail — you know the current state, but not how you got there.
- Event-driven integrations must be retrofitted with change-data-capture or polling.

### Command Query Responsibility Segregation (CQRS)

CQRS addresses the first problem by splitting the system into two explicit sides:

- **Write side** — accepts *commands* (intent to change state), validates them, and emits *events* (facts that happened).
- **Read side** — subscribes to those events and builds *read models* (projections) optimised for specific query needs.

Each side evolves independently. You can add a new read model without touching the write path, and you can refactor the write logic without breaking any query.

### Event Sourcing

Event Sourcing takes CQRS further on the write side. Instead of storing the current state of an entity (the row as it looks right now), you store the *sequence of events* that caused it to reach that state. Current state is derived on demand by replaying the event stream from the beginning.

Consider an inventory of one product. Rather than a row with `stock_level = 42`, you store:

```
ShipmentReceived { quantity: 100 }
StockReserved    { quantity: 50 }
StockReleased    { quantity: 5 }
StockReserved    { quantity: 13 }
```

Replaying these four events gives you `stock = 42`. The history is the source of truth.

### Why This Matters

- **Full audit trail** — every change is preserved as a first-class fact, not overwritten.
- **Temporal queries** — you can reconstruct the state of any aggregate at any point in time.
- **Event-driven integration** — downstream services consume the event stream directly; no polling required.
- **Debugging** — a production bug can be reproduced by replaying the exact event sequence that triggered it.

---

## What is StreamRune?

StreamRune is a Java framework for building event-sourced applications using the **Decider pattern**. A Decider is a pure function that takes the current aggregate state and a command, and returns a list of new events. Another function — the *evolve* function — takes the current state and an event and returns the next state. No side effects, no database calls, no framework magic inside your domain logic.

Around this pure core, StreamRune provides:

- **EventStore** — a PostgreSQL-backed append-only event log with optimistic concurrency.
- **CommandBus** — routes commands to Deciders, manages transactions, and publishes resulting events.
- **QueryBus** — routes queries to handlers backed by read models.
- **Projections** — listen to the event stream and maintain read models (polling or push-based).
- **Sagas** — long-running process managers that coordinate multi-step workflows across aggregates.
- **20+ infrastructure features** — encryption, circuit breakers, outbox pattern, OpenTelemetry tracing, GraalVM native image support, and more.

StreamRune works with **Spring Boot**, **Quarkus**, and **Micronaut**. This tutorial uses Spring Boot.

---

## Architecture Overview

```mermaid
graph TB
    subgraph "Write Side"
        CMD[Command] --> CB[CommandBus]
        CB --> INT[Interceptors]
        INT --> DEC[Decider]
        DEC --> EVT[Events]
        EVT --> ES[EventStore]
    end
    subgraph "Read Side"
        ES --> PROJ[Projection]
        PROJ --> VIEW[View / Read Model]
        VIEW --> QB[QueryBus]
        QB --> RESP[Response]
    end
```

Commands enter the write side via the `CommandBus`. Interceptors run cross-cutting logic (validation, authorisation, tracing) before the `Decider` processes the command and produces events. Those events are appended to the `EventStore`. On the read side, `Projections` consume the event stream and update read models. Queries are answered by the `QueryBus` directly from those read models.

---

## Prerequisites: Getting the StreamRune Artifacts

The tutorial builds against StreamRune `1.0.0-alpha-SNAPSHOT`, an unreleased preview. It is published only to the Maven Central snapshot repository (`https://central.sonatype.com/repository/maven-snapshots/`), not to Maven Central itself, so a plain `mavenCentral()` repository cannot find it. Three paths are supported — pick one and stick with it throughout the tutorial.

### Path A — Composite build (recommended)

Clone the framework repository as a sibling of your project directory:

```bash
# parent directory contains both streamrune/ and your project/
git clone https://github.com/StreamRune/streamrune.git ../streamrune
```

If you already have a StreamRune checkout elsewhere, point the composite build at it instead (the path is configured in the next step) — you do not have to clone it again.

Open `settings.gradle.kts` and add the composite build block **before** the `include(...)` call (exact copy from the real demo):

```kotlin
// Composite build: resolve StreamRune from local source when available.
// Falls back to the published StreamRune artifacts when the directory doesn't exist
// (e.g., inside a Docker build or CI without the framework checkout). The default clone
// directory of github.com/StreamRune/streamrune is lowercase, so the name matters on
// case-sensitive file systems.
val frameworkDir = file("../streamrune")
if (frameworkDir.isDirectory) {
    includeBuild(frameworkDir) {
        dependencySubstitution {
            substitute(module("org.streamrune:streamrune-core")).using(project(":streamrune-core"))
            substitute(module("org.streamrune:streamrune-runtime")).using(project(":streamrune-runtime"))
            substitute(module("org.streamrune:streamrune-test")).using(project(":streamrune-test"))
            substitute(module("org.streamrune:streamrune-crypto-api")).using(project(":streamrune-crypto:streamrune-crypto-api"))
            substitute(module("org.streamrune:streamrune-postgres-crypto")).using(project(":streamrune-crypto:streamrune-postgres-crypto"))
            substitute(module("org.streamrune:streamrune-postgres")).using(project(":streamrune-postgres"))
            substitute(module("org.streamrune:streamrune-sqlite")).using(project(":streamrune-sqlite"))
            substitute(module("org.streamrune:streamrune-spring")).using(project(":streamrune-integration:streamrune-spring"))
            substitute(module("org.streamrune:streamrune-quarkus")).using(project(":streamrune-integration:streamrune-quarkus"))
            substitute(module("org.streamrune:streamrune-micronaut")).using(project(":streamrune-integration:streamrune-micronaut"))
            substitute(module("org.streamrune:streamrune-rabbitmq-outbox")).using(project(":streamrune-outbox:streamrune-rabbitmq-outbox"))
        }
    }
}
```

With this block in place, Gradle resolves all `org.streamrune:*` coordinates directly from the framework source tree. No version number in the dependency declaration is required — the substitution rule handles it. The real file follows this block with a second one that prints which framework a build compiles against; Step 1 below shows the whole file.

### Path B — Publish to Maven Local

From the framework checkout, publish the artifacts:

```bash
cd ../streamrune
./gradlew publishToMavenLocal
cd -
```

Make `mavenLocal()` available in the `repositories` block of the root `build.gradle.kts`. The demo enables it only on request (`-PuseMavenLocal=true`), so that a stale `~/.m2` copy of the framework never shadows the published artifacts by accident:

```kotlin
repositories {
    if (providers.gradleProperty("useMavenLocal").isPresent) {
        mavenLocal()
    }
    mavenCentral()
}
```

Then pass the property to every Gradle invocation, e.g. `./gradlew build -PuseMavenLocal=true`.

Use version `1.0.0-alpha-SNAPSHOT` in every StreamRune dependency declaration throughout this tutorial.

> **Path B — stale jar risk:** `mavenLocal()` resolves whatever was last published to `~/.m2/repository`. If you have not run `./gradlew publishToMavenLocal` recently, or if the framework has gained new types (e.g. `SubjectForgottenException`) since your last publication, the local cache will be stale and compilation will fail with `cannot find symbol` errors. Re-run `./gradlew publishToMavenLocal` from the framework checkout whenever you pull new framework commits.

### Path C — The published preview build

Add the snapshot repository to the `repositories` block of the root `build.gradle.kts`, restricted to StreamRune snapshots (the root build file in Step 1 below already contains it):

```kotlin
repositories {
    mavenCentral()
    maven("https://central.sonatype.com/repository/maven-snapshots/") {
        mavenContent { snapshotsOnly() }
        content { includeGroup("org.streamrune") }
    }
}
```

Nothing else is needed: Gradle downloads the latest `1.0.0-alpha-SNAPSHOT` build. Path C is also what the demo itself falls back to when no `../streamrune` checkout exists (a Docker build, for example).

> **All dependency examples in this tutorial use Path A (composite build).** If you chose Path B or Path C, keep the same coordinates — the version is implied by the catalog entry `libs.versions.streamrune = "1.0.0-alpha-SNAPSHOT"`.

---

## What you write and what you copy

The tutorial builds the application by hand: every class of `domain`, `commands`, `queries`, `projections` and `spring-app`, the build files, `application.yml`, the Compose file and the Dockerfile are listed in the chapters, and you type or paste them. Three parts are too large to read as listings and are not about StreamRune's Spring wiring, so you copy them from the demo's repository, [github.com/StreamRune/streamrune-ecommerce-demo](https://github.com/StreamRune/streamrune-ecommerce-demo), when their chapter comes:

| Part | Chapter | What it is |
|------|---------|------------|
| `notifications-service/` | 13 | A separate Quarkus service on StreamRune's SQLite backend that consumes the integration events; the chapter explains its wiring with excerpts |
| `frontend/` | 16 | The Next.js user interface; the chapter is a guided tour of it |
| `scripts/two-backends-invariant.sh`, `scripts/wait-for-http.sh`, `scripts/money-and-stock-invariants.sql` | 17 | The script that runs two backends against one database, the wait helper it calls and the SQL checks it ends with |

Clone the repository once, beside your project (and beside `streamrune/` if you chose Path A); each of those chapters copies from this clone with a `cp` command:

```bash
git clone https://github.com/StreamRune/streamrune-ecommerce-demo.git ../streamrune-ecommerce-demo
```

The parts you copy and the tutorial's listings belong together: the clone's `docs/tutorial/` is the tutorial that matches them. If the text you are reading is an older or newer copy, check out the commit or release it came with in the clone (`git -C ../streamrune-ecommerce-demo checkout <tag or commit>`), or read the tutorial from the clone itself.

The repository also holds tests that the chapters name but do not list, most of them integration tests of the three apps. A chapter that names one says where it lives; read it there, or skip it: the steps of every chapter work without them.

---

## Step by Step

### Step 0 — Create the project and the version catalog

You need:

- **JDK 25.** Gradle provisions the toolchain for the build, but `gradle init` and the wrapper need a JDK to start.
- **Gradle 9**, installed on your machine, for the one-off `gradle init` below; every later command runs the project's own wrapper, `./gradlew` (Gradle 9.9.3 in the demo).
- **Docker** with Docker Compose, for PostgreSQL from Step 5 on and, from Chapter 13, RabbitMQ and the whole stack.
- **git**, for the framework checkout of Path A and for the parts you take from the demo's repository (see *What you write and what you copy* above).

Create an empty root directory for the project and initialise Gradle in it. `gradle init` refuses a directory that already holds files, so run `git init` afterwards, not before; `--use-defaults` answers its questions (project name, build options) with the defaults:

```bash
mkdir ecommerce && cd ecommerce
gradle init --type basic --dsl kotlin --use-defaults
```

It also writes a `gradle.properties` and the Gradle wrapper (`gradlew`, `gradle/wrapper/`); keep both.

`gradle init` writes a small version catalog of its own, `gradle/libs.versions.toml`. The project uses the demo's catalog instead, so that all modules share its dependency aliases; replace the file before writing any build file.

Create `gradle/libs.versions.toml` with the demo's complete catalog. It holds every alias any chapter's build file uses — the Spring app's, the shared modules', the notifications service's of Chapter 13 — and also those of the repository's Quarkus and Micronaut apps, which this tutorial does not build; an alias no build file asks for costs nothing:

```toml
[versions]
# Unreleased preview, published to https://central.sonatype.com/repository/maven-snapshots/
# (declared in the root build.gradle.kts). A ../streamrune checkout replaces it via the composite
# build in settings.gradle.kts.
streamrune = "1.0.0-alpha-SNAPSHOT"
# Frameworks
spring-boot = "4.2.0"
spring-dependency-management = "1.1.7"
quarkus = "3.40.1.1"
micronaut = "5.2.27"
micronaut-serde = "3.2.6"
micronaut-test = "5.2.0"
micronaut-application = "5.1.0"
micronaut-sql = "7.2.0"
# The Micronaut Micrometer module for core 5.2 (the version the micronaut-platform 5.2 BOM pairs with
# the serde, sql and test versions above).
micronaut-micrometer = "6.1.0"
# The Micronaut tracing module of the micronaut-platform 5.2 BOM: the OpenTelemetry bean and the
# spans of the HTTP server.
micronaut-tracing = "8.3.0"

# Core
# spring-app runs the Jackson that Spring Boot manages (2.21.8); this version reaches the shared
# modules, quarkus-app and micronaut-app.
jackson = "2.22.4"
postgresql = "42.7.15"
# Kept in step with the StreamRune framework build (Flyway 13 accepts PostgreSQL 18 without the "Flyway upgrade
# recommended" WARN that 10.22.0 logged). The framework's event store applies its schema at startup, so no demo
# module declares these two aliases; Flyway reaches the apps through streamrune-postgres.
flyway = "13.13.0"
slf4j = "2.0.20"

# Validation
jakarta-validation = "3.0.2"
# micronaut-app's command validator; the version Spring Boot manages for spring-app.
hibernate-validator = "9.1.6.Final"

# Messaging
rabbitmq = "5.25.0"

# Observability
# The OpenTelemetry version Spring Boot 4.2 manages: spring-app's API matches the SDK of its tracing.
opentelemetry = "1.68.0"
# The OpenTelemetry version micronaut-tracing 8.3 builds on: micronaut-app's OTLP exporter matches
# the SDK that module brings. Spring Boot and Quarkus manage the OpenTelemetry of their apps.
opentelemetry-micronaut = "1.64.0"

# Jakarta
jakarta-annotation = "3.0.0"

# Other
snakeyaml = "2.7"
# Kept in step with the StreamRune framework build: streamrune-micronaut compiles against it, and
# the Quarkus BOM manages the same version. micronaut-app's dependency-management plugin applies this
# version to the framework's request for Reactor too.
reactor = "3.9.0"

# Testing
junit = "6.1.3"
testcontainers = "2.0.5"
assertj = "3.27.7"
awaitility = "4.2.2"

# Build plugins
spotless = "7.1.0"
graalvm = "1.1.20"

[libraries]
# Jackson
jackson-databind = { module = "com.fasterxml.jackson.core:jackson-databind", version.ref = "jackson" }

# Database
postgresql = { module = "org.postgresql:postgresql", version.ref = "postgresql" }
flyway-core = { module = "org.flywaydb:flyway-core", version.ref = "flyway" }
flyway-postgresql = { module = "org.flywaydb:flyway-database-postgresql", version.ref = "flyway" }
slf4j-api = { module = "org.slf4j:slf4j-api", version.ref = "slf4j" }

# Validation
jakarta-validation-api = { module = "jakarta.validation:jakarta.validation-api", version.ref = "jakarta-validation" }
hibernate-validator = { module = "org.hibernate.validator:hibernate-validator", version.ref = "hibernate-validator" }

# Messaging
rabbitmq-client = { module = "com.rabbitmq:amqp-client", version.ref = "rabbitmq" }

# Observability
opentelemetry-api = { module = "io.opentelemetry:opentelemetry-api", version.ref = "opentelemetry" }
opentelemetry-exporter-otlp-micronaut = { module = "io.opentelemetry:opentelemetry-exporter-otlp", version.ref = "opentelemetry-micronaut" }

# Spring
spring-boot-starter-test = { module = "org.springframework.boot:spring-boot-starter-test", version.ref = "spring-boot" }

# Quarkus
quarkus-bom = { module = "io.quarkus:quarkus-bom", version.ref = "quarkus" }

# Micronaut
micronaut-jdbc-hikari = { module = "io.micronaut.sql:micronaut-jdbc-hikari", version.ref = "micronaut-sql" }
micronaut-inject = { module = "io.micronaut:micronaut-inject", version.ref = "micronaut" }
micronaut-graal = { module = "io.micronaut:micronaut-graal", version.ref = "micronaut" }
micronaut-inject-java = { module = "io.micronaut:micronaut-inject-java", version.ref = "micronaut" }
micronaut-http-server-netty = { module = "io.micronaut:micronaut-http-server-netty", version.ref = "micronaut" }
micronaut-management = { module = "io.micronaut:micronaut-management", version.ref = "micronaut" }
micronaut-micrometer-core = { module = "io.micronaut.micrometer:micronaut-micrometer-core", version.ref = "micronaut-micrometer" }
micronaut-micrometer-annotation = { module = "io.micronaut.micrometer:micronaut-micrometer-annotation", version.ref = "micronaut-micrometer" }
micronaut-tracing-annotation = { module = "io.micronaut.tracing:micronaut-tracing-annotation", version.ref = "micronaut-tracing" }
micronaut-tracing-opentelemetry-http = { module = "io.micronaut.tracing:micronaut-tracing-opentelemetry-http", version.ref = "micronaut-tracing" }
micronaut-serde-jackson = { module = "io.micronaut.serde:micronaut-serde-jackson", version.ref = "micronaut-serde" }
micronaut-serde-processor = { module = "io.micronaut.serde:micronaut-serde-processor", version.ref = "micronaut-serde" }
micronaut-test-junit5 = { module = "io.micronaut.test:micronaut-test-junit5", version.ref = "micronaut-test" }

# Jakarta
jakarta-annotation-api = { module = "jakarta.annotation:jakarta.annotation-api", version.ref = "jakarta-annotation" }

# Other
snakeyaml = { module = "org.yaml:snakeyaml", version.ref = "snakeyaml" }
reactor-core = { module = "io.projectreactor:reactor-core", version.ref = "reactor" }

# Testing
junit-bom = { module = "org.junit:junit-bom", version.ref = "junit" }
assertj-core = { module = "org.assertj:assertj-core", version.ref = "assertj" }
testcontainers-postgresql = { module = "org.testcontainers:testcontainers-postgresql", version.ref = "testcontainers" }
testcontainers-junit = { module = "org.testcontainers:testcontainers-junit-jupiter", version.ref = "testcontainers" }
testcontainers-rabbitmq = { module = "org.testcontainers:testcontainers-rabbitmq", version.ref = "testcontainers" }
awaitility = { module = "org.awaitility:awaitility", version.ref = "awaitility" }

[plugins]
spotless = { id = "com.diffplug.spotless", version.ref = "spotless" }
graalvm = { id = "org.graalvm.buildtools.native", version.ref = "graalvm" }
spring-boot = { id = "org.springframework.boot", version.ref = "spring-boot" }
spring-dependency-management = { id = "io.spring.dependency-management", version.ref = "spring-dependency-management" }
quarkus = { id = "io.quarkus", version.ref = "quarkus" }
micronaut-application = { id = "io.micronaut.application", version.ref = "micronaut-application" }
```

> The `streamrune` version is the framework preview the tutorial builds against (Path A replaces it with your checkout). Later chapters add no catalog entries: when a chapter's build file names `libs.rabbitmq.client` or `libs.plugins.quarkus`, the alias is already here.

### Step 1 — Create the Gradle project structure

Paths B and C use this same file: when `../streamrune` does not exist, the composite build block does nothing and the build uses the published artifacts.

Open `settings.gradle.kts` and replace its contents with the composite build version (Path A):

```kotlin
rootProject.name = "streamrune-ecommerce-demo"

// Composite build: resolve StreamRune from local source when available.
// Falls back to the published StreamRune artifacts when the directory doesn't exist
// (e.g., inside a Docker build or CI without the framework checkout). The default clone
// directory of github.com/StreamRune/streamrune is lowercase, so the name matters on
// case-sensitive file systems.
val frameworkDir = file("../streamrune")
if (frameworkDir.isDirectory) {
    includeBuild(frameworkDir) {
        dependencySubstitution {
            substitute(module("org.streamrune:streamrune-core")).using(project(":streamrune-core"))
            substitute(module("org.streamrune:streamrune-runtime")).using(project(":streamrune-runtime"))
            substitute(module("org.streamrune:streamrune-test")).using(project(":streamrune-test"))
            substitute(module("org.streamrune:streamrune-crypto-api")).using(project(":streamrune-crypto:streamrune-crypto-api"))
            substitute(module("org.streamrune:streamrune-postgres-crypto")).using(project(":streamrune-crypto:streamrune-postgres-crypto"))
            substitute(module("org.streamrune:streamrune-postgres")).using(project(":streamrune-postgres"))
            substitute(module("org.streamrune:streamrune-sqlite")).using(project(":streamrune-sqlite"))
            substitute(module("org.streamrune:streamrune-spring")).using(project(":streamrune-integration:streamrune-spring"))
            substitute(module("org.streamrune:streamrune-quarkus")).using(project(":streamrune-integration:streamrune-quarkus"))
            substitute(module("org.streamrune:streamrune-micronaut")).using(project(":streamrune-integration:streamrune-micronaut"))
            substitute(module("org.streamrune:streamrune-rabbitmq-outbox")).using(project(":streamrune-outbox:streamrune-rabbitmq-outbox"))
        }
    }
}

// Every build says which framework it compiles against: the sibling checkout and its revision, or
// the published artifacts (a warning). -PrequireFrameworkSibling turns the second case into a
// failure, for a run that must test the local framework source rather than a published build.
// The notice is printed while this script runs. With the configuration cache on, a build that
// reuses a cache entry runs no settings script and prints nothing; the guard still holds, because
// the sibling directory and the property are inputs of the cache entry.
val frameworkVersion: String? =
    file("gradle/libs.versions.toml").takeIf { it.isFile }?.readLines()
        ?.firstNotNullOfOrNull { Regex("""^streamrune\s*=\s*"([^"]+)"""").find(it)?.groupValues?.get(1) }
if (frameworkDir.isDirectory) {
    val revision =
        runCatching {
            providers.exec {
                commandLine("git", "-C", frameworkDir.path, "rev-parse", "--short", "HEAD")
                isIgnoreExitValue = true
            }.standardOutput.asText.get().trim()
        }.getOrNull()
    logger.lifecycle(
        "StreamRune framework: composite ../streamrune @ ${revision?.ifEmpty { null } ?: "unknown revision"}")
} else {
    val published =
        when {
            frameworkVersion == null -> "the published artifacts"
            frameworkVersion.endsWith("-SNAPSHOT") -> "Central snapshot $frameworkVersion"
            else -> "Maven Central $frameworkVersion"
        }
    val message = "StreamRune framework: $published (no ../streamrune sibling)"
    if (providers.gradleProperty("requireFrameworkSibling").map { it != "false" }.getOrElse(false)) {
        throw GradleException(
            "$message. -PrequireFrameworkSibling needs a framework checkout in ../streamrune: " +
                "git clone https://github.com/StreamRune/streamrune.git ../streamrune")
    }
    logger.warn(message)
}

include(
    "domain",
    "commands",
    "queries",
    "projections",
    "spring-app"
)
```

> **Directory placement (composite build):** The `file("../streamrune")` path in `settings.gradle.kts` is resolved relative to the project root. Your project directory must therefore sit **beside** the `streamrune/` checkout, not inside it or elsewhere. For example, if StreamRune is at `~/projects/streamrune`, create this project at `~/projects/ecommerce`. If you placed it somewhere else, either move the project or change the path in `settings.gradle.kts` to an absolute path pointing at your StreamRune checkout. If the directory check (`frameworkDir.isDirectory`) is false, Gradle skips the composite build and falls back to the published preview artifacts on the Maven Central snapshot repository (and to `mavenLocal()` only when you pass `-PuseMavenLocal=true`). Every build says which one it uses: `StreamRune framework: composite ../streamrune @ <revision>` with the checkout in place, the warning `StreamRune framework: Central snapshot 1.0.0-alpha-SNAPSHOT (no ../streamrune sibling)` without it. Pass `-PrequireFrameworkSibling` to make the second case fail the build. If you see compile errors for types that are present in the StreamRune source (e.g. `SubjectForgottenException`), look for that warning and check the path first.
>
> **Note:** `rootProject.name` does not affect composite build resolution. Gradle matches the included build by the directory path passed to `includeBuild(...)`, not by the project name. You may name the root project whatever you like.

> The real demo's `settings.gradle.kts` also includes `"quarkus-app"` and `"micronaut-app"`, since it ships all three runtime apps, and `"notifications-service"`, which Chapter 13 adds. This tutorial targets Spring Boot, so the two runtime apps are omitted here. Everything else in the file is identical.

Create the module directories:

```bash
mkdir -p domain/src/main/java
mkdir -p commands/src/main/java
mkdir -p queries/src/main/java
mkdir -p projections/src/main/java
mkdir -p spring-app/src/main/java
mkdir -p spring-app/src/main/resources
```

### Step 2 — Configure the root build file

Replace `build.gradle.kts` at the root:

```kotlin
plugins {
    java
    alias(libs.plugins.spotless) apply false
}

// On JDK 25 the Graal JIT is not supported with StreamRune: a GraalVM JDK must run with
// -XX:-UseJVMCICompiler (StreamRune's production guide, "Supported JVMs"). The tests and the run
// tasks get it, after the unlock flag that lets every other JDK 25 accept it. The notifications
// service of Chapter 13 reads the list from here for its own run tasks.
val graalJitWorkaround =
    listOf(
        "-XX:+UnlockExperimentalVMOptions",
        "-XX:-UseJVMCICompiler",
    )
extra["graalJitWorkaround"] = graalJitWorkaround

subprojects {
    apply(plugin = "java-library")
    apply(plugin = "com.diffplug.spotless")

    group = "org.streamrune.ecommerce"
    version = "0.1.0-SNAPSHOT"

    java {
        toolchain {
            languageVersion.set(JavaLanguageVersion.of(25))
        }
    }

    tasks.withType<JavaCompile> {
        options.compilerArgs.addAll(listOf("--enable-preview"))
    }

    tasks.withType<Test> {
        useJUnitPlatform()
        jvmArgs("--enable-preview")
        jvmArgs(graalJitWorkaround)
    }

    tasks.withType<JavaExec> {
        jvmArgs(graalJitWorkaround)
    }

    repositories {
        // Opt-in only (./gradlew -PuseMavenLocal=true ...): a stale ~/.m2 copy of the framework must
        // never shadow the published artifacts by accident.
        if (providers.gradleProperty("useMavenLocal").isPresent) {
            mavenLocal()
        }
        mavenCentral()
        // StreamRune 1.0.0-alpha-SNAPSHOT is an unreleased preview published only to the Central
        // snapshot repository; it serves the org.streamrune snapshots and nothing else. When
        // ../streamrune exists, the composite build in settings.gradle.kts replaces these
        // artifacts with the local framework source.
        maven("https://central.sonatype.com/repository/maven-snapshots/") {
            mavenContent { snapshotsOnly() }
            content { includeGroup("org.streamrune") }
        }
    }

    dependencies {
        val libs = rootProject.the<VersionCatalogsExtension>().named("libs")
        testImplementation(platform(libs.findLibrary("junit-bom").get()))
        testImplementation("org.junit.jupiter:junit-jupiter")
        testRuntimeOnly("org.junit.platform:junit-platform-launcher")
    }

    configure<com.diffplug.gradle.spotless.SpotlessExtension> {
        setEnforceCheck(false)
        java {
            googleJavaFormat("1.34.1")
            removeUnusedImports()
        }
    }
}
```

> This demo enables Java 25 preview features at compile time (`--enable-preview` on the `JavaCompile` task) and test time (`jvmArgs("--enable-preview")` on the `Test` task). The `bootRun` task does **not** set `--enable-preview` and runs fine because the demo currently uses no Java preview language features at runtime. StreamRune itself uses only finalized Java 25 features and does **not** require the flag — `--enable-preview` here is the demo's own choice, not a framework requirement.
>
> **On a GraalVM JDK, the JVM needs `-XX:-UseJVMCICompiler`.** On JDK 25 the Graal JIT — the JIT a GraalVM JDK, such as GraalVM CE or Oracle GraalVM, runs with — is not supported with StreamRune, and StreamRune refuses to start on it. A GraalVM JDK must run with `-XX:-UseJVMCICompiler`, which selects the C2 JIT; the production guide of StreamRune, section "Supported JVMs", lists the supported JVMs. The root build file above gives the flag to every JVM that runs the application or its tests: the tests (`Test`) and the applications' run tasks (`bootRun` and every other `JavaExec`; the demo's `quarkus-app` and the notifications service of Chapter 13 add it to `quarkusDev` and `quarkusRun`, which is why the root build also hands the list to the other build files as `extra["graalJitWorkaround"]`). On a JDK 25 without the Graal JIT, such as Temurin, the flag is experimental and C2 is already the JIT; the build passes it after `-XX:+UnlockExperimentalVMOptions`, which every JDK 25 HotSpot build we ran accepts, so it sets the pair whatever JDK you have. A JVM you start yourself — `java -jar`, a run configuration of your IDE — needs `-XX:-UseJVMCICompiler` on its own command line when it runs on a GraalVM JDK. The Docker images of Chapter 13 run on Temurin and need nothing.
>
> The `spotless` plugin enforces Google Java Format across all subprojects. `setEnforceCheck(false)` means the format check does not fail CI by default — run `./gradlew spotlessApply` to auto-format all Java files.

### Step 3 — Add StreamRune dependencies to domain and commands

Create `domain/build.gradle.kts`:

```kotlin
plugins {
    java
}

dependencies {
    val sr = libs.versions.streamrune.get()
    implementation("org.streamrune:streamrune-core:$sr")
    implementation("org.streamrune:streamrune-crypto-api:$sr")
    implementation(libs.jackson.databind)
    // Use implementation (not compileOnly) so validation annotations are available at runtime
    implementation(libs.jakarta.validation.api)
}
```

Create `commands/build.gradle.kts`:

```kotlin
plugins {
    java
}

dependencies {
    val sr = libs.versions.streamrune.get()
    implementation(project(":domain"))
    implementation("org.streamrune:streamrune-core:$sr")
    implementation(libs.jackson.databind)

    testImplementation("org.streamrune:streamrune-test:$sr")
    testImplementation(libs.assertj.core)
}
```

Create `queries/build.gradle.kts`:

```kotlin
plugins {
    java
}

dependencies {
    val sr = libs.versions.streamrune.get()
    implementation(project(":domain"))
    implementation("org.streamrune:streamrune-core:$sr")
}
```

Create `projections/build.gradle.kts`:

```kotlin
plugins {
    java
}

dependencies {
    val sr = libs.versions.streamrune.get()
    implementation(project(":domain"))
    implementation(project(":queries"))
    implementation("org.streamrune:streamrune-core:$sr")
    implementation(libs.jackson.databind)
}
```

> **Note on `jakarta.validation-api` in `domain`:** The annotation `@Valid` and friends live in this jar. Using `implementation` (not `compileOnly`) ensures they are present at runtime for the `BeanValidationInterceptor` to read reflectively. Chapter 3 adds the annotation to command records; the validator implementation itself stays in `spring-app`.

### Step 4 — Configure the spring-app module

Create `spring-app/build.gradle.kts`:

```kotlin
plugins {
    java
    alias(libs.plugins.spring.dependency.management)
    alias(libs.plugins.spring.boot)
}

val sr = libs.versions.streamrune.get()

dependencies {
    implementation(project(":domain"))
    implementation(project(":commands"))
    implementation(project(":queries"))
    implementation(project(":projections"))

    // StreamRune Spring integration and PostgreSQL EventStore
    implementation("org.streamrune:streamrune-spring:$sr")
    implementation("org.streamrune:streamrune-postgres:$sr")
    implementation("org.streamrune:streamrune-runtime:$sr")
    implementation("org.streamrune:streamrune-crypto-api:$sr")
    implementation("org.streamrune:streamrune-postgres-crypto:$sr")

    // Jackson (Spring Boot 4.0 uses Jackson 3.x internally; StreamRune needs Jackson 2.x)
    implementation("com.fasterxml.jackson.core:jackson-databind")

    // The OpenTelemetry API, the one StreamRune's tracing reaches OpenTelemetry through once an
    // SDK is present (Chapter 15 adds Spring Boot's). StreamRune's Spring integration also starts
    // without it.
    implementation(libs.opentelemetry.api)

    // Spring Boot starters
    implementation("org.springframework.boot:spring-boot-starter-web")
    implementation("org.springframework.boot:spring-boot-starter-webflux")  // required for Ch15 SSE
    implementation("org.springframework.boot:spring-boot-starter-jdbc")
    implementation("org.springframework.boot:spring-boot-starter-validation")
    implementation("org.springframework.boot:spring-boot-starter-actuator")

    implementation("org.postgresql:postgresql")

    testImplementation(libs.spring.boot.starter.test)
}
```

> `spring-boot-starter-webflux` is added now because Chapter 15 (Server-Sent Events) streams `Flux<ServerSentEvent<String>>` from the reactive stack (Spring WebFlux and Reactor). Adding it here prevents a compilation failure when you reach that chapter.
>
> The project has no Spring Security, and StreamRune's Spring integration needs none: it starts without `spring-security-core`, in the JVM and in a native image alike. With the jar on the classpath, the integration would take a request's user, and its role, from the Spring Security principal; Chapter 9 decides where the demo's request identity comes from instead. `opentelemetry-api` is optional for the integration: without it StreamRune traces nothing. The catalog of Step 0 defines its alias, at the version Spring Boot manages, so that the API matches the SDK Chapter 15 adds.

### Step 5 — Start PostgreSQL

StreamRune's PostgreSQL EventStore needs a running database, and nothing more: an **empty** database is enough. This demo lets StreamRune auto-configure the event store (the Spring auto-configuration in `streamrune-spring` picks up the `EventTypeRegistry` bean you define, plus the crypto engine and upcaster beans added in later chapters), and the auto-configured factory creates the schema itself when the application starts. It runs the Flyway baseline bundled in the `streamrune-postgres` jar (`db/streamrune-migration/`) and records it in its own history table, `flyway_schema_history_streamrune`, so it never collides with migrations of your own. You write no DDL and copy no schema file.

The database runs in Docker, described by a Compose file that later chapters extend with the rest of the stack. Create `docker-compose.yml` in the project root:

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

volumes:
  pgdata:
```

Start PostgreSQL:

```bash
docker compose up -d postgres
```

The `pgdata` volume keeps the database between restarts, so the products, customers and orders you create in one chapter are still there in the next. `docker compose down` stops the container and keeps the volume; `docker compose down -v` deletes it too, and the next start begins with an empty database.

> **Why `postgres:17`:** StreamRune requires PostgreSQL 17 or newer (its CI tests 17 and 18) and refuses an older server at startup — `PostgresEventStoreFactory.create()` throws `UnsupportedServerVersionException` before it touches the schema, whatever `streamrune.event-store.schema.auto-initialize` says. The demo's containers, tests and `docker-compose.yml` all use 17, the oldest supported version.

Wait a few seconds for the container to initialise, then check that the database answers:

```bash
docker compose exec postgres psql -U postgres -d streamrune_ecommerce -c "\dt"
```

It prints `Did not find any relations.` — the database is empty until the application's first start (Step 8).

> **Tip:** The application itself runs outside Docker, with `./gradlew :spring-app:bootRun`, through Chapter 12. Chapter 13 adds RabbitMQ, the backend and the notifications service to `docker-compose.yml`, Chapter 16 the frontend and Chapter 17 a second backend; from Chapter 13 on, `docker compose up` can start the whole stack.

### Step 6 — Configure the datasource

Create `spring-app/src/main/resources/application.yml`:

```yaml
server:
  port: 8080

spring:
  datasource:
    url: jdbc:postgresql://localhost:5432/streamrune_ecommerce?socketTimeout=32
    username: postgres
    password: postgres
    driver-class-name: org.postgresql.Driver
  jpa:
    hibernate:
      ddl-auto: none

streamrune:
  event-store:
    schema:
      # The framework creates its own schema at startup (this is also the default): the event
      # store's Flyway series (classpath:db/streamrune-migration, history table
      # flyway_schema_history_streamrune). The demo ships no DDL of its own; an empty database is
      # all the app needs.
      auto-initialize: true
  projections:
    auto-discovery:
      enabled: false

management:
  endpoints:
    web:
      exposure:
        include: health,metrics
```

The datasource URL carries `socketTimeout=32` (seconds): it makes the PostgreSQL driver give up on a connection whose server has silently vanished, instead of waiting for TCP to time out, which would hold an append's in-flight permit for minutes. It must stay above the event store's statement timeout (`streamrune.event-store.statement-timeout`, 30 seconds by default) plus one second, so that a slow statement is cancelled by the server first and a timeout from the driver means a dead connection; the framework warns at startup when it is missing or lower.

A word on the `streamrune.*` block. No key selects the event store: `streamrune-spring` carries the PostgreSQL event store, and its auto-configuration builds it once the application has a `DataSource` bean, which Spring Boot creates from the `spring.datasource.*` keys above. `streamrune.event-store.schema.auto-initialize` runs the framework's Flyway migrations when the application starts (Step 8).

`streamrune.projections.auto-discovery.enabled: false` turns off auto-discovery of projections on the classpath. The tutorial wires projections explicitly via `MultiProjectionRunner` (Chapter 5), so auto-discovery would conflict with the manual wiring.

Every key the framework binds, with its default, is in its [configuration reference](https://github.com/StreamRune/streamrune/blob/main/docs/guide/configuration.md); the projections' catch-up polling interval, for one, is `streamrune.polling-interval` (`5s` unless configured), which Chapter 5 comes back to.

> The real demo also ships an `application.properties` alongside this `application.yml`. It carries the same datasource defaults plus `spring.sql.init.mode=never`, which the native-image build needs at AOT processing time. You do not need it for the plain `bootRun` in this chapter; it matters only for the native build (Chapter 17, *Deploy to production*).

### Step 7 — Create the application entry point

Create `spring-app/src/main/java/org/streamrune/ecommerce/spring/SpringEcommerceApplication.java`:

```java
package org.streamrune.ecommerce.spring;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class SpringEcommerceApplication {
  public static void main(String[] args) {
    SpringApplication.run(SpringEcommerceApplication.class, args);
  }
}
```

> The class is called `SpringEcommerceApplication` to distinguish it from any Quarkus or Micronaut entry points you might add later. The log line on startup will read `Started SpringEcommerceApplication`.

### Step 7a — Create `GlobalExceptionHandler`

This handler maps framework and domain exceptions to HTTP status codes. Later chapters rely on it being present; create it now.

Create `spring-app/src/main/java/org/streamrune/ecommerce/spring/config/GlobalExceptionHandler.java`:

```java
package org.streamrune.ecommerce.spring.config;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.streamrune.core.DomainException;
import org.streamrune.core.crypto.SubjectForgottenException;

@RestControllerAdvice
public class GlobalExceptionHandler {

  @ExceptionHandler(DomainException.class)
  public ResponseEntity<String> handleDomainException(DomainException e) {
    return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(e.getMessage());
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
}
```

`DomainException` is thrown by `Decider.decide()` when a business rule is violated (e.g. trying to ship a cancelled order). `ValidationException` (from `BeanValidationInterceptor`) and `AuthorizationException` (from `AnnotationAuthorizationInterceptor`) both extend `DomainException`, so the `DomainException` handler already maps them to `400 Bad Request`. The separate `IllegalArgumentException` handler catches the plain `IllegalArgumentException`s that record compact constructors and other guards throw (also `400`). Among them is the command bus's refusal of an aggregate id that is blank or contains a control character, which `AggregateId.of` raises in the id extractor (chapter 2). The `SubjectForgottenException` handler returns `410 Gone` and supports the GDPR forget flow you build in a later chapter — `SubjectForgottenException` comes from `org.streamrune.core.crypto`, not the domain hierarchy, so it needs its own mapping.

### Step 7b — Create `CorsConfig`

The frontend (Chapter 16) runs on port 3000 and needs CORS headers. Create the config now so you never have to debug CORS later. `exposedHeaders` lets the page read the `Retry-After` of an answer: a browser shows a page of another origin only a short safelist of response headers unless the answer names more, and the page waits that long before it sends a refused command again (Chapter 12, Step 2b; Chapter 16). `allowCredentials(false)` is Spring's default, written out: the caller is two request headers (Chapter 9), never a cookie, so no answer allows credentials, and a browser shows another origin no answer to a request it sent with its cookies. The Quarkus and Micronaut apps set the same in their configuration.

Create `spring-app/src/main/java/org/streamrune/ecommerce/spring/config/CorsConfig.java`:

```java
package org.streamrune.ecommerce.spring.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.servlet.config.annotation.CorsRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

@Configuration
public class CorsConfig {
  @Bean
  public WebMvcConfigurer corsConfigurer() {
    return new WebMvcConfigurer() {
      @Override
      public void addCorsMappings(CorsRegistry registry) {
        registry
            .addMapping("/api/**")
            .allowedOrigins("http://localhost:3000")
            .allowedMethods("*")
            .allowedHeaders("*")
            .exposedHeaders("Retry-After")
            // The caller is two request headers, never a cookie: no answer allows credentials.
            .allowCredentials(false);
      }
    };
  }
}
```

### Step 7c — The `legacyObjectMapper` bean

Spring Boot 4.x ships with Jackson 3.x as its primary `ObjectMapper`. StreamRune's components that take an `ObjectMapper` (`PostgresSagaStore`, `DeadLetterRetryRunner`, etc.) were built against Jackson 2.x. The two major versions have different package names (`com.fasterxml.jackson` vs `tools.jackson`) and are not wire-compatible.

To prevent a `ClassNotFoundException` at runtime you must expose a Jackson 2.x `ObjectMapper` bean explicitly. Spring Boot will prefer the existing Jackson 3.x auto-configured bean for its own use; StreamRune beans will ask for this one by type.

Create `spring-app/src/main/java/org/streamrune/ecommerce/spring/config/StreamRuneConfig.java` as the complete (minimal) file below. Chapter 2 adds the `eventTypeRegistry` and `commandBus` beans to this same class — the `EventStore` itself is auto-configured by `streamrune-spring`, so you never declare it. Every chapter that changes this class shows the whole file as it stands at the end of that chapter, so your file can always be compared with the listing, or replaced by it.

```java
package org.streamrune.ecommerce.spring.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
public class StreamRuneConfig {

  // Spring Boot 4.0 auto-configures Jackson 3.x (tools.jackson.databind.ObjectMapper).
  // StreamRune framework still uses Jackson 2.x — provide the legacy ObjectMapper explicitly.
  @Bean
  public ObjectMapper legacyObjectMapper() {
    return JsonMapper.builder().build();
  }
}
```

Spring Boot will prefer its own Jackson 3.x bean; StreamRune beans ask for this one by type. You will see it referenced in the `PostgresSagaStore` wiring in Chapter 11.

> **Forward note:** Chapter 14 adds an `@ImportRuntimeHints(EcommerceNativeHints.class)` annotation to this class, and the `EcommerceNativeHints` class itself, for the GraalVM native build: the sealed command roots must be registered for reflection there. Chapter 17 (*Deploy to production*) builds the binary. JVM `bootRun` needs neither.

### Step 8 — Start the application and verify it connects

Run the Spring Boot application:

```bash
./gradlew :spring-app:bootRun
```

On startup you should see the application connect to PostgreSQL and finally log `Started SpringEcommerceApplication`. No projection runner starts yet: the application has no read side until Chapter 5 adds the `MultiProjectionRunner` bean, and `streamrune.projections.auto-discovery.enabled: false` keeps the framework from building one. On this first start the log also shows Flyway creating the schema: it finds the empty database, creates `flyway_schema_history_streamrune` and applies the baseline (`Migrating schema "public" to version "001 - streamrune baseline"`). On every later start it finds the baseline recorded and changes nothing.

> **Where the schema comes from.** This demo uses the auto-configured event store: `postgresEventStoreFactory` builds `PostgresEventStore` from the `EventTypeRegistry`, crypto engine, and upcaster beans you define. With `streamrune.event-store.schema.auto-initialize: true` (the default, spelled out in Step 6) that factory first applies the Flyway baseline bundled in the `streamrune-postgres` jar, then validates the schema and refuses to start if a table or column it needs is missing. Chapter 6 adds a crypto engine; from then on the factory applies a second bundled series, the crypto tables, on its own history table. `flyway-core` arrives transitively as an `api` dependency of `streamrune-postgres`; you never add it yourself. An application whose database user may not run DDL sets the property to `false` and applies the same scripts out of band — StreamRune's production guide covers that setup.

Check the tables the first start created:

```bash
docker compose exec postgres psql -U postgres -d streamrune_ecommerce \
  -c "\dt"
```

You should see several tables including `event_stream`, `snapshot_store`, `subscription_checkpoint`, and `audit_log`, plus the history table `flyway_schema_history_streamrune`. `subscription_checkpoint` is where an event subscription records how far into the event stream it has read. The projections of Chapter 5 keep their checkpoints elsewhere, beside their read models, in a table of the read-model store, `readmodel_checkpoint`: it appears once the application wires its first projection runner.

The application exposes a health endpoint at `http://localhost:8080/actuator/health`. Open it in a browser or run:

```bash
curl http://localhost:8080/actuator/health
```

A response with `"status":"UP"` (Spring Boot adds the names of its health groups: `{"groups":["liveness","readiness"],"status":"UP"}`) confirms the application is connected to the database and all subsystems are healthy.

---

## What We Learned

- **CQRS** separates commands (writes) from queries (reads), allowing each side to evolve independently without compromising the other.
- **Event Sourcing** stores the sequence of events that led to the current state, rather than the state itself — enabling full audit trails and temporal queries.
- **StreamRune** implements these patterns via the Decider pattern: a pure function that maps (State, Command) → [Events] and (State, Event) → State.
- **EventStore** is the append-only log at the heart of the write side. StreamRune provides a PostgreSQL-backed implementation with optimistic concurrency built in.
- **Schema provisioning** — StreamRune's PostgreSQL event store applies its bundled Flyway baseline on startup (`streamrune.event-store.schema.auto-initialize: true`, the default) and records it in its own history table. The demo starts from an empty database and ships no DDL.
- **Multi-module project structure** keeps domain logic (`domain`, `commands`, `queries`, `projections`) cleanly separated from the infrastructure wiring (`spring-app`). Domain modules have zero framework dependencies; they only know about `streamrune-core`.

---

## Next Up

In the next chapter, we'll create our first aggregate — `Product` — and learn the Decider pattern in depth. You'll write your first command, your first event, and see how StreamRune routes them through the `CommandBus` to the `EventStore`.
