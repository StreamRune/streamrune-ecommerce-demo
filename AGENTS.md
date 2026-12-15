# AGENTS.md

Instructions for coding agents, and a reference for anyone who works on the StreamRune e-commerce
demo. Licensing, the Developer Certificate of Origin and commit messages are in `CONTRIBUTING.md`.

## 1. The repository

The demo is a complete CQRS and event-sourcing shop built on the StreamRune framework: five
aggregates (Product, Order, Customer, Payment, Inventory), projections, sagas, the transactional
outbox and the framework's other features. The same domain code runs in three applications, one per
framework, and each application adds only the HTTP transport and the wiring.

| Module | What it holds | Its tests need Docker |
|---|---|---|
| `domain/` | Events, commands, aggregate state, value types | no |
| `commands/` | The deciders: domain logic without I/O | no |
| `queries/` | The read-model views and the owner-or-admin access rule | no |
| `projections/` | The projections that build the views, and the reads as one caller may see them | no |
| `spring-app/` | The Spring Boot application, port 8080 | yes (the docs tests, `docsTest`, do not) |
| `micronaut-app/` | The Micronaut application, port 8081 | yes |
| `quarkus-app/` | The Quarkus application, port 8082 | yes |
| `notifications-service/` | A Quarkus service on StreamRune's SQLite backend that consumes the integration events the outbox publishes to RabbitMQ and records each one once in one SQLite file, port 8090 | yes |
| `frontend/` | The Next.js frontend, port 3000, and its Playwright suite | — |

Where each topic is written down:

- `README.md`: the architecture, running the stack, the REST API and who may call what, native
  images.
- `docs/tutorial/`: seventeen chapters that build this application from an empty project, one
  framework feature at a time (`01-project-setup.md` to `17-full-demo.md`).
- `frontend/README.md`: the frontend, its scripts and its Playwright suite.

## 2. Build and test

**The framework comes from Maven Central unless you ask for a checkout.** The demo compiles
against the StreamRune release `gradle/libs.versions.toml` names (`1.0.0`). `-PstreamruneLocal`
makes `settings.gradle.kts` include `../streamrune` as a composite build, and the demo then compiles
against that source; `-PstreamruneLocal=<path>` names another checkout, and a missing one fails the
build. Every build says which, either `StreamRune framework: Maven Central 1.0.0` or
`StreamRune framework: composite ../streamrune @ <revision>`. For a change that needs framework API
the release lacks, clone the framework next to the demo and pass the property:

    git clone https://github.com/StreamRune/streamrune.git ../streamrune
    ./gradlew build -PstreamruneLocal

The build uses a Java 25 toolchain that Gradle finds among the installed JDKs and does not download,
so install a JDK 25 first (GraalVM CE 25.0.1 builds the native images). Every module compiles, and
runs its tests, with `--enable-preview`.

| Command | What it runs | Typical wall time |
|---|---|---|
| `./gradlew quickCheck` | Compiles every module, runs `spotlessCheck`, the tests of `domain`, `commands`, `queries` and `projections`, the docs tests (`:spring-app:docsTest`, section 5) and the soak harness's tests (`soakHarnessTest`, needs `python3`) and, when `frontend/node_modules` exists, `npm run typecheck` and `npm run lint` in `frontend/` | about 20 seconds when the docs tests run, a few seconds when they are up to date |
| `./gradlew build` | Every module's tests, the Testcontainers suites of the three applications and the notifications service included, the soak harness's tests (`soakHarnessTest`) and `spotlessCheck`. Needs Docker and `python3` (3.10 or later). | about 6 minutes; the Spring application's suite is the longest |
| `./gradlew :spring-app:test` | One application's suite (likewise `:quarkus-app:test`, `:micronaut-app:test`). Needs Docker. | |
| `./gradlew :spring-app:docsTest` | The tutorial tests, the catalog test and the public-text ratchet (section 5), without Docker; `--tests "*TutorialLedgerTest"` narrows it to one | about 15 seconds |
| `./gradlew :spring-app:test --tests "*TutorialChaptersStartIT"` | The tutorial test that starts every chapter's project. Needs Docker. | about 2 minutes |
| `docker compose up -d postgres rabbitmq`, then `./gradlew :spring-app:bootRun` | One application against local PostgreSQL and RabbitMQ (`:micronaut-app:run`, `:quarkus-app:quarkusDev`) | |
| `./gradlew :spring-app:bootJar :notifications-service:quarkusBuild`, then `docker compose up` | The full stack of the README's Quick Start | |
| the same, then `docker compose --profile two-backends up -d --build` | Adds `backend-2`, a second Spring backend on the same database (port 8091), for the two-backend runs of the README and Chapter 17 | |
| `scripts/native-image-smoke-test.sh spring` (or `quarkus`, `micronaut`, `all`) | Builds an application as a native image and probes it on an empty database: health, the schema, a command and its read model, a dead-letter replay, a saga, the customer's order list, an order the inventory cannot fill, shutdown. Needs Docker and a GraalVM JDK 25 on `PATH`. | |

In `frontend/`, after `npm ci`:

- `npm run typecheck` and `npm run lint`.
- `npm test` runs the Playwright suite (install the browser once with
  `npx playwright install chromium`). It needs no backend: most specs mock it, and the specs that
  need one skip when nothing answers on `http://localhost:8080`.
- `npm run test:live` runs the same suite with `E2E_REQUIRE_BACKEND=1` against a running stack, where
  an unreachable backend fails the run instead of skipping.

- **`quickCheck` is the inner loop, `build` is the gate.** A green `quickCheck` says nothing about
  the applications' suites: run `./gradlew build` before every pull request (with
  `-PstreamruneLocal` and the framework branch the change needs checked out in `../streamrune`,
  when it needs one).
- **Exit codes.** Never pipe Gradle through `tail`, `grep` or `head` when its result matters: the
  pipeline reports the status of its last command, not Gradle's. Redirect and print the status
  instead, `./gradlew build > build.log 2>&1; echo "EXIT=$?"`, and start a full build in the
  background.
- **No schema scripts.** The applications create the framework's tables when they start
  (`streamrune.event-store.schema.auto-initialize=true` applies the Flyway migrations the framework
  ships, the read-model series with `readmodel_checkpoint` included), and the projections create
  their `<name>_view` tables on first use.
- **CI.** The required checks of a pull request are `Spring backend integration tests`,
  `Quarkus backend integration tests`, `Micronaut backend integration tests`, `Shared module tests`
  (which also runs `spotlessCheck` and the docs tests) and `dco`. CI builds against the StreamRune
  release from Maven Central, the version `gradle/libs.versions.toml` names. The
  other jobs and workflows run the README's run paths (Docker Compose, `bootRun`, the live
  Playwright suite), the mocked Playwright suite and the native-image smoke test.

## 3. Conventions

- **The domain stays framework-agnostic.** The shared modules know no Spring, Quarkus or Micronaut
  type; the applications add only transport and wiring.
- **The three applications serve the same REST API.** A change to an endpoint, its authorization or
  its configuration lands in all three, with a test in each application's suite.
- **Explicit code.** What an application wires is in its configuration classes, and the main code
  defines no annotations of its own.
- **Commits** follow Conventional Commits with a scope, for example `fix(spring-app): …` (template:
  `.gitmessage`). Sign off every commit with `git commit --signoff`: the `dco` check rejects a
  commit without the trailer.
- **Pull requests** go to `main` and are squash-merged.
- **Formatting** is google-java-format through Spotless, and it is enforced: `check` runs
  `spotlessCheck`, so `build` fails on a formatting violation (and so does `quickCheck`), and the
  required `Shared module tests` check runs `spotlessCheck` for every module in CI.
  `./gradlew spotlessApply` fixes what it reports.

## 4. Testing conventions

- **A failing test first.** Every behaviour change starts with a test that fails without it.
- **One mutant per fix.** Prove that the test guards the change: remove the change, run the covering
  tests, see them fail, restore it.
- **Where a test belongs.** Decider tests in `commands/` use the framework's `DeciderFixture`; the
  access rules and the projections are tested in their modules; each application's suite drives the
  REST API against PostgreSQL 17 and RabbitMQ containers.
- **One application context for the Spring suite.** The Spring integration tests extend
  `AbstractIntegrationTest`: one set of containers and one application context serve every class. A
  class that changes the context's configuration (an `@Import` of its own, a mocked bean, other
  properties) starts a second application context, with its own pollers and runners, against the
  same database.

## 5. The tutorial follows the code

- **Every change to the demo updates the tutorial in the same pull request:** the chapter that shows
  the code, and every later chapter that lists or describes the same file, endpoint or behaviour.
- **A listing of a whole file** (it starts with its `package` declaration) shows the file as it
  stands at the end of its chapter, so a reader's file equals the listing. A chapter that changes a
  file the tutorial lists lists it again in full: `StreamRuneConfig` once in every chapter that
  changes it, in a collapsed block at the end of the chapter's configuration steps, and the bean
  methods the text shows on their own are excerpts of that listing. Each listing of
  `StreamRuneConfig` grows out of the one before it: a change to a bean reaches every listing from
  its chapter on, and a line a chapter rewrites instead of extending is named, with its bean and
  the two chapters, in the compile test's list of rewrites. The last listing of a file is the file
  in the repository. A class a listing uses is listed in full in that chapter or an earlier one,
  never later.
- **Steps use what exists.** Every product, customer or order id, endpoint, port and request header a
  chapter's `curl` steps and `localhost` addresses use was created or introduced in that chapter or
  an earlier one. The ledger in `TutorialLedgerTest` says where each was introduced; a step that
  needs a new one adds its entry.
- **The tutorial tests** in `spring-app` (`org.streamrune.ecommerce.spring.docs`):
  `TutorialListingsCompileTest` builds, for every chapter, the project a reader has at its end (the
  last listing of every file up to it) and compiles it against the framework and the third-party
  libraries alone, without the demo's own classes (a probe of a demo class proves they are not on
  that classpath); it also checks that the last listing of every file is the repository's file,
  that each listing of `StreamRuneConfig` grows out of the one before, that a bean method a chapter
  shows is an excerpt of that chapter's listing of its class, that a block declaring a file of the
  repository starts with its `package` line, and that the imports the fragments show resolve.
  `TutorialChaptersStartIT` starts each chapter's project: it compiles the project's main sources
  as the compile test does (with `-parameters`, as the reader's Spring Boot build does) and starts
  `SpringEcommerceApplication` in a JVM of its own against a database of its own on the test
  PostgreSQL, so a bean nothing declares, two beans of one injected type or a builder that refuses
  its configuration fails the chapter, with Spring's report. A project that starts runs on for one
  polling interval and is asked for its health once: a health that is not `UP`, or a line at
  `ERROR` in its log by then, fails the chapter too, so a subscription or a runner whose thread
  dies after the start is found. The reader's `application.yml` is
  chapter 1's listing with every later `yaml` block merged into it whose introducing line names
  `spring-app/src/main/resources/application.yml`: a chapter that adds configuration names the
  file there, and after the last chapter the merged file must be the repository's, key for key.
  Both tests give the reader's project the framework and every library of the test's own
  classpath, whatever the chapters' build files declare: a dependency a chapter forgets to add
  fails neither of them, so a chapter that uses a new library shows the line that adds it.
  `TutorialLedgerTest` checks every step against the ledger and the ledger against the chapters (a
  `curl` command without an `http://` address fails, and an id the ledger calls `listed` must be
  named by a listing of a main source file, not by a test's fixture); `TutorialStackFilesListingTest` checks the
  listings of `docker-compose.yml`, `Dockerfile.backend` and `notifications-service/Dockerfile`
  against the repository's files (an earlier Compose listing is the file with the later chapters'
  services left out; every Compose or Dockerfile block is one of them);
  `TutorialNotificationsServiceTest` checks that every code block of chapter 13's step on the
  notifications service, a Quarkus module the reader copies, is a part of the module's sources,
  and that chapter 1's root build sets every root property the module's build file reads;
  `TutorialCatalogListingTest` checks chapter 1's excerpt of `gradle/libs.versions.toml` against
  the catalog, and `VersionCatalogAliasesTest` that every alias and version of the catalog is used
  by a build file of the demo or a build listing of the tutorial, a `kotlin` or `kts` block (the
  Flyway pair is kept on purpose); `TutorialMetricNamesTest` checks that every meter name the
  tutorial and the README give is one the framework registers; `TutorialInterceptorOrderTest`
  checks every interceptor chain the tutorial shows against the framework's order;
  `TutorialSettingsListingTest` checks that chapter 1's `settings.gradle.kts` listings are the
  demo's own file, apart from the `include(...)` modules the chapter names. These run in
  `:spring-app:docsTest`, without Docker (`check`, `quickCheck` and the `Shared module tests` check
  run it), which re-runs them whenever a chapter, a README or another file the ratchet below reads
  changes; `TutorialChaptersStartIT` needs Docker and runs in `:spring-app:test`, which re-runs it
  when a chapter changes.
- **Public text.** Code, comments, the tutorial, the READMEs, commit messages and pull request
  descriptions are published. Write in the present tense: say what the code does and why, not how it
  came to be. No labels from issue trackers, reviews or private notes, and no space before a period.
  `InternalTrackerIdRatchetTest` (same package) holds every source, the READMEs, the tutorial, the
  scripts, the build files, the frontend's SVG images and the files without an extension the
  repository publishes
  (`.gitmessage`, the ignore lists, `LICENSE`, `NOTICE`, `CODEOWNERS`, `gradlew`, the Dockerfiles)
  to this, with the framework repository's rules: it rejects tracker, review and audit labels (a
  work-item, audit-round or review-area label at the front of an identifier, a test name or a string
  id included, in either letter case and in test sources too, or glued inside a camel-case name),
  references to private review material, the words that narrate an earlier behaviour (outside
  test sources and code samples; its javadoc lists them), a reviewer named by role, work deferred
  to the project roadmap, and a space
  before a period in prose (the comments of a `.java` file and the markdown outside fenced blocks),
  and it reads a phrase across a line break. Its failure names the rule and the line of every
  offender.

## 6. Pitfalls

- **`git stash` is shared** by every worktree of a clone, so another session can pop an entry. In a
  worktree, set work aside with a commit on your branch.
- **The release, not the framework's `main`.** Without `-PstreamruneLocal` the demo compiles against
  the StreamRune release: a change that needs framework API not yet released fails to compile there,
  and CI builds it the same way, so such a change waits for the framework release that brings the
  API.
- **`--enable-preview`.** A test or main class started from an IDE needs `--enable-preview` on its
  JVM as well.
- **A GraalVM JDK.** On JDK 25 the Graal JIT is not supported with StreamRune, which refuses to start
  on it: a GraalVM JDK must run with `-XX:-UseJVMCICompiler` (the framework's production guide,
  "Supported JVMs"). The root `build.gradle.kts` gives `-XX:+UnlockExperimentalVMOptions
  -XX:-UseJVMCICompiler` to every `Test` and `JavaExec` task, and `quarkus-app` to `quarkusDev` and
  `quarkusRun` (the unlock flag lets Temurin and other JDKs without the Graal JIT accept it); a JVM
  started from an IDE or with `java -jar` on a GraalVM JDK needs `-XX:-UseJVMCICompiler` on its own
  command line. Do not set the framework's opt-out property instead.
- **`InternalTrackerIdRatchetTest` fails outside Gradle by design.** One of its tests compares the
  files it reads with the files Gradle declares as the inputs of `docsTest`, a list the task hands
  over (`-Dstreamrune.publictext.declared-sources`): Gradle's default excludes leave a `.gitignore`
  out of every file tree, so the build declares the repository's two on their own. Run it with
  `./gradlew :spring-app:docsTest`, not from an IDE.
- **Quarkus scopes.** The Quarkus application produces its projections as `@Singleton` beans. A
  normal-scoped or intercepted `BaseProjection` subclass also needs
  `quarkus.arc.transform-unproxyable-classes=true` (the Quarkus default), because
  `BaseProjection.process(List, ProjectionRepository)` is final.
- **The Compose images copy what the build made**: the backend's JAR (`bootJar`) and the
  notifications service's Quarkus application (`quarkusBuild`). Run both again before
  `docker compose up --build` whenever the code changes.
- **Native images.** GraalVM CE 25.0.1 lacks the reachability-metadata schema that native-build-tools
  expects for the Spring and Micronaut builds; the README's "GraalVM Native Image" section shows the
  way around it.
- **Testcontainers without Docker.** The suites of the applications and the notifications service
  fail without a running Docker daemon; nothing skips them.
