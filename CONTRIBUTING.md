# Contributing to the StreamRune e-commerce demo

Thanks for helping to improve the demo and its tutorial! Bug reports, questions and pull requests
are welcome.

## Licensing of contributions

The demo is licensed under the Apache License 2.0 (see `LICENSE`). By contributing, you agree that
your contribution is licensed under the same license.

## Developer Certificate of Origin (DCO)

Every commit must be signed off ([DCO](https://developercertificate.org/)):

    git commit --signoff

A pull request check rejects commits without a `Signed-off-by` trailer.

## Commit messages

We use [Conventional Commits](https://www.conventionalcommits.org/): `<type>(<scope>): <summary>`,
for example `fix(spring-app): return 404 for an unknown order`. Run
`git config commit.template .gitmessage` once to get the template in your editor.

## Building

The demo builds against the StreamRune release that `gradle/libs.versions.toml` names, which
Gradle downloads from StreamRune's own Maven repository, `https://maven.streamrune.com` (the root
`build.gradle.kts` declares it beside Maven Central, for the group `org.streamrune` only):

    ./gradlew build

The build needs a JDK 25, Docker (the applications' suites start PostgreSQL and RabbitMQ in
containers) and Python 3.10 or later as `python3` (the unit tests of the soak harness in
`scripts/soak`).

The tutorial in `docs/tutorial/` follows the code: when you change code a chapter shows, update
the chapter in the same pull request.

### Trying an unreleased framework change

This is for maintainers who change the framework and the demo together. In the framework checkout,
publish the modules to your local Maven repository:

    ./gradlew publishToMavenLocal

In the demo, make two local edits: set `streamrune` in `gradle/libs.versions.toml` to the
`-SNAPSHOT` version the checkout publishes, and add `mavenLocal()` ahead of `mavenCentral()` in
the `repositories` block of the root `build.gradle.kts`. Run `publishToMavenLocal` again after every
framework change you want the demo to see. Do not commit the two edits: the demo builds against
the release, and so does CI.
