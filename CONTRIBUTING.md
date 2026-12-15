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
Gradle downloads from Maven Central:

    ./gradlew build

A change that needs the framework and the demo together builds against a framework checkout
instead. `-PstreamruneLocal` includes `../streamrune` as a composite build, and
`-PstreamruneLocal=<path>` another directory, absolute or relative to the demo's root (a leading
`~` is not expanded):

    git clone https://github.com/StreamRune/streamrune.git ../streamrune
    ./gradlew build -PstreamruneLocal

Every build prints which framework it compiles against, `StreamRune framework: Maven Central 1.0.0`
or `StreamRune framework: composite ../streamrune @ <revision>`. To make the checkout the default
on your machine, put `streamruneLocal=true` in `~/.gradle/gradle.properties`.

The checkout's version has to sort at or above the release the catalog names; otherwise Gradle
resolves part of the applications' classpaths to the released modules while the build still reports
the composite. The framework's `main` builds a `-SNAPSHOT` above its latest release, so this
concerns older checkouts only, such as a tag or a branch cut before the release: pass the
catalog's version to the framework build too, for example
`./gradlew build -PstreamruneLocal -PreleaseVersion=1.0.0`.

The build needs a JDK 25, Docker (the applications' suites start PostgreSQL and RabbitMQ in
containers) and Python 3.10 or later as `python3` (the unit tests of the soak harness in
`scripts/soak`).

The tutorial in `docs/tutorial/` follows the code: when you change code a chapter shows, update
the chapter in the same pull request.
