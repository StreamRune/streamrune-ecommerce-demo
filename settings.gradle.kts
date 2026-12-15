rootProject.name = "streamrune-ecommerce-demo"

// The demo builds against the StreamRune release that gradle/libs.versions.toml names, from Maven
// Central. -PstreamruneLocal includes a framework checkout as a composite build instead, for work
// that changes the framework and the demo together: Gradle then compiles every org.streamrune module
// from that source. Without a value the checkout is ../streamrune (the default clone directory of
// github.com/StreamRune/streamrune is lowercase, so the name matters on case-sensitive file
// systems); -PstreamruneLocal=<path> names another one, absolute or relative to this directory (a
// leading ~ is not expanded). Put streamruneLocal=true in
// ~/.gradle/gradle.properties to make it the default of every build on your machine.
// Every build says which framework it compiles against. The notice is printed while this script
// runs: with the configuration cache on, a build that reuses a cache entry runs no settings script
// and prints nothing; the property and the checkout directory are inputs of the cache entry.
val frameworkVersion: String? =
    file("gradle/libs.versions.toml").takeIf { it.isFile }?.readLines()
        ?.firstNotNullOfOrNull { Regex("""^streamrune\s*=\s*"([^"]+)"""").find(it)?.groupValues?.get(1) }
val frameworkPath: String? =
    providers.gradleProperty("streamruneLocal").orNull
        ?.takeUnless { it.equals("false", ignoreCase = true) }
        ?.let { if (it.isEmpty() || it.equals("true", ignoreCase = true)) "../streamrune" else it }
val frameworkDir: File? = frameworkPath?.let { file(it) }
if (frameworkDir == null) {
    logger.lifecycle("StreamRune framework: Maven Central ${frameworkVersion ?: "(version unknown)"}")
} else {
    if (!frameworkDir.resolve("settings.gradle.kts").isFile) {
        throw GradleException(
            "-PstreamruneLocal needs a framework checkout in $frameworkDir: " +
                "git clone https://github.com/StreamRune/streamrune.git $frameworkDir")
    }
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
    val revision =
        runCatching {
            providers.exec {
                commandLine("git", "-C", frameworkDir.path, "rev-parse", "--short", "HEAD")
                isIgnoreExitValue = true
            }.standardOutput.asText.get().trim()
        }.getOrNull()
    logger.lifecycle(
        "StreamRune framework: composite $frameworkPath @ ${revision?.ifEmpty { null } ?: "unknown revision"}")
}

include(
    "domain",
    "commands",
    "queries",
    "projections",
    "spring-app",
    "quarkus-app",
    "micronaut-app",
    "notifications-service"
)
