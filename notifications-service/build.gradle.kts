plugins {
    java
    alias(libs.plugins.quarkus)
}

configure<com.diffplug.gradle.spotless.SpotlessExtension> {
    java {
        target("src/**/*.java")
        targetExclude("build/generated/**")
    }
}

val sr = libs.versions.streamrune.get()

dependencies {
    // Enforced: every Quarkus module runs at the version of this BOM. With a plain platform, a
    // dependency that asks for a newer Quarkus raises some modules and leaves the others behind.
    implementation(enforcedPlatform(libs.quarkus.bom))

    // StreamRune on one SQLite file: the Quarkus integration (it brings the HikariCP pool this
    // service produces as its DataSource) and the SQLite backend, which streamrune.backend=sqlite
    // selects.
    implementation("org.streamrune:streamrune-quarkus:$sr")
    implementation("org.streamrune:streamrune-sqlite:$sr")
    // The consumer: the plain RabbitMQ client, with manual acks.
    implementation(libs.rabbitmq.client)

    implementation("io.quarkus:quarkus-rest")
    implementation("io.quarkus:quarkus-rest-jackson")
    implementation("io.quarkus:quarkus-arc")

    testImplementation("io.quarkus:quarkus-junit5")
    // StoredNamesAssertion, which StoredNamesIT compares the stored names with.
    testImplementation("org.streamrune:streamrune-test:$sr")
    testImplementation(libs.testcontainers.rabbitmq)
    testImplementation(libs.testcontainers.junit)
    testImplementation(libs.awaitility)
    testImplementation(libs.assertj.core)
}

// The SQLite driver loads a native library and the instance guard calls flock(2) through the
// Foreign Function and Memory API: every JVM that runs the service allows native access, as the
// Dockerfile does. The native image gets the same option (application.properties).
val nativeAccess = "--enable-native-access=ALL-UNNAMED"

tasks.named<Test>("test") {
    jvmArgs(nativeAccess)
}

// quarkusDev and quarkusRun start the application in a JVM of their own, which is neither a Test
// nor a JavaExec task: the root build's C2 flag for JDK 25 (graalJitWorkaround) goes there too.
@Suppress("UNCHECKED_CAST")
val graalJitWorkaround = rootProject.extra["graalJitWorkaround"] as List<String>

tasks.withType<io.quarkus.gradle.tasks.QuarkusDev>().configureEach {
    jvmArguments.addAll(graalJitWorkaround + nativeAccess)
}

tasks.withType<io.quarkus.gradle.tasks.QuarkusRun>().configureEach {
    jvmArguments.addAll(graalJitWorkaround + nativeAccess)
}
