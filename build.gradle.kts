plugins {
    java
    `java-library`
    id("com.vanniktech.maven.publish") version "0.37.0"
}

group = property("GROUP") as String
version = property("VERSION_NAME") as String

java {
    sourceCompatibility = JavaVersion.VERSION_17
    targetCompatibility = JavaVersion.VERSION_17
}

repositories {
    mavenCentral()
}

sourceSets {
    create("integrationTest") {
        compileClasspath += sourceSets.main.get().output + sourceSets.test.get().output
        runtimeClasspath += sourceSets.main.get().output + sourceSets.test.get().output
    }
}

configurations["integrationTestImplementation"].extendsFrom(configurations.testImplementation.get())
configurations["integrationTestRuntimeOnly"].extendsFrom(configurations.testRuntimeOnly.get())

dependencies {
    api("dev.cel:cel:0.14.0")
    api("dev.cel:compiler:0.14.0")
    api("dev.cel:runtime:0.14.0")
    implementation("com.google.guava:guava:33.6.0-jre")
    implementation("org.slf4j:slf4j-api:2.0.18")

    testImplementation("org.junit.jupiter:junit-jupiter:6.1.2")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
    testImplementation("org.assertj:assertj-core:3.27.7")
    testRuntimeOnly("org.slf4j:slf4j-simple:2.0.18")
    // Reads the conformance suite's YAML (conformance/); test code only.
    testImplementation("org.yaml:snakeyaml:2.7")

    "integrationTestImplementation"(platform("org.testcontainers:testcontainers-bom:2.0.5"))
    "integrationTestImplementation"("org.testcontainers:testcontainers-junit-jupiter")
    "integrationTestImplementation"("org.testcontainers:testcontainers-postgresql")
    "integrationTestImplementation"("org.testcontainers:testcontainers-mysql")
    "integrationTestImplementation"("org.postgresql:postgresql:42.7.13")
    "integrationTestImplementation"("com.mysql:mysql-connector-j:9.7.0")
    "integrationTestImplementation"("org.xerial:sqlite-jdbc:3.53.2.1")
    "integrationTestImplementation"("org.duckdb:duckdb_jdbc:1.5.5.0")
}

tasks.test {
    useJUnitPlatform()
}

tasks.register<Test>("integrationTest") {
    description = "Runs integration tests against real databases."
    group = "verification"
    testClassesDirs = sourceSets["integrationTest"].output.classesDirs
    classpath = sourceSets["integrationTest"].runtimeClasspath
    useJUnitPlatform()
    shouldRunAfter(tasks.test)
}

// The shared conformance suite (conformance/, see README "Conformance suite"). Its text checks
// run in `test` and its rows checks in `integrationTest`; both read the suite as data, so it is
// an input of both tasks, and each prints the runner's per-dialect summary.
tasks.withType<Test>().configureEach {
    inputs.dir("conformance").withPropertyName("conformanceSuite").withPathSensitivity(PathSensitivity.RELATIVE)
    systemProperty("conformance.summary", "build/reports/conformance/$name.txt")
    addTestOutputListener { descriptor, event ->
        if (descriptor.className?.contains("Conformance") == true && event.destination == TestOutputEvent.Destination.StdOut) {
            logger.lifecycle(event.message.trimEnd())
        }
    }
}

tasks.withType<Javadoc> {
    (options as StandardJavadocDocletOptions).addStringOption("Xdoclint:none", "-quiet")
}

mavenPublishing {
    publishToMavenCentral()
}
