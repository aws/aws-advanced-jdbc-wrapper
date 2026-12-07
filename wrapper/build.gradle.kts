/*
 * Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License").
 * You may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import org.checkerframework.gradle.plugin.CheckerFrameworkExtension

plugins {
    checkstyle
    java
    id("biz.aQute.bnd.builder")
    id("com.diffplug.spotless") version "6.13.0" // 6.13.0 is the last version that is compatible with Java 8
    id("com.github.spotbugs")
    id("com.github.vlsi.gradle-extensions")
    id("com.github.vlsi.ide")
    id("com.kncept.junit.reporter")
    id("com.gradleup.shadow") version "8.3.11" // 8.3.11 is the last version that is compatible with Java 8
    id("com.google.osdetector") version "1.7.3" // Plugin used to detect OS and use for GLIDE
    // Checker Framework: applied only when -PenableCheckerFramework is set (see guarded block below).
    // Declared here (apply false) so the plugin is on the build classpath without affecting normal builds.
    id("org.checkerframework") apply false
}

var useJacoco = (!project.hasProperty("jacocoEnabled") || project.property("jacocoEnabled").toString().toBoolean())

val nativeClassifier: String = osdetector.classifier

if (useJacoco) {
    apply(plugin = "org.gradle.jacoco")
}

val awsSdkVersion = "2.59.11"
val testcontainersVersion = "1.21.4"
val junitPlatformVersion = "1.14.5"
val junitJupiterVersion = "5.14.5"
val openTelemetryVersion = "1.68.0"

dependencies {

    optionalImplementation("software.amazon.awssdk:rds:$awsSdkVersion")
    optionalImplementation("software.amazon.awssdk:auth:$awsSdkVersion") // Required for IAM (light implementation)
    optionalImplementation("software.amazon.awssdk:http-client-spi:$awsSdkVersion") // Required for IAM (light implementation)
    optionalImplementation("software.amazon.awssdk:sts:$awsSdkVersion")
    optionalImplementation("software.amazon.awssdk:kms:$awsSdkVersion")
    optionalImplementation("software.amazon.awssdk:secretsmanager:$awsSdkVersion")
    // Required only when 'allowAwsLoginSession=true' is used together with a profile that
    // authenticates via a 'login_session' entry. Accessed reflectively so it stays optional.
    optionalImplementation("software.amazon.awssdk:signin:$awsSdkVersion")
    optionalImplementation("com.fasterxml.jackson.core:jackson-databind:2.23.0")
    optionalImplementation("com.zaxxer:HikariCP:4.0.3") // Version 4.+ is compatible with Java 8
    optionalImplementation("com.mchange:c3p0:0.15.1")
    optionalImplementation("org.apache.httpcomponents:httpclient:4.5.14")
    optionalImplementation("org.apache.commons:commons-pool2:2.13.1")
    optionalImplementation("org.jsoup:jsoup:1.24.1")
    optionalImplementation("com.amazonaws:aws-xray-recorder-sdk-core:2.21.2")
    optionalImplementation("io.opentelemetry:opentelemetry-api:$openTelemetryVersion")
    optionalImplementation("io.opentelemetry:opentelemetry-sdk:$openTelemetryVersion")
    optionalImplementation("io.opentelemetry:opentelemetry-sdk-metrics:$openTelemetryVersion")
    optionalImplementation("io.valkey:valkey-glide:2.3.0:$nativeClassifier")
    optionalImplementation("com.github.jsqlparser:jsqlparser:4.9")

    compileOnly("org.checkerframework:checker-qual:3.55.1")
    compileOnly("com.mysql:mysql-connector-j:26.10.0")
    compileOnly("org.postgresql:postgresql:42.7.15")
    compileOnly("org.mariadb.jdbc:mariadb-java-client:3.5.11")
    compileOnly("org.osgi:org.osgi.core:6.0.0")
    compileOnly("org.jetbrains.kotlin:kotlin-stdlib:2.4.21")

    // The following dependency will be included in federated-auth bundle jar.
    federatedAuthBundleImplementation("org.apache.httpcomponents:httpclient:4.5.14")
    federatedAuthBundleImplementation("software.amazon.awssdk:rds:$awsSdkVersion")
    federatedAuthBundleImplementation("software.amazon.awssdk:sts:$awsSdkVersion")
    federatedAuthBundleImplementation("org.jsoup:jsoup:1.24.1")

    testImplementation("org.checkerframework:checker-qual:3.55.1")
    testImplementation("org.junit.platform:junit-platform-commons:$junitPlatformVersion")
    testImplementation("org.junit.platform:junit-platform-engine:$junitPlatformVersion")
    testImplementation("org.junit.platform:junit-platform-launcher:$junitPlatformVersion")
    testImplementation("org.junit.platform:junit-platform-suite-engine:$junitPlatformVersion")
    testImplementation("org.junit.jupiter:junit-jupiter-api:$junitJupiterVersion")
    testImplementation("org.junit.jupiter:junit-jupiter-params:$junitJupiterVersion")
    testRuntimeOnly("org.junit.jupiter:junit-jupiter-engine")

    testImplementation("org.apache.commons:commons-dbcp2:2.14.0")
    testImplementation("org.postgresql:postgresql:42.7.15")
    testImplementation("com.mysql:mysql-connector-j:26.10.0")
    testImplementation("org.mariadb.jdbc:mariadb-java-client:3.5.11")
    testImplementation("com.zaxxer:HikariCP:4.0.3") // Version 4.+ is compatible with Java 8
    testImplementation("com.mchange:c3p0:0.15.1")
    testImplementation("org.springframework.boot:spring-boot-starter-jdbc:2.7.13") // 2.7.13 is the last version compatible with Java 8
    testImplementation("org.mockito:mockito-inline:4.11.0") // 4.11.0 is the last version compatible with Java 8
    testImplementation("software.amazon.awssdk:kms:$awsSdkVersion")
    testImplementation("software.amazon.awssdk:rds:$awsSdkVersion", )
    testImplementation("software.amazon.awssdk:auth:$awsSdkVersion") // Required for IAM (light implementation)
    testImplementation("software.amazon.awssdk:http-client-spi:$awsSdkVersion") // Required for IAM (light implementation)
    testImplementation("software.amazon.awssdk:ec2:$awsSdkVersion")
    testImplementation("software.amazon.awssdk:secretsmanager:$awsSdkVersion")
    testImplementation("software.amazon.awssdk:sts:$awsSdkVersion")
    testImplementation("software.amazon.awssdk:signin:$awsSdkVersion")
    // Note: all org.testcontainers dependencies should have the same version
    testImplementation("org.testcontainers:testcontainers:$testcontainersVersion")
    testImplementation("org.testcontainers:mysql:$testcontainersVersion")
    testImplementation("org.testcontainers:postgresql:$testcontainersVersion")
    testImplementation("org.testcontainers:mariadb:$testcontainersVersion")
    testImplementation("org.testcontainers:junit-jupiter:$testcontainersVersion")
    testImplementation("org.testcontainers:toxiproxy:$testcontainersVersion")
    testImplementation("eu.rekawek.toxiproxy:toxiproxy-java:2.1.11")
    testImplementation("org.apache.poi:poi-ooxml:5.5.1")
    testImplementation("org.slf4j:slf4j-simple:2.0.20")
    testImplementation("com.fasterxml.jackson.core:jackson-databind:2.23.0")
    testImplementation("tools.jackson.core:jackson-databind:3.3.0") // Required for java17 multi-release classes under Java 17+
    testImplementation("com.amazonaws:aws-xray-recorder-sdk-core:2.21.2")
    testImplementation("io.opentelemetry:opentelemetry-api:$openTelemetryVersion")
    testImplementation("io.opentelemetry:opentelemetry-sdk:$openTelemetryVersion")
    testImplementation("io.opentelemetry:opentelemetry-sdk-metrics:$openTelemetryVersion")
    testImplementation("io.opentelemetry:opentelemetry-exporter-otlp:$openTelemetryVersion")
    testImplementation("org.apache.commons:commons-pool2:2.13.1")
    testImplementation("org.jsoup:jsoup:1.24.1")
    testImplementation("de.vandermeer:asciitable:0.3.2")
    testImplementation("com.fasterxml.jackson.datatype:jackson-datatype-jsr310:2.23.0")
    testImplementation("io.valkey:valkey-glide:2.3.0:$nativeClassifier") // Note: to run unit tests on ARM Mac, change native classifier to "osx-x86_64"
    testImplementation("com.github.jsqlparser:jsqlparser:4.9") // Required by sqlParser/autoReadWriteSplitting and kmsEncryption plugins
    // XA transaction managers for XADataSource integration tests (both are exercised for compatibility).
    testImplementation("org.jboss.narayana.jta:narayana-jta:5.12.7.Final") // 5.11.x is the last Java 8-compatible line
    // Narayana declares jboss-logging as optional/provided; add it explicitly or jtaLogger fails to init.
    testImplementation("org.jboss.logging:jboss-logging:3.6.3.Final")
    testImplementation("com.atomikos:transactions-jta:6.0.1")
    testImplementation("com.atomikos:transactions-jdbc:6.0.1")
}

repositories {
    mavenCentral()
}

if (useJacoco) {
    tasks.check {
        dependsOn("jacocoTestCoverageVerification")
    }
}

tasks.test {
    filter.excludeTestsMatching("integration.*")
}

java {
    withJavadocJar()
    withSourcesJar()
    toolchain {
        languageVersion.set(JavaLanguageVersion.of(8))
    }
}

// Compile Java 8-specific implementations against the current Java 8 API.
val java8 = sourceSets.create("java8") {
    java {
        srcDir("src/main/java8")
    }
}

tasks.named<JavaCompile>(java8.compileJavaTaskName) {
    javaCompiler.set(javaToolchains.compilerFor {
        languageVersion.set(JavaLanguageVersion.of(8))
    })
}

sourceSets.main {
    output.dir(java8.output.classesDirs, "builtBy" to java8.compileJavaTaskName)
    compileClasspath += java8.output
}

tasks.compileJava {
    dependsOn(tasks.named(java8.compileJavaTaskName))
}

// Create a separate source set for Java 9+ specific code.
val java9 = sourceSets.create("java9") {
    java {
        srcDir("src/main/java9")
    }
    compileClasspath += sourceSets.main.get().output
}

tasks.named<JavaCompile>(java9.compileJavaTaskName) {
    javaCompiler.set(javaToolchains.compilerFor {
        languageVersion.set(JavaLanguageVersion.of(11))
    })
    options.release.set(9)
    dependsOn(tasks.compileJava)
}

// Create a separate source set for Java 11+ specific code (e.g., java.lang.ref.Cleaner)
val java11 = sourceSets.create("java11") {
    java {
        srcDir("src/main/java11")
    }
    // Make java11 source set depend on main source set
    compileClasspath += sourceSets.main.get().output
}

// Configure the java11 source set to compile with Java 11
tasks.named<JavaCompile>(java11.compileJavaTaskName) {
    javaCompiler.set(javaToolchains.compilerFor {
        languageVersion.set(JavaLanguageVersion.of(11))
    })
    options.release.set(11)
    // Ensure main classes are compiled before java11 classes
    dependsOn(tasks.compileJava)
}

// Create a separate source set for Java 17+ specific code (e.g., Jackson 3.x based implementations)
val java17 = sourceSets.create("java17") {
    java {
        srcDir("src/main/java17")
    }
    // Include main output and full compile classpath (provides optionalImplementation deps like awssdk, httpclient, etc.)
    compileClasspath += sourceSets.main.get().output + sourceSets.main.get().compileClasspath
}

// Configure the java17 source set to compile with Java 17
tasks.named<JavaCompile>(java17.compileJavaTaskName) {
    javaCompiler.set(javaToolchains.compilerFor {
        languageVersion.set(JavaLanguageVersion.of(17))
    })
    options.release.set(17)
    // Ensure main classes are compiled before java17 classes
    dependsOn(tasks.compileJava)
}

// Create a separate source set for Java 24+ specific code (e.g., PgTargetDriverDialect)
val java24 = sourceSets.create("java24") {
    java {
        srcDir("src/main/java24")
    }
    // Make java24 source set depend on main source set
    compileClasspath += sourceSets.main.get().output
}

// java24 source set presents an alternative implementation to be executed under java24 environment.
// However java24 source set is compiled with java8.
tasks.named<JavaCompile>(java24.compileJavaTaskName) {
    // Ensure main classes are compiled before java24 classes
    dependsOn(tasks.compileJava)
}

// Hibernate v7.3 requires at least Java 17
// Create a source set for these tests and compile the Hibernate tests against Java 17
val hibernateTest = sourceSets.create("hibernateTest") {
    java {
        srcDir("src/test/java17")
    }
    // Include main output and test output (excluding Hibernate) for dependencies
    val paths = sourceSets.main.get().output + sourceSets.test.get().output + sourceSets.test.get().compileClasspath
    compileClasspath += paths
    runtimeClasspath += paths
}

tasks.named<JavaCompile>(hibernateTest.compileJavaTaskName) {
    javaCompiler.set(javaToolchains.compilerFor {
        languageVersion.set(JavaLanguageVersion.of(17))
    })
    options.release.set(17)
    // Ensure test classes are compiled before Hibernate test classes
    dependsOn(tasks.compileTestJava)
}

dependencies {
    add(java8.compileOnlyConfigurationName, "org.checkerframework:checker-qual:3.55.1")
    add(java9.compileOnlyConfigurationName, "org.checkerframework:checker-qual:3.55.1")
    add(java11.compileOnlyConfigurationName, "org.checkerframework:checker-qual:3.55.1")
    add(java17.compileOnlyConfigurationName, "org.checkerframework:checker-qual:3.55.1")
    add(java17.implementationConfigurationName, "tools.jackson.core:jackson-databind:3.3.0")
    add(java24.compileOnlyConfigurationName, "org.checkerframework:checker-qual:3.55.1")
    // The java24 variant of PgTargetDriverDialect has to declare every method the base variant
    // declares - a multi-release JAR replaces the class wholesale, so an omitted method silently
    // falls back to GenericTargetDriverDialect at runtime. Some of those methods reference pgjdbc
    // types directly, so the driver has to be on this source set's compile classpath too. It stays
    // compileOnly here for the same reason as in the main source set: pgjdbc is an optional
    // dependency supplied by the application.
    add(java24.compileOnlyConfigurationName, "org.postgresql:postgresql:42.7.15")
    // Hibernate test dependencies (Java 17+)
    add(hibernateTest.implementationConfigurationName, "org.hibernate.orm:hibernate-core:7.4.17.Final")
    add(hibernateTest.implementationConfigurationName, "jakarta.persistence:jakarta.persistence-api:3.2.0")
}

fun CopySpec.addMultiReleaseContents() {
    into("META-INF/versions/9") {
        from(java9.output)
    }
    into("META-INF/versions/11") {
        from(java11.output)
    }
    into("META-INF/versions/17") {
        from(java17.output)
    }
    into("META-INF/versions/24") {
        from(java24.output)
    }
}

tasks.named("sourcesJar") {
    dependsOn("preprocessVersion")
}

if (useJacoco) {
    tasks.named("jacocoTestCoverageVerification") {
        dependsOn("preprocessVersion")
        dependsOn("compileJava")
        dependsOn("processResources")
    }
}

checkstyle {
    // Checkstyle versions 7.x, 8.x, and 9.x are supported by JRE version 8 and above.
    toolVersion = "9.3"
    // Fail the build if there is at least one Checkstyle warning.
    maxWarnings = 0
    configDirectory.set(File(rootDir, "config/checkstyle"))
    configFile = configDirectory.get().file("google_checks.xml").asFile

    // Checkstyle will throw an error if a driver-specific import is detected in the new changes.
    // If the change is intentional, add the file to the suppression filter in checkstyle-suppressions.xml.
    configProperties = mapOf("suppressionFile" to configDirectory.get().file("checkstyle-suppressions.xml").asFile)
}

spotless {
    isEnforceCheck = false

    format("misc") {
        target("*.gradle", "*.md", ".gitignore")

        trimTrailingWhitespace()
        indentWithTabs()
        endWithNewline()
    }

    java {
        googleJavaFormat("1.7")
    }
}

spotbugs {
    ignoreFailures.set(true)
}

// ---------------------------------------------------------------------------
// Checker Framework (NullnessChecker, enforcing, whole source tree).
//
// Opt-in via a property, and NOT because the findings are optional - the whole
// software.amazon.jdbc tree is checker-clean and the CI job below enforces that.
// The property exists because this block retargets compileJava:
//   - the checker itself cannot run on JDK 8, so compileJava is forced onto a
//     JDK 17 toolchain with release 11, whereas the shipped artifact must stay
//     Java 8. Enabling this unconditionally would silently change the bytecode
//     target of the published jar.
// So this is a verification build, not a packaging build. Run it with:
//   ./gradlew :aws-advanced-jdbc-wrapper:compileJava -PenableCheckerFramework
// On a JDK 8 host, run it inside a JDK 17 container (scripts/run-checker-framework.sh).
//
// Behaviour:
//   - Only the NullnessChecker is enabled (Optional/Regex add noise for little gain here).
//   - Enforcing: findings are compile errors and fail the build. Do not add -Awarns
//     back; if a finding is a false positive, annotate it or add a narrowly-scoped
//     @SuppressWarnings with a justifying comment (see the existing conventions).
// ---------------------------------------------------------------------------
if (project.hasProperty("enableCheckerFramework")) {
    apply(plugin = "org.checkerframework")

    configure<CheckerFrameworkExtension> {
        checkers = listOf(
            "org.checkerframework.checker.nullness.NullnessChecker"
        )
        // Scope: every named class in the software.amazon.jdbc tree. The incremental
        // adoption is complete, so this list is no longer a subset - each alternative below
        // corresponds to a package that is fully clean, and together they cover the whole
        // main source set.
        //
        // Why the filter is still here rather than deleted: dropping -AonlyDefs also pulls
        // ANONYMOUS classes into scope, and the codebase widely uses the double-brace
        // initializer idiom (`new HashMap<K, V>() {{ put(...); }}`) for enum mappings and
        // plugin/dialect registries. The checker rejects those `put`/`add` calls as
        // invocations on an @UnderInitialization receiver, which produces 100+ findings
        // across ~25 files. Covering anonymous classes therefore requires first replacing
        // that idiom (e.g. with static factory helpers) - tracked as follow-up work, kept
        // separate from enabling enforcement so this change stays reviewable.
        //
        // When adding a new package, add it here too, otherwise it silently escapes the gate.
        //
        // No end-anchor: matching an outer class also covers its nested classes (and, for
        // "pkg\.\w+", the classes of nested sub-packages such as util.telemetry.*). The
        // "plugin\.[A-Z]\w*" entry matches only classes directly in the plugin package
        // (upper-case class names), not its lower-case sub-packages (efm, cache, ...).
        extraJavacArgs = listOf(
            "-AonlyDefs=^software\\.amazon\\.jdbc\\.(ConnectionPluginManager|PluginServiceImpl"
                + "|wrapper\\.\\w+"
                + "|util\\.\\w+"
                + "|exceptions\\.\\w+|cleanup\\.\\w+|authentication\\.\\w+"
                + "|hostavailability\\.\\w+|osgi\\.\\w+|profile\\.\\w+"
                + "|states\\.\\w+|ds\\.\\w+"
                + "|targetdriverdialect\\.\\w+|dialect\\.\\w+"
                + "|hostlistprovider\\.\\w+"
                + "|plugin\\.[A-Z]\\w*"
                + "|plugin\\.cache\\.\\w+|plugin\\.bluegreen\\.\\w+"
                + "|plugin\\.failover\\.\\w+|plugin\\.gdbfailover\\.\\w+"
                + "|plugin\\.efm\\.\\w+|plugin\\.federatedauth\\.\\w+"
                + "|plugin\\.iam\\.\\w+|plugin\\.limitless\\.\\w+"
                + "|plugin\\.customendpoint\\.\\w+|plugin\\.strategy\\.\\w+"
                + "|plugin\\.dev\\.\\w+|plugin\\.staledns\\.\\w+"
                + "|plugin\\.sqlparser\\.\\w+"
                + "|parser\\.\\w+|plugin\\.failover2\\.\\w+"
                + "|plugin\\.readwritesplitting\\.\\w+|plugin\\.encryption\\.\\w+"
                + "|[A-Z]\\w*)",
            // Keep the output focused and avoid drowning in framework boilerplate.
            "-AsuppressWarnings=uninitialized",
            // Enforcing mode caps errors at 100 by default; raise it so a regression shows
            // its full extent in one run instead of being truncated.
            "-Xmaxerrs", "10000"
        )
    }

    // The checker must run on JDK 11+. Force this source set's compiler to JDK 17.
    tasks.named<JavaCompile>("compileJava") {
        javaCompiler.set(javaToolchains.compilerFor {
            languageVersion.set(JavaLanguageVersion.of(17))
        })
        // Compile against release 11 (main source is Java-8 compatible). Measurement-only build.
        options.release.set(11)

        // The Checker Framework plugin adds the error-prone `javac` jar via
        // -Xbootclasspath/p as a JDK-8 compatibility shim. That option is unsupported
        // on JDK 17 and crashes the compiler worker. Strip that entry and instead grant
        // the module access the checker needs to read jdk.compiler internals on JDK 17
        // (the standard --add-exports/--add-opens set from the Checker Framework manual).
        doFirst {
            val moduleArgs = listOf(
                "--add-exports=jdk.compiler/com.sun.tools.javac.api=ALL-UNNAMED",
                "--add-exports=jdk.compiler/com.sun.tools.javac.code=ALL-UNNAMED",
                "--add-exports=jdk.compiler/com.sun.tools.javac.file=ALL-UNNAMED",
                "--add-exports=jdk.compiler/com.sun.tools.javac.main=ALL-UNNAMED",
                "--add-exports=jdk.compiler/com.sun.tools.javac.model=ALL-UNNAMED",
                "--add-exports=jdk.compiler/com.sun.tools.javac.parser=ALL-UNNAMED",
                "--add-exports=jdk.compiler/com.sun.tools.javac.processing=ALL-UNNAMED",
                "--add-exports=jdk.compiler/com.sun.tools.javac.tree=ALL-UNNAMED",
                "--add-exports=jdk.compiler/com.sun.tools.javac.util=ALL-UNNAMED",
                "--add-opens=jdk.compiler/com.sun.tools.javac.comp=ALL-UNNAMED"
            )
            val existing = (options.forkOptions.jvmArgs ?: emptyList())
                .filterNot { it.startsWith("-Xbootclasspath/p") }
            options.forkOptions.jvmArgs = (existing + moduleArgs).distinct()
        }
    }
}

tasks.spotbugsMain {
    reports.create("html") {
        required.set(true)
        outputLocation.set(file("${layout.buildDirectory.get()}/reports/spotbugsMain.html"))
        setStylesheet("fancy-hist.xsl")
    }
}
tasks.spotbugsTest {
    reports.create("html") {
        required.set(true)
        outputLocation.set(file("${layout.buildDirectory.get()}/reports/spotbugsTest.html"))
        setStylesheet("fancy-hist.xsl")
    }
}

if (useJacoco) {
    tasks.withType<JacocoCoverageVerification> {
        violationRules {
            rule {
                limit {
                    minimum = BigDecimal(0.30)
                }
            }
        }

        afterEvaluate {
            classDirectories.setFrom(files(classDirectories.files.map {
                fileTree(it).apply {
                    exclude(
                        "software/amazon/jdbc/wrapper/*",
                        "software/amazon/jdbc/util/*",
                        "software/amazon/jdbc/profile/*",
                        "software/amazon/jdbc/plugin/cache/DataLocalCacheConnectionPlugin*"
                    )
                }
            }))
        }
    }

    tasks.withType<JacocoReport> {
        afterEvaluate {
            classDirectories.setFrom(files(classDirectories.files.map {
                fileTree(it).apply {
                    exclude(
                        "software/amazon/jdbc/wrapper/*",
                        "software/amazon/jdbc/util/*",
                        "software/amazon/jdbc/profile/*",
                        "software/amazon/jdbc/plugin/cache/DataLocalCacheConnectionPlugin*"
                    )
                }
            }))
        }
    }
}

tasks.jar {
    dependsOn(tasks.named(java8.compileJavaTaskName))
    dependsOn(tasks.named(java9.compileJavaTaskName))
    dependsOn(tasks.named(java11.compileJavaTaskName))
    dependsOn(tasks.named(java17.compileJavaTaskName))
    dependsOn(tasks.named(java24.compileJavaTaskName))

    from("${project.rootDir}") {
        include("README")
        include("LICENSE")
        include("THIRD-PARTY-LICENSES")
        into("META-INF/")
    }

    from("${layout.buildDirectory.get()}/META-INF/services/") {
        into("META-INF/services/")
    }

    from(java8.output)

    bundle {
        bnd(
            """
            -exportcontents: software.*
            -removeheaders: Created-By
            -noclassforname: true
            -noextraheaders: true
            Bundle-Description: Amazon Web Services (AWS) Advanced JDBC Wrapper Driver
            Bundle-DocURL: https://github.com/aws/aws-advanced-jdbc-wrapper
            Bundle-Vendor: Amazon Web Services (AWS)
            Import-Package: javax.sql, javax.transaction.xa, javax.naming, javax.security.sasl;resolution:=optional, *;resolution:=optional
            Bundle-Activator: software.amazon.jdbc.osgi.WrapperBundleActivator
            Bundle-SymbolicName: software.aws.rds
            Bundle-Name: Amazon Web Services (AWS) Advanced JDBC Wrapper Driver
            Bundle-Copyright: Copyright Amazon.com Inc. or affiliates.
            Require-Capability: osgi.ee;filter:="(&(|(osgi.ee=J2SE)(osgi.ee=JavaSE))(version>=1.8))"
            """
        )
    }

    doFirst {
        mkdir("${layout.buildDirectory.get()}/META-INF/services/")
        val driverFile = File("${layout.buildDirectory.get()}/META-INF/services/java.sql.Driver")
        if (driverFile.createNewFile()) {
            driverFile.writeText("software.amazon.jdbc.Driver")
        }
    }

    manifest {
        attributes["Multi-Release"] = "true"
    }

    // Add multi-release content after bnd processing
    doLast {
        val java9Dir = java9.output.classesDirs.files.first()
        if (java9Dir.exists()) {
            ant.withGroovyBuilder {
                "jar"("destfile" to archiveFile.get().asFile, "update" to true) {
                    "zipfileset"("dir" to java9Dir, "prefix" to "META-INF/versions/9")
                }
            }
        }
        val java11Dir = java11.output.classesDirs.files.first()
        if (java11Dir.exists()) {
            ant.withGroovyBuilder {
                "jar"("destfile" to archiveFile.get().asFile, "update" to true) {
                    "zipfileset"("dir" to java11Dir, "prefix" to "META-INF/versions/11")
                }
            }
        }
        val java17Dir = java17.output.classesDirs.files.first()
        if (java17Dir.exists()) {
            ant.withGroovyBuilder {
                "jar"("destfile" to archiveFile.get().asFile, "update" to true) {
                    "zipfileset"("dir" to java17Dir, "prefix" to "META-INF/versions/17")
                }
            }
        }
        val java24Dir = java24.output.classesDirs.files.first()
        if (java24Dir.exists()) {
            ant.withGroovyBuilder {
                "jar"("destfile" to archiveFile.get().asFile, "update" to true) {
                    "zipfileset"("dir" to java24Dir, "prefix" to "META-INF/versions/24")
                }
            }
        }
    }
}

configurations {
    federatedAuthBundleImplementation {
        isCanBeResolved = true
    }
}

tasks.shadowJar {

    dependsOn(tasks.named(java8.compileJavaTaskName))
    dependsOn(tasks.named(java9.compileJavaTaskName))
    dependsOn(tasks.named(java11.compileJavaTaskName))
    dependsOn(tasks.named(java17.compileJavaTaskName))
    dependsOn(tasks.named(java24.compileJavaTaskName))

    configurations = listOf(project.configurations.federatedAuthBundleImplementation.get())
    from(sourceSets.main.get().output)
    from(java8.output)

    archiveBaseName.set("aws-advanced-jdbc-wrapper")
    archiveClassifier.set("bundle-federated-auth")
    duplicatesStrategy = DuplicatesStrategy.EXCLUDE

    from("${layout.buildDirectory.get()}/META-INF/services/") {
        into("META-INF/services/")
    }

    mergeServiceFiles()

    manifest {
        attributes("Implementation-Title" to "AWS Advanced JDBC Wrapper")
        attributes("Implementation-Version" to project.version)
        attributes("Implementation-Vendor" to "Amazon Web Services")
        attributes("Export-Package" to
                "software.amazon.jdbc.*,shaded.software.amazon.awssdk.*,shaded.org.apache.http.*,shaded.org.jsoup.*")
        attributes["Multi-Release"] = "true"
    }

    relocate("au", "shaded.au")
    relocate("com", "shaded.com")
    relocate("io", "shaded.io")
    relocate("org", "shaded.org")
    relocate("META-INF/versions/*/org", "shaded.org")

    relocate("software", "shaded.software") {
        exclude("software.amazon.jdbc.**")
    }

    // Add multi-release content after bnd processing
    doLast {
        val java9Dir = java9.output.classesDirs.files.first()
        if (java9Dir.exists()) {
            ant.withGroovyBuilder {
                "jar"("destfile" to archiveFile.get().asFile, "update" to true) {
                    "zipfileset"("dir" to java9Dir, "prefix" to "META-INF/versions/9")
                }
            }
        }
        val java11Dir = java11.output.classesDirs.files.first()
        if (java11Dir.exists()) {
            ant.withGroovyBuilder {
                "jar"("destfile" to archiveFile.get().asFile, "update" to true) {
                    "zipfileset"("dir" to java11Dir, "prefix" to "META-INF/versions/11")
                }
            }
        }
        val java17Dir = java17.output.classesDirs.files.first()
        if (java17Dir.exists()) {
            ant.withGroovyBuilder {
                "jar"("destfile" to archiveFile.get().asFile, "update" to true) {
                    "zipfileset"("dir" to java17Dir, "prefix" to "META-INF/versions/17")
                }
            }
        }
        val java24Dir = java24.output.classesDirs.files.first()
        if (java24Dir.exists()) {
            ant.withGroovyBuilder {
                "jar"("destfile" to archiveFile.get().asFile, "update" to true) {
                    "zipfileset"("dir" to java24Dir, "prefix" to "META-INF/versions/24")
                }
            }
        }
    }

}

junitHtmlReport {
    // The maximum depth to traverse from the results dir.
    // Any eligible reports will be included
    maxDepth = 9

    //RAG status css overrides
    cssRed = "red"
    cssAmber = "orange"
    cssGreen = "green"

    //Processing directories
    testResultsDir = "test-results"
    testReportsDir = "report"

    //Fail build when no XML files to process
    isFailOnEmpty = false
}

tasks.withType<Test> {
    dependsOn("jar")
    dependsOn(tasks.named(hibernateTest.compileJavaTaskName))
    testLogging {
        this.showStandardStreams = true
    }
    useJUnitPlatform()
    outputs.upToDateWhen { false }

    // Include hibernate test classes in the test classpath
    testClassesDirs += hibernateTest.output.classesDirs
    classpath += hibernateTest.output

    System.getProperties().forEach {
        if (it.key.toString().startsWith("test-no-")
            || it.key.toString() == "test-include-tags"
            || it.key.toString() == "test-exclude-tags"
            || it.key.toString() == "test-shard-index"
            || it.key.toString() == "test-shard-count"
            || it.key.toString() == "test-container-registry"
        ) {
            systemProperty(it.key.toString(), it.value.toString())
        }
    }

    // Disable the test report for the individual test task
    reports.junitXml.required.set(true)
    reports.html.required.set(false)

    systemProperty("java.util.logging.config.file", "${project.layout.buildDirectory.get()}/resources/test/logging-test.properties")

    if (!name.contains("performance")) {
        finalizedBy("junitHtmlReport")
    }

    val testReportsPath = "${layout.buildDirectory.get()}/test-results"
    val testReportsDir: File = file(testReportsPath)
    doFirst {
        testReportsDir.deleteRecursively()
    }
}

val testJava17MultiRelease = tasks.register<Test>("testJava17MultiRelease") {
    group = "verification"
    description = "Runs multi-release JAR coverage for Java 17-specific implementations."
    javaLauncher.set(javaToolchains.launcherFor {
        languageVersion.set(JavaLanguageVersion.of(17))
    })
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = files(tasks.jar.flatMap { it.archiveFile }) +
        (sourceSets.test.get().runtimeClasspath - sourceSets.main.get().output)
    filter.includeTestsMatching(
        "software.amazon.jdbc.plugin.AwsSecretsManagerConnectionPlugin2Test." +
            "testDifferentSecretKeyNamesUseSeparateCacheAndPendingRefreshEntries"
    )
    filter.includeTestsMatching(
        "software.amazon.jdbc.plugin.cache.CachedResultSetTest.test_oversized_metadata_array_is_rejected"
    )
    filter.includeTestsMatching(
        "software.amazon.jdbc.plugin.cache.CachedResultSetTest.test_oversized_cell_array_is_rejected"
    )
    filter.includeTestsMatching(
        "software.amazon.jdbc.plugin.cache.CachedResultSetTest.test_deeply_nested_cell_uses_configured_limit"
    )
    filter.includeTestsMatching(
        "software.amazon.jdbc.plugin.cache.CachedResultSetTest.test_primitive_array_longer_than_its_bytes_is_rejected"
    )
    filter.includeTestsMatching(
        "software.amazon.jdbc.plugin.cache.CachedResultSetTest.test_nested_arrays_share_one_budget"
    )
    filter.includeTestsMatching(
        "software.amazon.jdbc.plugin.cache.CachedResultSetTest.test_small_collections_still_read"
    )
}

tasks.test {
    dependsOn(testJava17MultiRelease)
}

tasks.register("maskJunitHtmlReport") {
    doLast {
        if (project.file("${layout.buildDirectory.get()}/report/data.js").exists()) {
            val jsFile = project.file("${layout.buildDirectory.get()}/report/data.js")
            val text = jsFile.readText()
            val regex = "\"([^\"]*(AWS_ACCESS_|AWS_SECRET_|AWS_SESSION_)[^\"]*)\", value: \"([^\"]*)\"".toRegex(setOf(RegexOption.MULTILINE, RegexOption.IGNORE_CASE))
            val maskedText = regex.replace(text, "\"$1\", value: \"*****\"")
            jsFile.writeText(maskedText)
        }
    }
}

tasks.register<Test>("test-all-environments") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-performance", "true")
    }
}

tasks.register<Test>("test-all-docker") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-aurora", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-bg", "true")
        systemProperty("test-exclude-tags", "caching")
    }
}

tasks.register<Test>("test-all-caching") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-aurora", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-bg", "true")
        systemProperty("test-valkey-cache", "true")
        systemProperty("test-include-tags", "caching")
    }
}

tasks.register<Test>("test-hibernate-only") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-aurora", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-mariadb-driver", "true")
        systemProperty("test-no-mariadb-engine", "true")
        systemProperty("test-no-openjdk8", "true")
        systemProperty("test-no-openjdk11", "true")
        // Test hibernate against Java 17+
        systemProperty("test-no-openjdk17", "false")
        systemProperty("test-no-openjdk21", "false")
        systemProperty("test-no-openjdk22", "false")
        systemProperty("test-no-openjdk24", "false")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-hibernate-only", "true")
        systemProperty("test-no-bg", "true")
    }
}

tasks.register<Test>("test-all-aurora") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-mariadb-engine", "true")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-openjdk8", "true")
        systemProperty("test-no-openjdk17", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-bg", "true")
    }
}

tasks.register<Test>("test-all-multi-az") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-mariadb-engine", "true")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-openjdk8", "true")
        systemProperty("test-no-openjdk17", "true")
        systemProperty("test-no-openjdk21", "true")
        systemProperty("test-no-openjdk24", "true")
        systemProperty("test-no-aurora", "true")
        systemProperty("test-no-bg", "true")
    }
}

tasks.register<Test>("test-all-pg-aurora") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-mysql-driver", "true")
        systemProperty("test-no-mysql-engine", "true")
        systemProperty("test-no-mariadb-driver", "true")
        systemProperty("test-no-mariadb-engine", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-openjdk8", "true")
        systemProperty("test-no-openjdk17", "true")
        systemProperty("test-no-openjdk21", "true")
        systemProperty("test-no-openjdk24", "true")
        systemProperty("test-no-bg", "true")
    }
}

tasks.register<Test>("test-all-pg-multi-az") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-mysql-driver", "true")
        systemProperty("test-no-mysql-engine", "true")
        systemProperty("test-no-mariadb-driver", "true")
        systemProperty("test-no-mariadb-engine", "true")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-openjdk8", "true")
        systemProperty("test-no-openjdk17", "true")
        systemProperty("test-no-openjdk21", "true")
        systemProperty("test-no-openjdk24", "true")
        systemProperty("test-no-aurora", "true")
        systemProperty("test-no-bg", "true")
    }
}

tasks.register<Test>("test-all-mysql-aurora") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-pg-driver", "true")
        systemProperty("test-no-pg-engine", "true")
        systemProperty("test-no-mariadb-driver", "true")
        systemProperty("test-no-mariadb-engine", "true")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-openjdk8", "true")
        systemProperty("test-no-openjdk17", "true")
        systemProperty("test-no-openjdk21", "true")
        systemProperty("test-no-openjdk24", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-bg", "true")
    }
}

tasks.register<Test>("test-all-mysql-aurora-mariadb-driver") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-pg-driver", "true")
        systemProperty("test-no-pg-engine", "true")
        systemProperty("test-no-mysql-driver", "true")
        systemProperty("test-no-mariadb-engine", "true")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-openjdk8", "true")
        systemProperty("test-no-openjdk17", "true")
        systemProperty("test-no-openjdk21", "true")
        systemProperty("test-no-openjdk24", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-bg", "true")
    }
}

tasks.register<Test>("test-all-mysql-multi-az") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-pg-driver", "true")
        systemProperty("test-no-pg-engine", "true")
        systemProperty("test-no-mariadb-engine", "true")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-openjdk8", "true")
        systemProperty("test-no-openjdk17", "true")
        systemProperty("test-no-openjdk21", "true")
        systemProperty("test-no-openjdk24", "true")
        systemProperty("test-no-aurora", "true")
        systemProperty("test-no-bg", "true")
    }
}

tasks.register<Test>("test-bgd-mysql-rds-instance-mysql-driver") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-pg-driver", "true")
        systemProperty("test-no-pg-engine", "true")
        systemProperty("test-no-mariadb-driver", "true")
        systemProperty("test-no-mariadb-engine", "true")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-openjdk8", "true")
        systemProperty("test-no-openjdk17", "true")
        systemProperty("test-no-openjdk21", "true")
        systemProperty("test-no-openjdk24", "true")
        systemProperty("test-no-aurora", "true")
        systemProperty("test-no-failover", "true")
        systemProperty("test-no-secrets-manager", "true")
        systemProperty("test-no-hikari", "true")
        systemProperty("test-no-instances-2", "true")
        systemProperty("test-no-instances-3", "true")
        systemProperty("test-no-instances-5", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-bg-only", "true")
    }
}

tasks.register<Test>("test-bgd-mysql-rds-instance-mariadb-driver") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-pg-driver", "true")
        systemProperty("test-no-pg-engine", "true")
        systemProperty("test-no-mysql-driver", "true")
        systemProperty("test-no-mariadb-engine", "true")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-openjdk8", "true")
        systemProperty("test-no-openjdk17", "true")
        systemProperty("test-no-openjdk21", "true")
        systemProperty("test-no-openjdk24", "true")
        systemProperty("test-no-aurora", "true")
        systemProperty("test-no-failover", "true")
        systemProperty("test-no-secrets-manager", "true")
        systemProperty("test-no-hikari", "true")
        systemProperty("test-no-instances-2", "true")
        systemProperty("test-no-instances-3", "true")
        systemProperty("test-no-instances-5", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-bg-only", "true")
    }
}

tasks.register<Test>("test-bgd-mysql-aurora-mysql-driver") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-pg-driver", "true")
        systemProperty("test-no-pg-engine", "true")
        systemProperty("test-no-mariadb-driver", "true")
        systemProperty("test-no-mariadb-engine", "true")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-openjdk8", "true")
        systemProperty("test-no-openjdk17", "true")
        systemProperty("test-no-openjdk21", "true")
        systemProperty("test-no-openjdk24", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-failover", "true")
        systemProperty("test-no-secrets-manager", "true")
        systemProperty("test-no-hikari", "true")
        systemProperty("test-no-instances-1", "true")
        systemProperty("test-no-instances-2", "false")
        systemProperty("test-no-instances-3", "true")
        systemProperty("test-no-instances-5", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-bg-only", "true")
    }
}

tasks.register<Test>("test-bgd-mysql-aurora-mariadb-driver") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-pg-driver", "true")
        systemProperty("test-no-pg-engine", "true")
        systemProperty("test-no-mysql-driver", "true")
        systemProperty("test-no-mariadb-engine", "true")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-openjdk8", "true")
        systemProperty("test-no-openjdk17", "true")
        systemProperty("test-no-openjdk21", "true")
        systemProperty("test-no-openjdk24", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-failover", "true")
        systemProperty("test-no-secrets-manager", "true")
        systemProperty("test-no-hikari", "true")
        systemProperty("test-no-instances-1", "true")
        systemProperty("test-no-instances-2", "false")
        systemProperty("test-no-instances-3", "true")
        systemProperty("test-no-instances-5", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-bg-only", "true")
    }
}

tasks.register<Test>("test-bgd-pg-aurora") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-mysql-driver", "true")
        systemProperty("test-no-mysql-engine", "true")
        systemProperty("test-no-mariadb-driver", "true")
        systemProperty("test-no-mariadb-engine", "true")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-openjdk8", "true")
        systemProperty("test-no-openjdk17", "true")
        systemProperty("test-no-openjdk21", "true")
        systemProperty("test-no-openjdk24", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-failover", "true")
        systemProperty("test-no-secrets-manager", "true")
        systemProperty("test-no-hikari", "true")
        systemProperty("test-no-instances-1", "true")
        systemProperty("test-no-instances-3", "true")
        systemProperty("test-no-instances-5", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-bg-only", "true")
    }
}

tasks.register<Test>("test-bgd-pg-rds-instance") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-aurora", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-mysql-driver", "true")
        systemProperty("test-no-mysql-engine", "true")
        systemProperty("test-no-mariadb-driver", "true")
        systemProperty("test-no-mariadb-engine", "true")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-openjdk8", "true")
        systemProperty("test-no-openjdk17", "true")
        systemProperty("test-no-openjdk21", "true")
        systemProperty("test-no-openjdk24", "true")
        systemProperty("test-no-failover", "true")
        systemProperty("test-no-secrets-manager", "true")
        systemProperty("test-no-hikari", "true")
        systemProperty("test-no-instances-2", "true")
        systemProperty("test-no-instances-3", "true")
        systemProperty("test-no-instances-5", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-bg-only", "true")
    }
}

// Debug

tasks.register<Test>("debug-all-environments") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.debugTests")
    doFirst {
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-bg", "true")
    }
}

tasks.register<Test>("debug-all-docker") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.debugTests")
    doFirst {
        systemProperty("test-no-aurora", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-bg", "true")
    }
}

tasks.register<Test>("debug-all-aurora") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.debugTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-bg", "true")
        systemProperty("test-no-openjdk17", "true")
        systemProperty("test-no-openjdk21", "true")
        systemProperty("test-no-openjdk24", "true")
    }
}

tasks.register<Test>("debug-hibernate-only") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.debugTests")
    doFirst {
        systemProperty("test-no-aurora", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-mariadb-driver", "true")
        systemProperty("test-no-mariadb-engine", "true")
        systemProperty("test-hibernate-only", "true")
        systemProperty("test-no-bg", "true")
    }
}

// Performance

tasks.register<Test>("test-all-aurora-performance") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-iam", "true")
        systemProperty("test-no-hikari", "true")
        systemProperty("test-no-secrets-manager", "true")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-openjdk8", "true")
        systemProperty("test-no-openjdk17", "true")
        systemProperty("test-no-openjdk21", "true")
        systemProperty("test-no-openjdk24", "true")
        systemProperty("test-no-instances-1", "true")
        systemProperty("test-no-instances-2", "true")
        systemProperty("test-exclude-tags", "advanced,rw-splitting")
        systemProperty("test-no-bg", "true")
    }
}

tasks.register<Test>("test-aurora-pg-performance") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-iam", "true")
        systemProperty("test-no-hikari", "true")
        systemProperty("test-no-secrets-manager", "true")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-openjdk8", "true")
        systemProperty("test-no-openjdk17", "true")
        systemProperty("test-no-openjdk21", "true")
        systemProperty("test-no-openjdk24", "true")
        systemProperty("test-no-mysql-driver", "true")
        systemProperty("test-no-mysql-engine", "true")
        systemProperty("test-no-mariadb-driver", "true")
        systemProperty("test-no-mariadb-engine", "true")
        systemProperty("test-no-instances-1", "true")
        systemProperty("test-no-instances-2", "true")
        systemProperty("test-exclude-tags", "advanced,rw-splitting")
        systemProperty("test-no-bg", "true")
    }
}

tasks.register<Test>("debug-aurora-pg-performance") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.debugTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-iam", "true")
        systemProperty("test-no-hikari", "true")
        systemProperty("test-no-secrets-manager", "true")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-openjdk8", "true")
        systemProperty("test-no-openjdk17", "true")
        systemProperty("test-no-openjdk21", "true")
        systemProperty("test-no-openjdk24", "true")
        systemProperty("test-no-mysql-driver", "true")
        systemProperty("test-no-mysql-engine", "true")
        systemProperty("test-no-mariadb-driver", "true")
        systemProperty("test-no-mariadb-engine", "true")
        systemProperty("test-no-instances-1", "true")
        systemProperty("test-no-instances-2", "true")
        systemProperty("test-exclude-tags", "advanced,rw-splitting")
        systemProperty("test-no-bg", "true")
    }
}

tasks.register<Test>("test-aurora-mysql-performance") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-iam", "true")
        systemProperty("test-no-hikari", "true")
        systemProperty("test-no-secrets-manager", "true")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-openjdk8", "true")
        systemProperty("test-no-openjdk17", "true")
        systemProperty("test-no-openjdk21", "true")
        systemProperty("test-no-openjdk24", "true")
        systemProperty("test-no-pg-driver", "true")
        systemProperty("test-no-pg-engine", "true")
        systemProperty("test-no-mariadb-driver", "true")
        systemProperty("test-no-mariadb-engine", "true")
        systemProperty("test-no-instances-1", "true")
        systemProperty("test-no-instances-2", "true")
        systemProperty("test-exclude-tags", "advanced,rw-splitting")
        systemProperty("test-no-bg", "true")
    }
}

tasks.register<Test>("debug-aurora-mysql-performance") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.debugTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-iam", "true")
        systemProperty("test-no-hikari", "true")
        systemProperty("test-no-secrets-manager", "true")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-openjdk8", "true")
        systemProperty("test-no-openjdk17", "true")
        systemProperty("test-no-openjdk21", "true")
        systemProperty("test-no-openjdk24", "true")
        systemProperty("test-no-pg-driver", "true")
        systemProperty("test-no-pg-engine", "true")
        systemProperty("test-no-mariadb-driver", "true")
        systemProperty("test-no-mariadb-engine", "true")
        systemProperty("test-no-instances-1", "true")
        systemProperty("test-no-instances-2", "true")
        systemProperty("test-exclude-tags", "advanced,rw-splitting")
        systemProperty("test-no-bg", "true")
    }
}

tasks.register<Test>("test-aurora-pg-advanced-performance") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-iam", "true")
        systemProperty("test-no-hikari", "true")
        systemProperty("test-no-secrets-manager", "true")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-openjdk8", "true")
        systemProperty("test-no-openjdk17", "true")
        systemProperty("test-no-openjdk21", "true")
        systemProperty("test-no-openjdk24", "true")
        systemProperty("test-no-mysql-driver", "true")
        systemProperty("test-no-mysql-engine", "true")
        systemProperty("test-no-mariadb-driver", "true")
        systemProperty("test-no-mariadb-engine", "true")
        systemProperty("test-no-instances-1", "true")
        systemProperty("test-no-instances-2", "true")
        systemProperty("test-include-tags", "advanced")
        systemProperty("test-no-bg", "true")
    }
}

tasks.register<Test>("test-aurora-mysql-advanced-performance") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-iam", "true")
        systemProperty("test-no-hikari", "true")
        systemProperty("test-no-secrets-manager", "true")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-openjdk8", "true")
        systemProperty("test-no-openjdk17", "true")
        systemProperty("test-no-openjdk21", "true")
        systemProperty("test-no-openjdk24", "true")
        systemProperty("test-no-pg-driver", "true")
        systemProperty("test-no-pg-engine", "true")
        systemProperty("test-no-mariadb-driver", "true")
        systemProperty("test-no-mariadb-engine", "true")
        systemProperty("test-no-instances-1", "true")
        systemProperty("test-no-instances-2", "true")
        systemProperty("test-include-tags", "advanced")
        systemProperty("test-no-bg", "true")
    }
}

// Autoscaling

tasks.register<Test>("test-autoscaling-only") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-autoscaling-only", "true")
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-bg", "true")
        systemProperty("test-no-openjdk17", "true")
        systemProperty("test-no-openjdk21", "true")
        systemProperty("test-no-openjdk24", "true")
    }
}

tasks.register<Test>("debug-autoscaling-only") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.debugTests")
    doFirst {
        systemProperty("test-autoscaling-only", "true")
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-bg", "true")
        systemProperty("test-no-openjdk17", "true")
        systemProperty("test-no-openjdk21", "true")
        systemProperty("test-no-openjdk24", "true")
    }
}

tasks.register<Test>("test-all-mysql-aurora-java8") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-mariadb-driver", "true")
        systemProperty("test-no-mariadb-engine", "true")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-openjdk8", "false")
        systemProperty("test-no-openjdk11", "true")
        systemProperty("test-no-openjdk17", "true")
        systemProperty("test-no-openjdk21", "true")
        systemProperty("test-no-openjdk24", "true")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-instances-2", "true")
        systemProperty("test-no-instances-5", "true")
        systemProperty("test-no-bg", "true")
    }
}

tasks.register<Test>("test-all-mysql-aurora-java11") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-mariadb-driver", "true")
        systemProperty("test-no-mariadb-engine", "true")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-openjdk8", "true")
        systemProperty("test-no-openjdk11", "false")
        systemProperty("test-no-openjdk17", "true")
        systemProperty("test-no-openjdk21", "true")
        systemProperty("test-no-openjdk24", "true")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-instances-2", "true")
        systemProperty("test-no-instances-5", "true")
        systemProperty("test-no-bg", "true")
    }
}

tasks.register<Test>("test-all-mysql-aurora-java17") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-mariadb-driver", "true")
        systemProperty("test-no-mariadb-engine", "true")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-openjdk8", "true")
        systemProperty("test-no-openjdk11", "true")
        systemProperty("test-no-openjdk17", "false")
        systemProperty("test-no-openjdk21", "true")
        systemProperty("test-no-openjdk24", "true")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-instances-2", "true")
        systemProperty("test-no-instances-5", "true")
        systemProperty("test-no-bg", "true")
    }
}

tasks.register<Test>("test-all-mysql-aurora-java21") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-mariadb-driver", "true")
        systemProperty("test-no-mariadb-engine", "true")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-openjdk8", "true")
        systemProperty("test-no-openjdk11", "true")
        systemProperty("test-no-openjdk17", "true")
        systemProperty("test-no-openjdk21", "false")
        systemProperty("test-no-openjdk24", "true")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-instances-2", "true")
        systemProperty("test-no-instances-5", "true")
        systemProperty("test-no-bg", "true")
    }
}

tasks.register<Test>("test-all-mysql-aurora-java24") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-mariadb-driver", "true")
        systemProperty("test-no-mariadb-engine", "true")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-openjdk8", "true")
        systemProperty("test-no-openjdk11", "true")
        systemProperty("test-no-openjdk17", "true")
        systemProperty("test-no-openjdk21", "true")
        systemProperty("test-no-openjdk24", "false")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-instances-2", "true")
        systemProperty("test-no-instances-5", "true")
        systemProperty("test-no-bg", "true")
    }
}

// Metrics

tasks.register<Test>("test-all-metrics") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-mariadb-engine", "true")
        systemProperty("test-no-mariadb-driver", "true")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-openjdk11", "true")
        systemProperty("test-no-openjdk17", "true")
        systemProperty("test-no-openjdk21", "true")
        systemProperty("test-no-openjdk24", "true")
        systemProperty("test-no-failover", "true")
        systemProperty("test-no-secrets-manager", "true")
        systemProperty("test-no-hikari", "true")
        systemProperty("test-no-instances-1", "true")
        systemProperty("test-no-instances-2", "true")
        systemProperty("test-no-instances-5", "true")
        systemProperty("test-no-bg", "true")
        systemProperty("test-metrics-only", "true")
    }
}

tasks.register<Test>("test-metrics-mysql-aurora") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-mariadb-engine", "true")
        systemProperty("test-no-mariadb-driver", "true")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-openjdk11", "true")
        systemProperty("test-no-openjdk17", "true")
        systemProperty("test-no-openjdk21", "true")
        systemProperty("test-no-openjdk24", "true")
        systemProperty("test-no-failover", "true")
        systemProperty("test-no-secrets-manager", "true")
        systemProperty("test-no-hikari", "true")
        systemProperty("test-no-instances-1", "true")
        systemProperty("test-no-instances-2", "true")
        systemProperty("test-no-instances-3", "true")
        systemProperty("test-no-bg", "true")
        systemProperty("test-metrics-only", "true")

        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-no-pg-engine", "true")
    }
}

tasks.register<Test>("test-metrics-mysql-multi-az") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-mariadb-engine", "true")
        systemProperty("test-no-mariadb-driver", "true")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-openjdk11", "true")
        systemProperty("test-no-openjdk17", "true")
        systemProperty("test-no-openjdk21", "true")
        systemProperty("test-no-openjdk24", "true")
        systemProperty("test-no-failover", "true")
        systemProperty("test-no-secrets-manager", "true")
        systemProperty("test-no-hikari", "true")
        systemProperty("test-no-instances-1", "true")
        systemProperty("test-no-instances-2", "true")
        systemProperty("test-no-instances-5", "true")
        systemProperty("test-no-bg", "true")
        systemProperty("test-metrics-only", "true")

        systemProperty("test-no-aurora", "true")
        systemProperty("test-no-pg-engine", "true")
    }
}

tasks.register<Test>("test-metrics-pg-aurora") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-mariadb-engine", "true")
        systemProperty("test-no-mariadb-driver", "true")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-openjdk11", "true")
        systemProperty("test-no-openjdk17", "true")
        systemProperty("test-no-openjdk21", "true")
        systemProperty("test-no-openjdk24", "true")
        systemProperty("test-no-failover", "true")
        systemProperty("test-no-secrets-manager", "true")
        systemProperty("test-no-hikari", "true")
        systemProperty("test-no-instances-1", "true")
        systemProperty("test-no-instances-2", "true")
        systemProperty("test-no-instances-3", "true")
        systemProperty("test-no-bg", "true")
        systemProperty("test-metrics-only", "true")

        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-no-mysql-engine", "true")
    }
}

tasks.register<Test>("test-metrics-pg-multi-az") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-mariadb-engine", "true")
        systemProperty("test-no-mariadb-driver", "true")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-openjdk11", "true")
        systemProperty("test-no-openjdk17", "true")
        systemProperty("test-no-openjdk21", "true")
        systemProperty("test-no-openjdk24", "true")
        systemProperty("test-no-failover", "true")
        systemProperty("test-no-secrets-manager", "true")
        systemProperty("test-no-hikari", "true")
        systemProperty("test-no-instances-1", "true")
        systemProperty("test-no-instances-2", "true")
        systemProperty("test-no-instances-5", "true")
        systemProperty("test-no-bg", "true")
        systemProperty("test-metrics-only", "true")

        systemProperty("test-no-aurora", "true")
        systemProperty("test-no-mysql-engine", "true")
    }
}

tasks.register<Test>("test-encryption-only") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-docker", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-mysql-driver", "true")
        systemProperty("test-no-mysql-engine", "true")
        systemProperty("test-no-mariadb-driver", "true")
        systemProperty("test-no-mariadb-engine", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-openjdk8", "true")
        systemProperty("test-no-openjdk17", "true")
        systemProperty("test-no-openjdk22", "true")
        systemProperty("test-no-bg", "true")
        systemProperty("test-encryption-only", "true")
    }
}

tasks.register<Test>("test-kms-encryption") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")

    systemProperty("test-no-docker", "true")
    systemProperty("test-no-performance", "true")
    systemProperty("test-no-mariadb-engine", "true")
    systemProperty("test-no-mariadb-driver", "true")
    systemProperty("test-no-graalvm", "true")
    systemProperty("test-no-openjdk11", "true")
    systemProperty("test-no-openjdk17", "true")
    systemProperty("test-no-openjdk22", "true")
    systemProperty("test-no-multi-az-instance", "true")
    systemProperty("test-no-failover", "true")
    systemProperty("test-no-secrets-manager", "true")
    systemProperty("test-no-hikari", "true")
    systemProperty("test-no-instances-1", "true")
    systemProperty("test-no-instances-3", "true")
    systemProperty("test-no-instances-5", "true")
    systemProperty("test-no-multi-az-cluster", "true")
    systemProperty("test-no-bg", "true")
    systemProperty("test-encryption-only", "true")

}

tasks.register<Test>("test-kms-encryption-docker") {
    group = "verification"
    filter.includeTestsMatching("integration.host.TestRunner.runTests")
    doFirst {
        systemProperty("test-no-aurora", "true")
        systemProperty("test-no-multi-az-cluster", "true")
        systemProperty("test-no-multi-az-instance", "true")
        systemProperty("test-no-bg", "true")
        systemProperty("test-no-performance", "true")
        systemProperty("test-no-mariadb-engine", "true")
        systemProperty("test-no-mariadb-driver", "true")
        systemProperty("test-no-graalvm", "true")
        systemProperty("test-no-openjdk11", "true")
        systemProperty("test-no-openjdk17", "true")
        systemProperty("test-no-openjdk21", "true")
        systemProperty("test-no-openjdk24", "true")
        systemProperty("test-no-instances-2", "true")
        systemProperty("test-no-instances-3", "true")
        systemProperty("test-no-instances-5", "true")
        systemProperty("test-no-failover", "true")
        systemProperty("test-no-iam", "true")
        systemProperty("test-no-secrets-manager", "true")
        systemProperty("test-no-hikari", "true")
        systemProperty("test-no-traces-telemetry", "true")
        systemProperty("test-no-metrics-telemetry", "true")
        systemProperty("test-encryption-only", "true")
    }
}
