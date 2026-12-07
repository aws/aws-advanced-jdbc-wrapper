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

plugins {
    id("me.champeau.jmh")
    id("com.google.osdetector") version "1.7.3"
}
val nativeClassifier: String = osdetector.classifier
val awsSdkVersion = "2.59.16" // Keep aligned with wrapper/build.gradle.kts

dependencies {
    jmhImplementation(project(":aws-advanced-jdbc-wrapper"))
    implementation("org.postgresql:postgresql:42.7.15")
    implementation("com.mysql:mysql-connector-j:26.10.0")
    implementation("org.mariadb.jdbc:mariadb-java-client:3.5.11")
    implementation("com.zaxxer:HikariCP:4.0.3")
    implementation("org.checkerframework:checker-qual:3.55.1")
    implementation("io.valkey:valkey-glide:2.3.0:$nativeClassifier")
    implementation("org.apache.commons:commons-pool2:2.13.1")
    // Optional dependency of the wrapper, required at runtime by the sqlParser,
    // autoReadWriteSplitting and kmsEncryption plugins. Without it on the benchmark classpath those
    // plugins fail with NoClassDefFoundError instead of being measured. Keep the version aligned
    // with wrapper/build.gradle.kts.
    implementation("com.github.jsqlparser:jsqlparser:4.9")
    implementation("software.amazon.awssdk:kms:$awsSdkVersion")
    implementation("software.amazon.awssdk:auth:$awsSdkVersion")
    implementation("software.amazon.awssdk:sts:$awsSdkVersion")
    jmhAnnotationProcessor("org.openjdk.jmh:jmh-generator-annprocess:1.37")

    testImplementation("org.junit.jupiter:junit-jupiter-api:5.14.5")
    testImplementation("org.mockito:mockito-inline:4.11.0") // 4.11.0 is the last version compatible with Java 8
    testRuntimeOnly("org.junit.jupiter:junit-jupiter-engine")
}

jmh {
    // Keep the JMH core version aligned with the jmh-generator-annprocess version above.
    // A mismatch (e.g. core 1.36 vs processor 1.37) produces generated stubs that reference
    // fields like InfraControl.shouldYield that don't exist in the core, failing compilation.
    jmhVersion.set("1.37")
}

tasks.named<Test>("test") {
    useJUnitPlatform()
}
