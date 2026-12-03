plugins {
    java
    id("org.springframework.boot") version "3.2.0"
    id("io.spring.dependency-management") version "1.1.7"
}

group = "com.example"
version = "1.0.0"

java {
    sourceCompatibility = JavaVersion.VERSION_17
}

// Spring Boot 3.2.0 manages httpclient5 at 5.2.1 and httpcore5 at 5.2.x, which are too old for the
// AWS SDK's Apache HTTP client (it needs org.apache.hc.client5.http.ssl.TlsSocketStrategy, added
// in httpclient5 5.4, which in turn needs httpcore5 5.3).
extra["httpclient5.version"] = "5.4.2"
extra["httpcore5.version"] = "5.3.3"

// Spring Boot 3.2.0 manages the PostgreSQL driver at 42.6.0, which cannot bind a value to the
// encrypted_data domain ("Unknown type encrypted_data"). The encryption plugin needs a newer one.
extra["postgresql.version"] = "42.7.14"

repositories {
    mavenLocal()
    mavenCentral()
}

dependencies {
    implementation("org.springframework.boot:spring-boot-starter-data-jpa")
    implementation("org.springframework.boot:spring-boot-starter-web")
    implementation("software.amazon.awssdk:kms:2.59.11")
    implementation("com.github.jsqlparser:jsqlparser:4.9")
    implementation(project(":aws-advanced-jdbc-wrapper"))
    runtimeOnly("org.postgresql:postgresql")
}
