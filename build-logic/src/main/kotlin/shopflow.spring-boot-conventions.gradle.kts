plugins {
    id("shopflow.java-conventions")
    id("org.springframework.boot")
}

dependencies {
    implementation("org.springframework.boot:spring-boot-starter-actuator")
    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation("org.testcontainers:junit-jupiter")
    testImplementation("org.awaitility:awaitility")
    testImplementation(project(":libs:test-support"))
}

// Só o jar executável; mantém o COPY do Dockerfile sem ambiguidade.
tasks.jar { enabled = false }
