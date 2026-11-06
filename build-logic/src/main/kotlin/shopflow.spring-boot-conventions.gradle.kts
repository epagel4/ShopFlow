plugins {
    id("shopflow.java-conventions")
    id("org.springframework.boot")
}

dependencies {
    implementation("org.springframework.boot:spring-boot-starter-actuator")
    // Observabilidade: traces OTLP (Micrometer Tracing → OpenTelemetry) e métricas Prometheus.
    // O exporter só é criado com management.otlp.tracing.endpoint definido (compose); testes não exportam.
    implementation("io.micrometer:micrometer-tracing-bridge-otel")
    implementation("io.opentelemetry:opentelemetry-exporter-otlp")
    runtimeOnly("io.micrometer:micrometer-registry-prometheus")
    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation("org.testcontainers:junit-jupiter")
    testImplementation("org.awaitility:awaitility")
    testImplementation(project(":libs:test-support"))
}

// Só o jar executável; mantém o COPY do Dockerfile sem ambiguidade.
tasks.jar { enabled = false }

// Contratos Pact rodam à parte: o consumidor gera os pacts em build/pacts (raiz) e os provedores
// verificam esses arquivos. Ordem: consumidor antes dos provedores (dependsOn nos provedores).
val contractTest by tasks.registering(Test::class) {
    description = "Testes de contrato Pact (@Tag(\"contract\"))"
    group = "verification"
    testClassesDirs = sourceSets["test"].output.classesDirs
    classpath = sourceSets["test"].runtimeClasspath
    useJUnitPlatform { includeTags("contract") }
    systemProperty("pact.rootDir", rootProject.layout.buildDirectory.dir("pacts").get().asFile.absolutePath)
    systemProperty("pact.verifier.publishResults", "false")
}

tasks.test { useJUnitPlatform { excludeTags("contract") } }
tasks.check { dependsOn(contractTest) }
