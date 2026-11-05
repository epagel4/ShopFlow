plugins { id("shopflow.spring-boot-conventions") }

dependencies {
    implementation(project(":contracts:avro"))
    implementation(project(":libs:kafka-support"))
    implementation("org.springframework.boot:spring-boot-starter-web")
    implementation("org.springframework.boot:spring-boot-starter-validation")
    implementation("org.springframework.boot:spring-boot-starter-data-jpa")
    implementation("org.flywaydb:flyway-core")
    implementation("org.flywaydb:flyway-database-postgresql")
    runtimeOnly("org.postgresql:postgresql")
    testImplementation(libs.pact.provider.junit5spring)
}

// verifica os pacts que o order-service (consumidor) acabou de gerar
tasks.named<Test>("contractTest") {
    dependsOn(":services:order-service:contractTest")
    inputs.dir(rootProject.layout.buildDirectory.dir("pacts")) // pact mudou → reverifica
}
