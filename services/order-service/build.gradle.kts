plugins { id("shopflow.spring-boot-conventions") }

dependencies {
    implementation(project(":contracts:avro"))
    implementation(project(":libs:kafka-support"))
    implementation("org.springframework.boot:spring-boot-starter-web")
    implementation("org.springframework.boot:spring-boot-starter-aop")
    implementation(libs.resilience4j.spring.boot3)
    implementation("org.springframework.boot:spring-boot-starter-validation")
    implementation("org.springframework.boot:spring-boot-starter-data-jpa")
    implementation("org.springframework.boot:spring-boot-starter-data-mongodb") // read model (CQRS)
    implementation("org.flywaydb:flyway-core")
    implementation("org.flywaydb:flyway-database-postgresql")
    runtimeOnly("org.postgresql:postgresql")
    testImplementation(libs.pact.consumer.junit5)
}

// os pacts gerados são saída desta task: apagar build/pacts força regerar
tasks.named<Test>("contractTest") { outputs.dir(rootProject.layout.buildDirectory.dir("pacts")) }
