plugins { id("shopflow.java-conventions") }

dependencies {
    api("org.springframework.kafka:spring-kafka")
    // kafka-clients vem do BOM do Spring Boot; o do Confluent (x.y-ccs) ganharia na resolução e divergiria do spring-kafka.
    api(libs.kafka.avro.serializer) { exclude(group = "org.apache.kafka", module = "kafka-clients") }
    implementation("org.springframework.boot:spring-boot-autoconfigure")
    implementation("io.micrometer:micrometer-tracing") // traceparent na outbox
    compileOnly("org.springframework:spring-jdbc")
    compileOnly("org.springframework:spring-webmvc")
    compileOnly("jakarta.servlet:jakarta.servlet-api")
}
