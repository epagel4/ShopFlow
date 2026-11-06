plugins { id("shopflow.java-conventions") }

dependencies {
    api("org.testcontainers:testcontainers")
    api("org.testcontainers:kafka")
    api("org.testcontainers:postgresql")
    api("org.testcontainers:mongodb")
    api("org.testcontainers:elasticsearch")
    api("org.testcontainers:toxiproxy")
    api("org.apache.kafka:kafka-clients")
    api(libs.kafka.avro.serializer) { exclude(group = "org.apache.kafka", module = "kafka-clients") }
    api("org.awaitility:awaitility")
}
