plugins { id("shopflow.java-conventions") }

dependencies {
    api("org.testcontainers:testcontainers")
    api("org.testcontainers:kafka")
    api("org.testcontainers:postgresql")
    api("org.testcontainers:elasticsearch")
}
