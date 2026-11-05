pluginManagement { includeBuild("build-logic") }

dependencyResolutionManagement {
    repositories {
        mavenCentral()
        maven("https://packages.confluent.io/maven/")
    }
}

rootProject.name = "shopflow"

include(
    "contracts:avro",
    "libs:kafka-support",
    "libs:test-support",
    "services:api-gateway",
    "services:catalog-service",
    "services:inventory-service",
    "services:cart-service",
    "services:order-service",
    "services:payment-service",
    "services:notification-service",
    "services:search-service",
)
