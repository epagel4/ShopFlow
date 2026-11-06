plugins { id("shopflow.avro-conventions") }

dependencies {
    api(libs.avro)
    testImplementation(project(":libs:test-support")) // Schema Registry (Testcontainers) + serializers
}
