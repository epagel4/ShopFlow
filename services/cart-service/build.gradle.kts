plugins { id("shopflow.spring-boot-conventions") }

dependencies {
    implementation(project(":contracts:avro"))
    implementation(project(":libs:kafka-support"))
    implementation("org.springframework.boot:spring-boot-starter-web")
    implementation("org.springframework.boot:spring-boot-starter-validation")
    implementation("org.springframework.boot:spring-boot-starter-data-redis")
}
