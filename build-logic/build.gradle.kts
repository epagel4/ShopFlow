plugins { `kotlin-dsl` }

dependencies {
    implementation(libs.spring.boot.gradle.plugin)
    implementation(libs.spotless.gradle.plugin)
    implementation(libs.avro.gradle.plugin)
}
