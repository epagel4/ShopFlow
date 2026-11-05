plugins {
    id("shopflow.java-conventions")
    id("com.github.davidmc24.gradle.plugin.avro")
}

avro {
    stringType = "String"
    fieldVisibility = "PRIVATE"
}
