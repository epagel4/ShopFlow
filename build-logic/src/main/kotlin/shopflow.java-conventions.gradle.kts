import org.springframework.boot.gradle.plugin.SpringBootPlugin

plugins {
    `java-library`
    id("com.diffplug.spotless")
}

group = "com.shopflow"

java { toolchain { languageVersion = JavaLanguageVersion.of(21) } }

dependencies {
    // Só restrições de versão; nenhum jar do Spring entra em módulos puros.
    implementation(platform(SpringBootPlugin.BOM_COORDINATES))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testImplementation("org.assertj:assertj-core")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.withType<JavaCompile>().configureEach {
    options.compilerArgs.addAll(listOf("-parameters", "-Xlint:unchecked,deprecation"))
}

tasks.withType<Test>().configureEach {
    useJUnitPlatform()
    // Uma JVM por classe: os containers estáticos de cada IT (e seus aliases de rede, ex.: "kafka")
    // não se misturam com os da classe anterior.
    forkEvery = 1
    // Testes de integração leem configs reais do repo (ex.: infra/debezium/*.json).
    systemProperty("shopflow.repoRoot", rootDir.absolutePath)
}

spotless {
    java {
        target("src/**/*.java") // fora: código gerado pelo Avro em build/
        googleJavaFormat()
        removeUnusedImports()
    }
}
