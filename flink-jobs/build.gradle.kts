// Flink-джобы BISMAR AI OS.
//
// Версии закреплены точно и проверены 19.10.2026 (см. VERSIONS.md).
// Главное ограничение этого модуля — пара «Flink ↔ коннекторы»:
// под Flink 2.3 нет сборки flink-connector-kafka, поэтому взят Flink 2.2.1,
// последняя версия, для которой есть И Kafka-коннектор, И Iceberg-runtime.
// Обоснование: docs/adr/0013-flink-version-pinning.md

plugins {
    kotlin("jvm") version "2.4.21"
    id("com.gradleup.shadow") version "9.6.1"
    id("org.jlleitschuh.gradle.ktlint") version "14.2.0"
}

group = "pro.bismar"
version = "1.0.0"

repositories {
    mavenCentral()
    // kafka-protobuf-serializer не публикуется на Maven Central.
    // Без доступа к этому хосту модуль не соберётся — отражено в README.
    maven {
        name = "confluent"
        url = uri("https://packages.confluent.io/maven/")
    }
}

val flinkVersion = "2.2.1"
val flinkKafkaConnectorVersion = "5.0.0-2.2"
val icebergVersion = "1.12.0"
val confluentVersion = "8.3.2"
val clickhouseVersion = "0.10.0"
val protobufVersion = "4.36.2"
val hadoopVersion = "3.4.2"

// Собираем на JDK 21, а байткод выпускаем под Java 17.
//
// Причина: образ кластера — apache/flink:2.2.1-java17, то есть в рантайме
// JVM семнадцатая. Байткод под 21 на ней не загрузится вообще
// (UnsupportedClassVersionError при запуске джобы, а не при сборке).
// JDK 21 в сборке нужен потому, что официальный образ Gradle с JDK 17
// уже не выпускается.
//
// `options.release`, а не `targetCompatibility`: release дополнительно
// ограничивает доступный API уровнем 17, то есть ловит использование
// методов из 18+ на этапе компиляции, а не в рантайме.
//
// Оба таргета обязаны совпадать — Kotlin-плагин проверяет это и падает
// с «Inconsistent JVM-target compatibility».
java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(21)
    }
}

tasks.withType<JavaCompile>().configureEach {
    options.release.set(17)
}

kotlin {
    compilerOptions {
        jvmTarget = org.jetbrains.kotlin.gradle.dsl.JvmTarget.JVM_17
        freeCompilerArgs.addAll("-Xjsr305=strict")
    }
}

dependencies {
    // ---- Flink: предоставляется кластером, в jar не попадает.
    // Если положить его в shadow jar, классы загрузятся дважды и джоба
    // упадёт на ClassCastException при первом же чекпоинте.
    compileOnly("org.apache.flink:flink-streaming-java:$flinkVersion")
    compileOnly("org.apache.flink:flink-clients:$flinkVersion")
    compileOnly("org.apache.flink:flink-connector-base:$flinkVersion")
    compileOnly("org.apache.flink:flink-table-api-java-bridge:$flinkVersion")

    // ---- Коннекторы: их в кластере нет, поэтому они идут в jar.
    implementation("org.apache.flink:flink-connector-kafka:$flinkKafkaConnectorVersion")
    implementation("org.apache.flink:flink-avro-confluent-registry:$flinkVersion")
    implementation("org.apache.iceberg:iceberg-flink-runtime-2.2:$icebergVersion")
    // Iceberg-каталог требует org.apache.hadoop.conf.Configuration даже
    // в REST-режиме, где Hadoop больше ни для чего не нужен. Берём
    // только hadoop-common и выкидываем всё, что он тянет за собой:
    // полный Hadoop добавил бы к jar около 80 МБ и свой Guava.
    implementation("org.apache.hadoop:hadoop-common:$hadoopVersion") {
        exclude(group = "org.slf4j")
        exclude(group = "log4j")
        exclude(group = "ch.qos.reload4j")
        exclude(group = "org.apache.zookeeper")
        exclude(group = "org.apache.curator")
        exclude(group = "org.apache.kerby")
        exclude(group = "org.eclipse.jetty")
        exclude(group = "javax.servlet")
        exclude(group = "com.sun.jersey")
        exclude(group = "org.apache.hadoop", module = "hadoop-auth")
    }

    // Protobuf со схемами из Schema Registry: бизнес-события приезжают
    // в формате Confluent (magic-байт + id схемы + индексы + тело).
    implementation("io.confluent:kafka-protobuf-serializer:$confluentVersion") {
        // У сериализатора Confluent своя сборка Kafka-клиента; версия из
        // кластера Flink главнее, иначе получаем два несовместимых клиента.
        exclude(group = "org.apache.kafka", module = "kafka-clients")
    }
    // Avro-десериализатор Confluent: нужен джобе cdc-to-iceberg, которая
    // читает CDC-топики со схемой из реестра. flink-avro-confluent-registry
    // покрывает только путь через схему читателя, а здесь нужен режим
    // GenericRecord без схемы читателя вообще.
    implementation("io.confluent:kafka-avro-serializer:$confluentVersion") {
        exclude(group = "org.apache.kafka", module = "kafka-clients")
    }
    implementation("com.google.protobuf:protobuf-java:$protobufVersion")
    implementation("com.google.protobuf:protobuf-java-util:$protobufVersion")

    // ClickHouse: официального JDBC-коннектора под Flink 2.x нет,
    // поэтому sink написан свой поверх официального драйвера (ADR-0013).
    implementation("com.clickhouse:clickhouse-jdbc:$clickhouseVersion")

    implementation("io.github.oshai:kotlin-logging-jvm:8.0.4")

    // ---- Тесты.
    testImplementation(platform("org.junit:junit-bom:6.1.3"))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
    testImplementation("org.assertj:assertj-core:3.27.7")
    testImplementation("org.apache.flink:flink-streaming-java:$flinkVersion")
    testImplementation("org.apache.flink:flink-test-utils:$flinkVersion")
    testImplementation("org.apache.flink:flink-test-utils-junit:$flinkVersion")
    testImplementation("org.apache.flink:flink-clients:$flinkVersion")
    testRuntimeOnly("ch.qos.logback:logback-classic:1.6.5")
}

// Java-классы событий НЕ генерируются.
//
// Джобы читают Protobuf через DynamicMessage: KafkaProtobufDeserializer
// берёт дескриптор сообщения из Schema Registry и отдаёт универсальное
// сообщение, поля которого читаются по имени (serde/EventViews.kt).
//
// Почему так, а не кодогенерация:
//   * схема и так уже лежит в реестре, и именно она — источник истины;
//     генерировать из неё второй источник истины не нужно;
//   * добавление поля в событие не требует пересборки и переразвёртывания
//     джобы — а это главный практический выигрыш в потоковом слое,
//     где джоба живёт неделями и перезапуск стоит савепойнта;
//   * исчезает шаг сборки, зависящий от protoc и доступа к buf.build.
//
// Цена — отсутствие проверки полей на этапе компиляции. Она закрыта
// типизированными обёртками в serde/EventViews.kt, которые падают
// с именем отсутствующего поля, и тестом, который сверяет обёртки
// с фактической схемой.

tasks.test {
    useJUnitPlatform()
    testLogging {
        events("passed", "skipped", "failed")
        showStandardStreams = false
    }
}

tasks.shadowJar {
    archiveClassifier.set("all")
    mergeServiceFiles()

    // Shadow jar для Flink: relocate обязателен для библиотек, которые
    // есть и в кластере. Без этого версия из jar и версия из Flink
    // конфликтуют в одном class loader-е.
    relocate("com.google.protobuf", "pro.bismar.shaded.protobuf")
    relocate("com.google.common", "pro.bismar.shaded.guava")
    relocate("io.confluent", "pro.bismar.shaded.confluent")

    // Лишние подписи ломают проверку целостности jar.
    exclude("META-INF/*.SF", "META-INF/*.DSA", "META-INF/*.RSA")
    // Логирование предоставляет кластер.
    exclude("org/slf4j/**", "ch/qos/logback/**")
}

ktlint {
    version.set("1.8.0")
    ignoreFailures.set(false)
    filter {
        // Сгенерированный код не линтуем.
        exclude { it.file.path.contains("generated") }
    }
}

tasks.named("check") { dependsOn(tasks.named("ktlintCheck")) }
