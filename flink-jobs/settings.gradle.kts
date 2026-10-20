rootProject.name = "bismar-flink-jobs"

// Плагины ktlint и shadow живут в Gradle Plugin Portal; Maven Central
// нужен для их транзитивных зависимостей.
pluginManagement {
    repositories {
        gradlePluginPortal()
        mavenCentral()
    }
}

dependencyResolutionManagement {
    repositories {
        mavenCentral()
        maven {
            name = "confluent"
            url = uri("https://packages.confluent.io/maven/")
        }
    }
}
