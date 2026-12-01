pluginManagement {
    includeBuild("build-logic")
}

dependencyResolutionManagement {
    repositories {
        mavenCentral()
    }
}

rootProject.name = "aws-durable-execution-sdk-kotlin"

include(
    "core",
    "handler",
    "testing",
)
