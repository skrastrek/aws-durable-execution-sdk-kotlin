plugins {
    id("kmp-library")
}

kotlin {
    sourceSets {
        commonMain.dependencies {
            api(libs.kotlinx.coroutines.core)
            api(libs.kotlinx.serialization.json)
            api(libs.aws.lambda)
            implementation(libs.kotlincrypto.sha2)
            implementation(libs.kotlin.logging)
        }
        // kotlin-logging's JVM artifact declares no SLF4J dependency, and fails at the first log call without it.
        jvmMain.dependencies {
            implementation(libs.slf4j.api)
        }
        commonTest.dependencies {
            implementation(project(":testing"))
            implementation(libs.kotlinx.coroutines.test)
        }
    }
}
