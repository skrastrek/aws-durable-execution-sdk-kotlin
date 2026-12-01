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
        commonTest.dependencies {
            implementation(project(":testing"))
            implementation(libs.kotlinx.coroutines.test)
        }
    }
}
