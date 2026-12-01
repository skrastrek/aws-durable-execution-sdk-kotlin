plugins {
    id("kmp-library")
}

kotlin {
    sourceSets {
        commonMain.dependencies {
            api(libs.kotlinx.coroutines.core)
            api(libs.kotlinx.serialization.json)
            implementation(libs.ktor.client.core)
            implementation(libs.kotlincrypto.hmac.sha2)
            implementation(libs.kotlincrypto.sha2)
        }
        jvmMain.dependencies {
            implementation(libs.ktor.client.java)
        }
        linuxMain.dependencies {
            implementation(libs.ktor.client.curl)
        }
        macosMain.dependencies {
            implementation(libs.ktor.client.darwin)
        }
        jsMain.dependencies {
            implementation(libs.ktor.client.js)
        }
        commonTest.dependencies {
            implementation(project(":testing"))
            implementation(libs.kotlinx.coroutines.test)
            implementation(libs.ktor.client.mock)
        }
    }
}
