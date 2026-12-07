plugins {
    id("kmp-library")
}

kotlin {
    sourceSets {
        commonMain.dependencies {
            api(project(":core"))
            api(libs.aws.lambda.kotlin.coroutines)
        }
        // MDC, the JVM log context, keeps nothing without an SLF4J provider that supports it (slf4j-simple does not).
        jvmTest.dependencies {
            implementation(libs.logback.classic)
        }
        commonTest.dependencies {
            implementation(libs.kotlinx.coroutines.test)
        }
    }
}
