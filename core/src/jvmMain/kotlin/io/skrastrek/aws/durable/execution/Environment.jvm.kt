package io.skrastrek.aws.durable.execution

internal actual fun env(name: String): String? = System.getenv(name)
