package io.skrastrek.aws.durable.execution

internal actual fun env(name: String): String? = js("process.env[name]") as String?
