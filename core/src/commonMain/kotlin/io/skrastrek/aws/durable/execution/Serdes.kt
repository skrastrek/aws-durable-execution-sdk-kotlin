package io.skrastrek.aws.durable.execution

import kotlinx.serialization.KSerializer
import kotlinx.serialization.json.Json
import kotlinx.serialization.serializer

/** Turns operation results into checkpoint payloads and back. */
interface Serdes<T> {
    fun serialize(value: T): String?

    fun deserialize(payload: String?): T
}

class JsonSerdes<T>(
    private val serializer: KSerializer<T>,
    private val json: Json = durableJson,
) : Serdes<T> {
    override fun serialize(value: T): String = json.encodeToString(serializer, value)

    override fun deserialize(payload: String?): T = json.decodeFromString(serializer, payload?.takeIf { it.isNotEmpty() } ?: "null")
}

inline fun <reified T> jsonSerdes(json: Json = durableJson): Serdes<T> = JsonSerdes(json.serializersModule.serializer<T>(), json)

val durableJson =
    Json {
        ignoreUnknownKeys = true
        explicitNulls = false
        encodeDefaults = true
    }
