package io.skrastrek.aws.durable.execution

import io.ktor.client.HttpClient
import io.ktor.client.request.headers
import io.ktor.client.request.request
import io.ktor.client.request.setBody
import io.ktor.client.statement.bodyAsText
import io.ktor.http.ContentType
import io.ktor.http.HttpMethod
import io.ktor.http.Url
import io.ktor.http.contentType
import io.ktor.http.isSuccess
import kotlinx.serialization.json.Json
import kotlinx.serialization.modules.SerializersModule
import kotlin.time.Clock
import kotlin.time.Instant

/** The Lambda durable execution control-plane calls the SDK makes while running an execution. */
interface DurableExecutionClient {
    suspend fun checkpoint(
        durableExecutionArn: String,
        checkpointToken: String,
        updates: List<OperationUpdate>,
    ): CheckpointDurableExecutionResponse

    suspend fun getExecutionState(
        durableExecutionArn: String,
        checkpointToken: String,
        marker: String,
    ): ExecutionState
}

data class AwsCredentials(
    val accessKeyId: String,
    val secretAccessKey: String,
    val sessionToken: String? = null,
)

class DurableExecutionClientException(
    val statusCode: Int,
    val body: String,
) : Exception("Lambda durable execution API returned HTTP $statusCode: $body")

/** Calls the Lambda API over HTTPS, signed with SigV4. */
class LambdaDurableExecutionClient(
    private val credentials: AwsCredentials,
    private val region: String,
    endpoint: String = "https://lambda.$region.amazonaws.com",
    private val http: HttpClient = HttpClient(),
) : DurableExecutionClient {
    private val endpoint = endpoint.trimEnd('/')
    private val host = Url(endpoint).let { if (it.port == it.protocol.defaultPort) it.host else "${it.host}:${it.port}" }

    override suspend fun checkpoint(
        durableExecutionArn: String,
        checkpointToken: String,
        updates: List<OperationUpdate>,
    ): CheckpointDurableExecutionResponse {
        val body =
            wireJson.encodeToString(
                CheckpointDurableExecutionRequest.serializer(),
                CheckpointDurableExecutionRequest(checkpointToken, updates),
            )
        val response = send(HttpMethod.Post, "${executionPath(durableExecutionArn)}/checkpoint", emptyList(), body)
        return wireJson.decodeFromString(CheckpointDurableExecutionResponse.serializer(), response)
    }

    override suspend fun getExecutionState(
        durableExecutionArn: String,
        checkpointToken: String,
        marker: String,
    ): ExecutionState {
        val query = listOf("CheckpointToken" to checkpointToken, "Marker" to marker)
        val response = send(HttpMethod.Get, "${executionPath(durableExecutionArn)}/state", query, "")
        return wireJson.decodeFromString(ExecutionState.serializer(), response)
    }

    private fun executionPath(arn: String) = "/2025-12-01/durable-executions/${uriEncode(arn)}"

    private suspend fun send(
        method: HttpMethod,
        path: String,
        query: List<Pair<String, String>>,
        body: String,
    ): String {
        val canonicalQuery =
            query.map { uriEncode(it.first) to uriEncode(it.second) }.sortedWith(compareBy({ it.first }, { it.second }))
                .joinToString("&") { "${it.first}=${it.second}" }
        val signed =
            signV4(method.value, host, path, canonicalQuery, body, credentials, region, "lambda", amzDate(Clock.System.now().toString()))
        val response =
            http.request(endpoint + path + if (canonicalQuery.isEmpty()) "" else "?$canonicalQuery") {
                this.method = method
                headers { signed.forEach { (name, value) -> append(name, value) } }
                if (method == HttpMethod.Post) {
                    contentType(ContentType.Application.Json)
                    setBody(body)
                }
            }
        val text = response.bodyAsText()
        if (!response.status.isSuccess()) throw DurableExecutionClientException(response.status.value, text)
        return text
    }

    companion object {
        /** Credentials, region and optional `AWS_ENDPOINT_URL_LAMBDA` from the Lambda execution environment. */
        fun fromEnvironment(http: HttpClient = HttpClient()): LambdaDurableExecutionClient {
            val region = requireEnv("AWS_REGION")
            val credentials = AwsCredentials(requireEnv("AWS_ACCESS_KEY_ID"), requireEnv("AWS_SECRET_ACCESS_KEY"), env("AWS_SESSION_TOKEN"))
            val endpoint = env("AWS_ENDPOINT_URL_LAMBDA") ?: "https://lambda.$region.amazonaws.com"
            return LambdaDurableExecutionClient(credentials, region, endpoint, http)
        }

        private fun requireEnv(name: String) = env(name) ?: error("Environment variable $name is not set")
    }
}

/** The Lambda API's JSON, which sends timestamps as epoch seconds. */
internal val wireJson =
    Json {
        ignoreUnknownKeys = true
        explicitNulls = false
        serializersModule = SerializersModule { contextual(Instant::class, EpochSecondsInstantSerializer) }
    }

/** `2026-11-30T10:00:00.123456Z` to `20261130T100000Z`. */
internal fun amzDate(isoInstant: String) = isoInstant.substringBefore('.').removeSuffix("Z").filter { it != '-' && it != ':' } + "Z"
