package io.skrastrek.aws.durable.execution

import io.ktor.client.HttpClient
import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.respond
import io.ktor.client.request.HttpRequestData
import io.ktor.http.headersOf
import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class LambdaDurableExecutionClientTest {
    @Test
    fun signsTheAwsGetVanillaTestVector() {
        // https://docs.aws.amazon.com/general/latest/gr/signature-v4-test-suite.html (get-vanilla)
        val headers =
            signV4(
                "GET",
                "example.amazonaws.com",
                "/",
                "",
                "",
                AwsCredentials("AKIDEXAMPLE", "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY"),
                "us-east-1",
                "service",
                "20150830T123600Z",
            )

        assertEquals(
            "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, SignedHeaders=host;x-amz-date, " +
                "Signature=5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31",
            headers["Authorization"],
        )
    }

    @Test
    fun formatsTheAmzDate() = assertEquals("20261130T100000Z", amzDate("2026-11-30T10:00:00.123456Z"))

    @Test
    fun checkpointsToTheEncodedExecutionPath() =
        runTest {
            val requests = mutableListOf<HttpRequestData>()
            val engine =
                MockEngine { request ->
                    requests += request
                    respond(
                        """{"CheckpointToken":"next","NewExecutionState":{"Operations":[]}}""",
                        headers = headersOf("Content-Type", "application/json"),
                    )
                }
            val client = LambdaDurableExecutionClient(AwsCredentials("id", "secret", "session"), "eu-west-1", http = HttpClient(engine))

            val response = client.checkpoint("arn:aws:lambda:eu-west-1:1:function:f:\$LATEST/durable-execution/e/1", "token", emptyList())

            assertEquals("next", response.checkpointToken)
            val request = requests.single()
            assertEquals(
                "https://lambda.eu-west-1.amazonaws.com/2025-12-01/durable-executions/" +
                    "arn%3Aaws%3Alambda%3Aeu-west-1%3A1%3Afunction%3Af%3A%24LATEST%2Fdurable-execution%2Fe%2F1/checkpoint",
                request.url.toString(),
            )
            assertEquals("session", request.headers["x-amz-security-token"])
            assertTrue(request.headers["Authorization"]!!.contains("SignedHeaders=host;x-amz-date;x-amz-security-token"))
        }
}
