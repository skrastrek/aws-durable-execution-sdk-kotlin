package io.skrastrek.aws.durable.execution

import io.skrastrek.aws.durable.execution.testing.LocalDurableExecutionService
import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class DurableApiErrorTest {
    private val string = jsonSerdes<String?>()

    @Test
    fun classifiesAsTheAwsSdksDo() {
        assertFalse(isRetryableDurableApiError("InvalidParameterValueException", 400, "Payload size exceeds the limit"))
        assertFalse(isRetryableDurableApiError("ResourceNotFoundException", 404, null))
        assertFalse(isRetryableDurableApiError("KMSAccessDeniedException", 502, null))
        assertTrue(isRetryableDurableApiError("InvalidParameterValueException", 400, "Invalid checkpoint token: stale"))
        assertTrue(isRetryableDurableApiError("TooManyRequestsException", 429, null))
        assertTrue(isRetryableDurableApiError("ServiceException", 500, null))
        assertTrue(isRetryableDurableApiError(null, null, null))
    }

    /** Delegates to [service], failing every checkpoint with [failure]. */
    private class FailingCheckpoints(
        private val service: LocalDurableExecutionService,
        private val failure: DurableApiException,
    ) : DurableExecutionClient by service {
        override suspend fun checkpoint(
            durableExecutionArn: String,
            checkpointToken: String,
            updates: List<OperationUpdate>,
        ): CheckpointDurableExecutionResponse = throw failure
    }

    private suspend fun run(failure: DurableApiException): DurableExecutionInvocationOutput {
        val service = LocalDurableExecutionService()
        return runDurableExecution(service.input(), FailingCheckpoints(service, failure), string, string) { _, context ->
            context.step("big") { "result" }
        }
    }

    @Test
    fun aNonRetryableCheckpointFailureFailsTheExecution() =
        runTest {
            val output = run(DurableApiException("InvalidParameterValueException", "Step result exceeds 256KB", retryable = false))

            assertEquals(InvocationStatus.FAILED, output.status)
            assertEquals("InvalidParameterValueException", output.error?.errorType)
            assertTrue(output.error?.errorMessage.orEmpty().startsWith("Step result exceeds 256KB ["))
        }

    @Test
    fun aRetryableCheckpointFailureIsThrownForLambdaToRetry() =
        runTest {
            assertFailsWith<DurableApiException> { run(DurableApiException("ServiceException", "unavailable", retryable = true)) }
        }

    @Test
    fun aFailedCheckpointNamesTheUpdateAndTheStateItWasSentFrom() =
        runTest {
            val e =
                assertFailsWith<DurableApiException> {
                    run(DurableApiException("InvalidParameterValueException", "Invalid checkpoint token", retryable = true))
                }

            assertEquals(
                "Invalid checkpoint token [START STEP 6b86b273ff34fce19d6b804eff5a3f57 \"big\" parent=root, recorded=absent, " +
                    "checkpoint 1 of this invocation (0 answered without a new token), initial state 1 page(s), 1 operation(s)]",
                e.message,
            )
            assertTrue(e.retryable)
        }
}
