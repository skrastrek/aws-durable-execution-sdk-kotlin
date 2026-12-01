package io.skrastrek.aws.durable.execution

import io.skrastrek.aws.durable.execution.testing.LocalDurableExecutionService
import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class LargeExecutionResultTest {
    private val string = jsonSerdes<String?>()
    private val large = "x".repeat(6 * 1024 * 1024)

    @Test
    fun largeResultIsCheckpointedOnTheExecutionOperation() =
        runTest {
            val service = LocalDurableExecutionService()

            val output = service.invoke(string, string) { _, _ -> large }

            assertEquals(DurableExecutionInvocationOutput(InvocationStatus.SUCCEEDED, ""), output)
            val update = service.updates.single()
            assertEquals("execution", update.id)
            assertEquals(OperationType.EXECUTION, update.type)
            assertEquals(OperationAction.SUCCEED, update.action)
            assertEquals("\"$large\"", update.payload)
        }

    @Test
    fun largeErrorIsCheckpointedOnTheExecutionOperation() =
        runTest {
            val service = LocalDurableExecutionService()

            val output = service.invoke<String?, String?>(string, string) { _, _ -> throw IllegalStateException(large) }

            assertEquals(DurableExecutionInvocationOutput(InvocationStatus.FAILED), output)
            val update = service.updates.single()
            assertEquals(OperationAction.FAIL, update.action)
            assertEquals("IllegalStateException" to large, update.error?.errorType to update.error?.errorMessage)
        }

    @Test
    fun resultThatFitsTheResponseIsReturnedDirectly() =
        runTest {
            val service = LocalDurableExecutionService()

            val output = service.invoke(string, string) { _, _ -> "small" }

            assertEquals(DurableExecutionInvocationOutput(InvocationStatus.SUCCEEDED, "\"small\""), output)
            assertTrue(service.updates.isEmpty())
        }
}
