package io.skrastrek.aws.durable.execution.handler

import io.skrastrek.aws.durable.execution.CheckpointDurableExecutionResponse
import io.skrastrek.aws.durable.execution.DurableContext
import io.skrastrek.aws.durable.execution.DurableExecutionClient
import io.skrastrek.aws.durable.execution.DurableLogRecord
import io.skrastrek.aws.durable.execution.DurableLogSink
import io.skrastrek.aws.durable.execution.ExecutionState
import io.skrastrek.aws.durable.execution.OperationAction
import io.skrastrek.aws.durable.execution.OperationUpdate
import io.skrastrek.aws.durable.execution.jsonSerdes
import io.skrastrek.aws.durable.execution.step
import io.skrastrek.aws.lambda.kotlin.core.Context
import io.skrastrek.aws.lambda.kotlin.core.EmptyContext
import kotlinx.coroutines.test.runTest
import kotlinx.io.Buffer
import kotlinx.io.readString
import kotlinx.io.writeString
import kotlin.test.Test
import kotlin.test.assertEquals

private class RecordingClient : DurableExecutionClient {
    val actions = mutableListOf<OperationAction>()

    override suspend fun checkpoint(
        durableExecutionArn: String,
        checkpointToken: String,
        updates: List<OperationUpdate>,
    ): CheckpointDurableExecutionResponse {
        actions += updates.map { it.action }
        return CheckpointDurableExecutionResponse(checkpointToken)
    }

    override suspend fun getExecutionState(
        durableExecutionArn: String,
        checkpointToken: String,
        marker: String,
    ) = ExecutionState()
}

private class Greeter : DurableHandler<String, String> {
    val records = mutableListOf<DurableLogRecord>()

    override val inputSerdes = jsonSerdes<String>()
    override val outputSerdes = jsonSerdes<String>()
    override val durableExecutionClient = RecordingClient()
    override val logSink = DurableLogSink { records += it }

    override suspend fun handle(
        input: String,
        context: DurableContext,
    ): String {
        context.logger.info("greeting $input as ${context.requestId}")
        return context.step("greet") { "Hello, $input!" }
    }
}

private val event =
    """
    {
      "DurableExecutionArn": "arn:aws:lambda:eu-west-1:123456789012:function:greeter:1/durable-execution/e/1",
      "CheckpointToken": "token",
      "InitialExecutionState": {
        "Operations": [
          {"Id": "execution", "Type": "EXECUTION", "Status": "STARTED", "StartTimestamp": 1796032800000, "ExecutionDetails": {"InputPayload": "\"World\""}}
        ]
      }
    }
    """.trimIndent()

private object Invocation : Context by EmptyContext {
    override val awsRequestId = "request-1"
}

class DurableHandlerTest {
    @Test
    fun runsTheDurableExecutionFromTheInvocationEvent() =
        runTest {
            val greeter = Greeter()
            val output = Buffer()

            greeter.handle(Buffer().apply { writeString(event) }, output, Invocation)

            assertEquals("""{"Status":"SUCCEEDED","Result":"\"Hello, World!\""}""", output.readString())
            assertEquals(listOf(OperationAction.START, OperationAction.SUCCEED), greeter.durableExecutionClient.actions)
        }

    @Test
    fun passesTheRequestIdAndTheLogSinkToTheExecution() =
        runTest {
            val greeter = Greeter()

            greeter.handle(Buffer().apply { writeString(event) }, Buffer(), Invocation)

            val record = greeter.records.single()
            assertEquals("greeting World as request-1", record.message)
            assertEquals("request-1", record.requestId)
        }
}
