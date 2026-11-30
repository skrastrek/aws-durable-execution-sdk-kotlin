package io.skrastrek.aws.durable.execution

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.selects.select
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.CoroutineContext

/**
 * Runs one invocation of a durable function: replays the checkpointed operations, runs [handler] until it
 * returns, fails or reaches an operation that has to wait, and reports which of those happened.
 *
 * A result or error too large for the Lambda response is checkpointed on the EXECUTION operation instead.
 *
 * Exceptions from the checkpoint API are thrown, so Lambda retries the invocation.
 */
suspend fun <I, O> runDurableExecution(
    input: DurableExecutionInvocationInput,
    client: DurableExecutionClient,
    inputSerdes: Serdes<I>,
    outputSerdes: Serdes<O>,
    logDuringReplay: Boolean = false,
    handler: suspend (input: I, context: DurableContext) -> O,
): DurableExecutionInvocationOutput =
    coroutineScope {
        val execution = Execution(input.durableExecutionArn, input.checkpointToken, client, logDuringReplay)
        execution.load(input.initialExecutionState)
        val executionOperation = execution.operations.values.firstOrNull { it.type == OperationType.EXECUTION }
        val executionInput = executionOperation?.executionDetails?.inputPayload
        val user =
            async {
                try {
                    val result = handler(inputSerdes.deserialize(executionInput), DurableContext(execution, parentId = null))
                    DurableExecutionInvocationOutput(InvocationStatus.SUCCEEDED, result = outputSerdes.serialize(result))
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Throwable) {
                    DurableExecutionInvocationOutput(InvocationStatus.FAILED, error = e.toErrorObject())
                }
            }
        val output =
            select {
                user.onAwait { it }
                execution.termination.onAwait { it }
            }.also { user.cancel() }
        if (executionOperation == null || output.status == InvocationStatus.PENDING || output.fitsLambdaResponse()) {
            output
        } else {
            // As the Java, JS and Python SDKs do: the service records the outcome, the response carries none.
            val succeeded = output.status == InvocationStatus.SUCCEEDED
            execution.send(
                OperationUpdate(
                    executionOperation.id,
                    type = OperationType.EXECUTION,
                    action = if (succeeded) OperationAction.SUCCEED else OperationAction.FAIL,
                    payload = output.result,
                    error = output.error,
                ),
            )
            DurableExecutionInvocationOutput(output.status, result = if (succeeded) "" else null)
        }
    }

/** Lambda's 6 MB response limit, less the 50-byte margin the other SDKs keep. Measured on the whole response. */
private const val MAX_RESPONSE_BYTES = 6 * 1024 * 1024 - 50

private fun DurableExecutionInvocationOutput.fitsLambdaResponse() =
    wireJson.encodeToString(DurableExecutionInvocationOutput.serializer(), this).encodeToByteArray().size <= MAX_RESPONSE_BYTES

/** State shared by every [DurableContext] of one invocation. */
internal class Execution(
    private val arn: String,
    private var checkpointToken: String,
    private val client: DurableExecutionClient,
    val logDuringReplay: Boolean,
) {
    val operations = mutableMapOf<String, Operation>()

    /** True until the handler reaches an operation that has not completed in an earlier invocation. */
    var replaying = false

    /** Completes when the invocation has to end before the handler returns. */
    val termination = CompletableDeferred<DurableExecutionInvocationOutput>()

    // Checkpoint tokens are single-use: each call must send the token the previous one returned.
    private val mutex = Mutex()

    suspend fun load(state: ExecutionState) {
        merge(state)
        replaying = operations.values.any { it.type != OperationType.EXECUTION }
    }

    /** Persists [update] and returns the operation as the service now records it. */
    suspend fun checkpoint(update: OperationUpdate): Operation? {
        try {
            send(update)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Throwable) {
            // Not the handler's to catch: the invocation fails and Lambda retries it.
            termination.completeExceptionally(e)
            awaitCancellation()
        }
        return operations[update.id]
    }

    /** Persists [update], throwing what the checkpoint API throws. */
    suspend fun send(update: OperationUpdate) {
        // Not cancellable: a request cut off after the service accepted it would leave a spent token behind.
        withContext(NonCancellable) {
            mutex.withLock {
                val response = client.checkpoint(arn, checkpointToken, listOf(update))
                response.checkpointToken?.let { checkpointToken = it }
                merge(response.newExecutionState)
            }
        }
    }

    /**
     * Ends the invocation as PENDING; the service invokes the function again once there is progress.
     * Inside a batch branch, ends only that branch: the batch suspends once none of its branches can progress.
     */
    suspend fun suspendExecution(): Nothing {
        currentCoroutineContext()[Suspension]?.signal?.complete(Unit)
            ?: termination.complete(DurableExecutionInvocationOutput(InvocationStatus.PENDING))
        awaitCancellation()
    }

    /** Ends the execution as FAILED, whatever the handler catches. */
    suspend fun fail(error: Throwable): Nothing {
        termination.complete(DurableExecutionInvocationOutput(InvocationStatus.FAILED, error = error.toErrorObject()))
        awaitCancellation()
    }

    private suspend fun merge(state: ExecutionState) {
        var page = state
        while (true) {
            page.operations.forEach { operations[it.id] = it }
            val marker = page.nextMarker ?: return
            page = client.getExecutionState(arn, checkpointToken, marker)
        }
    }
}

/** Marks a batch branch's coroutine: [signal] completes when the branch has to wait for a later invocation. */
internal class Suspension : AbstractCoroutineContextElement(Suspension) {
    val signal = CompletableDeferred<Unit>()

    companion object Key : CoroutineContext.Key<Suspension>
}

internal fun Throwable.toErrorObject() = ErrorObject(errorType = this::class.simpleName, errorMessage = message)
