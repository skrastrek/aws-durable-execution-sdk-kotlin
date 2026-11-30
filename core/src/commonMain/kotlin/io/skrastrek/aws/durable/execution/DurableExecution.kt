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
    plugins: List<DurableExecutionPlugin> = emptyList(),
    /** The Lambda request id, passed on to [plugins]. */
    requestId: String? = null,
    handler: suspend (input: I, context: DurableContext) -> O,
): DurableExecutionInvocationOutput {
    val execution = Execution(input.durableExecutionArn, input.checkpointToken, client, logDuringReplay, plugins, requestId)
    execution.load(input.initialExecutionState)
    val isFirstInvocation = !execution.replaying
    execution.startInvocation(isFirstInvocation, input.updatedOperationIds.toSet())
    val (output, response) =
        try {
            val output = runHandler(execution, inputSerdes, outputSerdes, handler)
            output to execution.toResponse(output)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Throwable) {
            execution.endInvocation(isFirstInvocation, InvocationEndStatus.RETRYING, e.toErrorObject())
            throw e
        }
    execution.endInvocation(isFirstInvocation, InvocationEndStatus.valueOf(output.status.name), output.error)
    return response
}

private suspend fun <I, O> runHandler(
    execution: Execution,
    inputSerdes: Serdes<I>,
    outputSerdes: Serdes<O>,
    handler: suspend (input: I, context: DurableContext) -> O,
): DurableExecutionInvocationOutput =
    coroutineScope {
        val executionInput = execution.operations.values.firstOrNull { it.type == OperationType.EXECUTION }?.executionDetails?.inputPayload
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
        select {
            user.onAwait { it }
            execution.termination.onAwait { it }
        }.also { user.cancel() }
    }

/** [output] as Lambda can return it: an outcome too large for the response is checkpointed instead. */
private suspend fun Execution.toResponse(output: DurableExecutionInvocationOutput): DurableExecutionInvocationOutput {
    val executionOperation = operations.values.firstOrNull { it.type == OperationType.EXECUTION }
    if (executionOperation == null || output.status == InvocationStatus.PENDING || output.fitsLambdaResponse()) return output
    // As the Java, JS and Python SDKs do: the service records the outcome, the response carries none.
    val succeeded = output.status == InvocationStatus.SUCCEEDED
    send(
        OperationUpdate(
            executionOperation.id,
            type = OperationType.EXECUTION,
            action = if (succeeded) OperationAction.SUCCEED else OperationAction.FAIL,
            payload = output.result,
            error = output.error,
        ),
    )
    return DurableExecutionInvocationOutput(output.status, result = if (succeeded) "" else null)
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
    private val plugins: List<DurableExecutionPlugin>,
    private val requestId: String?,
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
                val changes = merge(response.newExecutionState)
                if (plugins.isNotEmpty()) announce(update, changes)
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

    /** Stores the operations in [state] and its later pages; returns each as `previous to current`. */
    private suspend fun merge(state: ExecutionState): List<Pair<Operation?, Operation>> {
        val changes = mutableListOf<Pair<Operation?, Operation>>()
        var page = state
        while (true) {
            page.operations.forEach { changes += operations.put(it.id, it) to it }
            val marker = page.nextMarker ?: return changes
            page = client.getExecutionState(arn, checkpointToken, marker)
        }
    }

    /** Calls [hook] on every plugin, ignoring what they throw. */
    fun notify(hook: DurableExecutionPlugin.() -> Unit) =
        plugins.forEach {
            try {
                it.hook()
            } catch (_: Exception) {
                // A plugin never changes the outcome of an execution.
            }
        }

    // ponytail: copies every operation per hook, O(operations) per checkpoint when plugins are registered.
    private fun infos(isReplay: Boolean = false) = operations.mapValues { it.value.toInfo(isReplay) }

    private val executionStart get() = operations.values.firstOrNull { it.type == OperationType.EXECUTION }?.startTimestamp

    fun startInvocation(
        isFirstInvocation: Boolean,
        updatedOperationIds: Set<String>,
    ) {
        if (plugins.isEmpty()) return
        val all = infos(isReplay = true)
        notify {
            onInvocationStart(
                InvocationInfo(
                    requestId,
                    arn,
                    isFirstInvocation,
                    executionStart,
                    all,
                    all.filterKeys {
                        it in
                            updatedOperationIds
                    },
                ),
            )
        }
        for (op in operations.values) {
            when {
                op.type == OperationType.EXECUTION -> {}

                !op.status.isTerminal -> {
                    notify { onOperationStart(op.toInfo(isReplay = true)) }
                }

                // Completed by the service since the previous invocation, e.g. a wait whose timer fired.
                op.id in updatedOperationIds -> {
                    notify { onOperationEnd(op.toInfo(isReplay = false)) }
                }
            }
        }
    }

    fun endInvocation(
        isFirstInvocation: Boolean,
        status: InvocationEndStatus,
        error: ErrorObject?,
    ) {
        if (plugins.isEmpty()) return
        val all = infos()
        notify { onInvocationEnd(InvocationEndInfo(requestId, arn, isFirstInvocation, executionStart, all, status, error)) }
    }

    private fun announce(
        update: OperationUpdate,
        changes: List<Pair<Operation?, Operation>>,
    ) {
        val started =
            changes.firstOrNull { (previous, current) ->
                previous == null && current.id == update.id &&
                    update.action == OperationAction.START
            }
        started?.let { (_, op) -> notify { onOperationStart(op.toInfo(isReplay = false)) } }
        val updated = changes.associate { (_, op) -> op.id to op.toInfo(isReplay = false) }
        val all = infos()
        notify { onOperationChange(OperationChangeInfo(requestId, arn, updated, all)) }
        for ((previous, op) in changes) {
            if (op.type != OperationType.EXECUTION && op.status.isTerminal && previous?.status?.isTerminal != true) {
                notify { onOperationEnd(op.toInfo(isReplay = false)) }
            }
        }
    }

    /** Runs [block], a user function of [operationId], between the user-function hooks. */
    suspend fun <T> userFunction(
        operationId: String,
        attempt: Int?,
        isReplayingChildren: Boolean,
        block: suspend () -> T,
    ): T {
        if (plugins.isEmpty()) return block()
        val info = { operations.getValue(operationId).toInfo(isReplay = false) }
        notify { onUserFunctionStart(UserFunctionStartInfo(info(), attempt, isReplayingChildren)) }
        val (outcome, error) =
            try {
                return block().also {
                    notify {
                        onUserFunctionEnd(UserFunctionEndInfo(info(), attempt, isReplayingChildren, UserFunctionOutcome.SUCCEEDED, null))
                    }
                }
            } catch (e: CancellationException) {
                UserFunctionOutcome.INCOMPLETE to e
            } catch (e: Throwable) {
                UserFunctionOutcome.FAILED to e
            }
        notify {
            onUserFunctionEnd(
                UserFunctionEndInfo(
                    info(),
                    attempt,
                    isReplayingChildren,
                    outcome,
                    error.takeIf {
                        outcome ==
                            UserFunctionOutcome.FAILED
                    },
                ),
            )
        }
        throw error
    }
}

/** Marks a batch branch's coroutine: [signal] completes when the branch has to wait for a later invocation. */
internal class Suspension : AbstractCoroutineContextElement(Suspension) {
    val signal = CompletableDeferred<Unit>()

    companion object Key : CoroutineContext.Key<Suspension>
}

internal fun Throwable.toErrorObject() = ErrorObject(errorType = this::class.simpleName, errorMessage = message)
