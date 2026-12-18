package io.skrastrek.aws.durable.execution

import io.skrastrek.aws.lambda.kotlin.core.withLambdaLogContext
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.isActive
import kotlinx.coroutines.selects.select
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.serialization.json.Json
import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.EmptyCoroutineContext
import io.skrastrek.aws.lambda.kotlin.coroutines.withLambdaLogContext as withCarriedLogContext

/**
 * Runs one invocation of a durable function: replays the checkpointed operations, runs [handler] until it
 * returns, fails or reaches an operation that has to wait, and reports which of those happened.
 *
 * A result or error too large for the Lambda response is checkpointed on the EXECUTION operation instead.
 *
 * Call it from a single-threaded context, such as the runtime's `runBlocking`: `parallel` and `map` branches share the
 * execution's state without locks. `DurableHandler` runs it that way.
 *
 * A retryable failure of the durable execution API is thrown, so Lambda retries the invocation; a [DurableApiException]
 * that is not retryable fails the execution instead.
 */
suspend fun <I, O> runDurableExecution(
    input: DurableExecutionInvocationInput,
    client: DurableExecutionClient,
    inputSerdes: Serdes<I>,
    outputSerdes: Serdes<O>,
    logDuringReplay: Boolean = false,
    plugins: List<DurableExecutionPlugin> = emptyList(),
    /** The Lambda request id, passed on to [plugins], [DurableContext.requestId] and every log event. */
    requestId: String? = null,
    handler: suspend (input: I, context: DurableContext) -> O,
): DurableExecutionInvocationOutput {
    // The thread's context, not a coroutine-carried one: a carrier would reinstall its own snapshot on every resume
    // and drop the fields the handler adds around its own code.
    return withLambdaLogContext("executionArn" to input.durableExecutionArn, "requestId" to requestId) {
        val execution = Execution(input.durableExecutionArn, input.checkpointToken, client, logDuringReplay, plugins, requestId)
        try {
            execution.load(input.initialExecutionState)
        } catch (e: DurableApiException) {
            if (e.retryable) throw e
            return DurableExecutionInvocationOutput(InvocationStatus.FAILED, error = e.toApiErrorObject())
        }
        val isFirstInvocation = !execution.replaying
        execution.startInvocation(isFirstInvocation, input.updatedOperationIds.toSet())
        val (output, response) =
            catching {
                val output = runHandler(execution, inputSerdes, outputSerdes, handler)
                output to execution.toResponse(output)
            }.getOrElse {
                if (it is DurableApiException && !it.retryable) {
                    // A new invocation would fail the same way, e.g. a step result over the checkpoint size limit.
                    val failed = DurableExecutionInvocationOutput(InvocationStatus.FAILED, error = it.toApiErrorObject())
                    execution.endInvocation(isFirstInvocation, InvocationEndStatus.FAILED, failed.error)
                    return failed
                }
                execution.endInvocation(isFirstInvocation, InvocationEndStatus.RETRYING, it.toErrorObject())
                throw it
            }
        execution.endInvocation(isFirstInvocation, InvocationEndStatus.valueOf(output.status.name), output.error)
        response
    }
}

private suspend fun <I, O> runHandler(
    execution: Execution,
    inputSerdes: Serdes<I>,
    outputSerdes: Serdes<O>,
    handler: suspend (input: I, context: DurableContext) -> O,
): DurableExecutionInvocationOutput =
    coroutineScope {
        val executionInput = execution.executionOperation?.executionDetails?.inputPayload
        val user =
            async {
                catching { handler(inputSerdes.deserialize(executionInput), DurableContext(execution, parentId = null)) }.fold(
                    { DurableExecutionInvocationOutput(InvocationStatus.SUCCEEDED, result = outputSerdes.serialize(it)) },
                    { DurableExecutionInvocationOutput(InvocationStatus.FAILED, error = it.toErrorObject()) },
                )
            }
        select {
            user.onAwait { it }
            execution.termination.onAwait { it }
        }.also { user.cancel() }
    }

private fun DurableApiException.toApiErrorObject() = ErrorObject(errorType = errorCode ?: "DurableApiException", errorMessage = message)

/** [output] as Lambda can return it: an outcome too large for the response is checkpointed instead. */
private suspend fun Execution.toResponse(output: DurableExecutionInvocationOutput): DurableExecutionInvocationOutput {
    val op = executionOperation
    if (op == null || output.status == InvocationStatus.PENDING || output.fitsLambdaResponse()) return output
    // As the Java, JS and Python SDKs do: the service records the outcome, the response carries none.
    val succeeded = output.status == InvocationStatus.SUCCEEDED
    send(
        OperationUpdate(
            op.id,
            type = OperationType.EXECUTION,
            action = if (succeeded) OperationAction.SUCCEED else OperationAction.FAIL,
            payload = output.result,
            error = output.error,
        ),
    )
    return DurableExecutionInvocationOutput(output.status, result = if (succeeded) "" else null)
}

/** The response as the runtime writes it: nulls omitted. */
private val responseJson = Json { explicitNulls = false }

/** Lambda's 6 MB response limit, less the 50-byte margin the other SDKs keep. Measured on the whole response. */
private const val MAX_RESPONSE_BYTES = 6 * 1024 * 1024 - 50

private fun DurableExecutionInvocationOutput.fitsLambdaResponse() =
    responseJson.encodeToString(DurableExecutionInvocationOutput.serializer(), this).encodeToByteArray().size <= MAX_RESPONSE_BYTES

/** State shared by every [DurableContext] of one invocation. */
internal class Execution(
    val arn: String,
    private var checkpointToken: String,
    private val client: DurableExecutionClient,
    val logDuringReplay: Boolean,
    private val plugins: List<DurableExecutionPlugin>,
    val requestId: String?,
) {
    val operations = mutableMapOf<String, Operation>()

    /** True until the handler has reached every operation checkpointed before this invocation, or a new one. */
    var replaying = false

    /** Operations checkpointed before this invocation that the handler has not reached yet. */
    private val unreached = mutableSetOf<String>()

    /** Completes when the invocation has to end before the handler returns. */
    val termination = CompletableDeferred<DurableExecutionInvocationOutput>()

    // Checkpoint tokens are single-use: each call must send the token the previous one returned.
    private val mutex = Mutex()

    /** Pages of state this invocation has read, and checkpoints it has sent: what a failed checkpoint is told with. */
    private var pagesRead = 0
    private var checkpointsSent = 0
    private var tokensKept = 0
    private var initialState = ""

    suspend fun load(state: ExecutionState) {
        merge(state)
        initialState = "$pagesRead page(s), ${operations.size} operation(s)"
        operations.values.filter { it.type != OperationType.EXECUTION }.mapTo(unreached) { it.id }
        replaying = unreached.isNotEmpty()
    }

    /** The handler reached operation [id]. */
    fun reach(id: String) {
        unreached -= id
        if (unreached.isEmpty()) replaying = false
    }

    /** A completed child context returned its checkpoint, so the handler will not reach the operations inside [id]. */
    fun skipChildren(id: String) {
        unreached.removeAll { descendsFrom(it, id) }
        if (unreached.isEmpty()) replaying = false
    }

    private tailrec fun descendsFrom(
        id: String,
        ancestor: String,
    ): Boolean {
        val parent = operations[id]?.parentId ?: return false
        return parent == ancestor || descendsFrom(parent, ancestor)
    }

    /** Persists [update] and returns the operation as the service now records it. */
    suspend fun checkpoint(update: OperationUpdate): Operation? {
        catching { send(update) }.getOrElse {
            // Not the handler's to catch: the invocation fails and Lambda retries it.
            termination.completeExceptionally(it)
            awaitCancellation()
        }
        return operations[update.id]
    }

    /** Persists [update], throwing what the checkpoint API throws. */
    suspend fun send(update: OperationUpdate) {
        // Not cancellable: a request cut off after the service accepted it would leave a spent token behind.
        withContext(NonCancellable) {
            mutex.withLock {
                val response =
                    try {
                        client.checkpoint(arn, checkpointToken, listOf(update))
                    } catch (e: DurableApiException) {
                        // The service names neither the update nor the state it rejected: without them a replay that
                        // diverged from the service's record reads as a bare "Invalid checkpoint token".
                        throw DurableApiException(e.errorCode, "${e.message} [${describe(update)}]", e.retryable, e)
                    }
                checkpointsSent++
                response.checkpointToken?.let { checkpointToken = it } ?: tokensKept++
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
            pagesRead++
            page.operations.forEach { changes += operations.put(it.id, it) to it }
            val marker = page.nextMarker ?: return changes
            page = client.getExecutionState(arn, checkpointToken, marker)
        }
    }

    private fun describe(update: OperationUpdate): String {
        val recorded = operations[update.id]?.status?.name ?: "absent"
        return "${update.action} ${update.type} ${update.id} \"${update.name.orEmpty()}\" parent=${update.parentId ?: "root"}, " +
            "recorded=$recorded, checkpoint ${checkpointsSent + 1} of this invocation ($tokensKept answered without a new token), " +
            "initial state $initialState"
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

    val executionOperation get() = operations.values.firstOrNull { it.type == OperationType.EXECUTION }

    private val executionStart get() = executionOperation?.startTimestamp

    fun startInvocation(
        isFirstInvocation: Boolean,
        updatedOperationIds: Set<String>,
    ) {
        if (plugins.isEmpty()) return
        val all = infos(isReplay = true)
        val updated = all.filterKeys { it in updatedOperationIds }
        notify { onInvocationStart(InvocationInfo(requestId, arn, isFirstInvocation, executionStart, all, updated)) }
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
        userBlock: suspend () -> T,
    ): T {
        // Carried by the coroutine, so parallel branches interleaving on one thread each keep their own step's fields.
        val block =
            suspend {
                withCarriedLogContext(
                    EmptyCoroutineContext,
                    "operationId" to operationId,
                    "operationName" to operations[operationId]?.name,
                    "attempt" to attempt?.toString(),
                ) { userBlock() }
            }
        if (plugins.isEmpty()) return block()
        val info = { operations.getValue(operationId).toInfo(isReplay = false) }
        notify { onUserFunctionStart(UserFunctionStartInfo(info(), attempt, isReplayingChildren)) }
        var outcome = UserFunctionOutcome.INCOMPLETE
        var error: Throwable? = null
        try {
            return block().also { outcome = UserFunctionOutcome.SUCCEEDED }
        } catch (e: Throwable) {
            // A cancelled coroutine stopped the function; a CancellationException while still active failed it.
            if (e !is CancellationException || currentCoroutineContext().isActive) {
                outcome = UserFunctionOutcome.FAILED
                error = e
            }
            throw e
        } finally {
            notify { onUserFunctionEnd(UserFunctionEndInfo(info(), attempt, isReplayingChildren, outcome, error)) }
        }
    }
}

/**
 * [runCatching] that lets cancellation through, so a cancelled coroutine stays cancelled. A [CancellationException]
 * while the coroutine is still active, such as a `withTimeout` inside a step, is an ordinary failure.
 */
internal suspend inline fun <T> catching(block: () -> T): Result<T> =
    try {
        Result.success(block())
    } catch (e: CancellationException) {
        currentCoroutineContext().ensureActive()
        Result.failure(e)
    } catch (e: Throwable) {
        Result.failure(e)
    }

/** Marks a batch branch's coroutine: [signal] completes when the branch has to wait for a later invocation. */
internal class Suspension : AbstractCoroutineContextElement(Suspension) {
    val signal = CompletableDeferred<Unit>()

    companion object Key : CoroutineContext.Key<Suspension>
}

/** A failed durable operation keeps the error its checkpoint recorded, rather than being re-wrapped as its exception. */
internal fun Throwable.toErrorObject(): ErrorObject =
    (this as? DurableOperationException)?.error
        ?: ErrorObject(
            errorType = this::class.simpleName,
            errorMessage = message,
            stackTrace = stackTraceToString().lines().map { it.trim() }.filter { it.isNotEmpty() },
        )
