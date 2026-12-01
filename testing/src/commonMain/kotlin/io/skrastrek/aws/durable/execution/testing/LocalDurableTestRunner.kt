package io.skrastrek.aws.durable.execution.testing

import io.skrastrek.aws.durable.execution.DurableContext
import io.skrastrek.aws.durable.execution.DurableExecutionPlugin
import io.skrastrek.aws.durable.execution.DurableLogSink
import io.skrastrek.aws.durable.execution.ErrorObject
import io.skrastrek.aws.durable.execution.InvocationStatus
import io.skrastrek.aws.durable.execution.Operation
import io.skrastrek.aws.durable.execution.OperationAction
import io.skrastrek.aws.durable.execution.OperationStatus
import io.skrastrek.aws.durable.execution.OperationType
import io.skrastrek.aws.durable.execution.Serdes
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.delay
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/**
 * Runs a durable function in memory, invoking it again until it completes. Waits and retry delays take their
 * real duration through [delay], in order: run under `runTest` and virtual time skips them, so the test can
 * assert on `currentTime`. Chained invokes return what [stubInvoke] says, straight away. Callbacks stay open
 * until the test completes them with [LocalDurableExecutionService.completeCallback] on [service] and calls [resume].
 */
class LocalDurableTestRunner<I, O>(
    private val inputSerdes: Serdes<I>,
    private val outputSerdes: Serdes<O>,
    private val logDuringReplay: Boolean = false,
    private val plugins: List<DurableExecutionPlugin> = emptyList(),
    private val logSink: DurableLogSink = DurableLogSink.Stdout,
    private val handler: suspend (input: I, context: DurableContext) -> O,
) {
    private val invokeStubs = mutableMapOf<String, suspend (String?) -> String?>()

    /** When each pending wait or retry delay is due, on [now]'s clock. */
    private val timers = mutableMapOf<String, Duration>()
    private var seenUpdates = 0

    // ponytail: advances only by the runner's own delays; time a handler spends inside an invocation (e.g. a delay
    // in a step) is not added, so a timer it starts fires that much early. Read TestCoroutineScheduler if that matters.
    private var now = Duration.ZERO

    /** The execution the last [runUntilComplete] started. */
    var service = LocalDurableExecutionService()
        private set

    /** Makes chained invokes of [functionName] return what [block] returns for their input, or fail with what it throws. */
    fun <A, B> stubInvoke(
        functionName: String,
        inputSerdes: Serdes<A>,
        outputSerdes: Serdes<B>,
        block: suspend (A) -> B,
    ) {
        invokeStubs[functionName] = { outputSerdes.serialize(block(inputSerdes.deserialize(it))) }
    }

    /** Starts a new execution with [input] and invokes it until it completes or waits on a callback. */
    suspend fun runUntilComplete(
        input: I,
        maxInvocations: Int = 1000,
    ): TestResult<O> {
        service = LocalDurableExecutionService(inputSerdes.serialize(input))
        timers.clear()
        seenUpdates = 0
        now = Duration.ZERO
        return resume(maxInvocations)
    }

    /** Invokes the current execution until it completes or waits on a callback. */
    suspend fun resume(maxInvocations: Int = 1000): TestResult<O> {
        repeat(maxInvocations) { i ->
            val output = service.invoke(inputSerdes, outputSerdes, logDuringReplay, plugins, logSink, handler)
            if (output.status != InvocationStatus.PENDING || !advance()) {
                // A result too large for the response is checkpointed on the execution instead.
                val payload = output.result?.takeIf { it.isNotEmpty() } ?: execution()?.result
                val error = output.error ?: execution()?.error
                val result = if (output.status == InvocationStatus.SUCCEEDED) outputSerdes.deserialize(payload) else null
                return TestResult(output.status, result, error, i + 1, service.operations.values.toList())
            }
        }
        error("Execution did not complete within $maxInvocations invocations")
    }

    private fun execution() = service.operations[LocalDurableExecutionService.EXECUTION_ID]

    /**
     * Does what the service does while the function is not running: completes chained invokes, or else delays
     * until the next wait or retry delay is due and completes the operations due by then. False when only a
     * callback can make progress.
     */
    private suspend fun advance(): Boolean {
        for (update in service.updates.drop(seenUpdates)) {
            val seconds =
                when (update.action) {
                    OperationAction.START -> update.waitOptions?.waitSeconds
                    OperationAction.RETRY -> update.stepOptions?.nextAttemptDelaySeconds
                    else -> null
                }
            if (seconds != null) timers[update.id] = now + seconds.seconds
        }
        seenUpdates = service.updates.size

        val invokes = service.operations.values.filter { it.type == OperationType.CHAINED_INVOKE && it.status == OperationStatus.STARTED }
        invokes.forEach { completeInvoke(it) }
        if (invokes.isNotEmpty()) return true

        val due = timers.values.minOrNull() ?: return false
        delay(due - now)
        now = due
        for (id in timers.filterValues { it <= now }.keys) {
            timers -= id
            val ready = if (service.operations.getValue(id).type == OperationType.WAIT) OperationStatus.SUCCEEDED else OperationStatus.READY
            service.complete(id, ready)
        }
        return true
    }

    private suspend fun completeInvoke(op: Operation) {
        val start = service.updates.last { it.id == op.id && it.action == OperationAction.START }
        val functionName = start.chainedInvokeOptions!!.functionName
        val stub = invokeStubs[functionName] ?: error("No stub for chained invoke of $functionName; call stubInvoke")
        try {
            service.complete(op.id, OperationStatus.SUCCEEDED, result = stub(start.payload))
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            service.complete(op.id, OperationStatus.FAILED, error = ErrorObject(e::class.simpleName, e.message))
        }
    }
}

data class TestResult<O>(
    val status: InvocationStatus,
    /** The handler's result, when [status] is SUCCEEDED. */
    val result: O?,
    val error: ErrorObject?,
    val invocations: Int,
    val operations: List<Operation>,
) {
    /** The operation named [name]; fails unless exactly one has that name. */
    fun operation(name: String) = operations.single { it.name == name }
}

/** The payload this operation checkpointed as its result, whatever its type. */
val Operation.result: String?
    get() =
        when (type) {
            OperationType.STEP -> stepDetails?.result
            OperationType.CONTEXT, OperationType.EXECUTION -> contextDetails?.result
            OperationType.CALLBACK -> callbackDetails?.result
            OperationType.CHAINED_INVOKE -> chainedInvokeDetails?.result
            OperationType.WAIT -> null
        }

/** The error this operation checkpointed, whatever its type. */
val Operation.error: ErrorObject?
    get() =
        when (type) {
            OperationType.STEP -> stepDetails?.error
            OperationType.CONTEXT, OperationType.EXECUTION -> contextDetails?.error
            OperationType.CALLBACK -> callbackDetails?.error
            OperationType.CHAINED_INVOKE -> chainedInvokeDetails?.error
            OperationType.WAIT -> null
        }
