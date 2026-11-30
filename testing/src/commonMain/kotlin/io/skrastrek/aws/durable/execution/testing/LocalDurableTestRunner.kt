package io.skrastrek.aws.durable.execution.testing

import io.skrastrek.aws.durable.execution.DurableContext
import io.skrastrek.aws.durable.execution.DurableExecutionPlugin
import io.skrastrek.aws.durable.execution.ErrorObject
import io.skrastrek.aws.durable.execution.InvocationStatus
import io.skrastrek.aws.durable.execution.Operation
import io.skrastrek.aws.durable.execution.OperationAction
import io.skrastrek.aws.durable.execution.OperationStatus
import io.skrastrek.aws.durable.execution.OperationType
import io.skrastrek.aws.durable.execution.Serdes
import kotlinx.coroutines.CancellationException

/**
 * Runs a durable function in memory, invoking it again until it completes: waits and retry delays finish
 * straight away, and chained invokes return what [stubInvoke] says. Callbacks stay open until the test
 * completes them with [LocalDurableExecutionService.completeCallback] on [service] and calls [resume].
 */
class LocalDurableTestRunner<I, O>(
    private val inputSerdes: Serdes<I>,
    private val outputSerdes: Serdes<O>,
    private val logDuringReplay: Boolean = false,
    private val plugins: List<DurableExecutionPlugin> = emptyList(),
    private val handler: suspend (input: I, context: DurableContext) -> O,
) {
    private val invokeStubs = mutableMapOf<String, suspend (String?) -> String?>()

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
        return resume(maxInvocations)
    }

    /** Invokes the current execution until it completes or waits on a callback. */
    suspend fun resume(maxInvocations: Int = 1000): TestResult<O> {
        repeat(maxInvocations) { i ->
            val output = service.invoke(inputSerdes, outputSerdes, logDuringReplay, plugins, handler)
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

    /** Does what the service does while the function is not running; false when only a callback can make progress. */
    private suspend fun advance(): Boolean {
        var progressed = false
        for (op in service.operations.values.toList()) {
            when {
                op.type == OperationType.WAIT && op.status == OperationStatus.STARTED -> {
                    service.complete(op.id, OperationStatus.SUCCEEDED)
                }

                op.type == OperationType.STEP && op.status == OperationStatus.PENDING -> {
                    service.complete(op.id, OperationStatus.READY)
                }

                op.type == OperationType.CHAINED_INVOKE && op.status == OperationStatus.STARTED -> {
                    completeInvoke(op)
                }

                else -> {
                    continue
                }
            }
            progressed = true
        }
        return progressed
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
