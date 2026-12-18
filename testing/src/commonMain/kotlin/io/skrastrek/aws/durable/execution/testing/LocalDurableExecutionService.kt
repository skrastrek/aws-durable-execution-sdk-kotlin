package io.skrastrek.aws.durable.execution.testing

import io.skrastrek.aws.durable.execution.CallbackDetails
import io.skrastrek.aws.durable.execution.ChainedInvokeDetails
import io.skrastrek.aws.durable.execution.CheckpointDurableExecutionResponse
import io.skrastrek.aws.durable.execution.ContextDetails
import io.skrastrek.aws.durable.execution.DurableContext
import io.skrastrek.aws.durable.execution.DurableExecutionClient
import io.skrastrek.aws.durable.execution.DurableExecutionInvocationInput
import io.skrastrek.aws.durable.execution.DurableExecutionInvocationOutput
import io.skrastrek.aws.durable.execution.DurableExecutionPlugin
import io.skrastrek.aws.durable.execution.ErrorObject
import io.skrastrek.aws.durable.execution.ExecutionDetails
import io.skrastrek.aws.durable.execution.ExecutionState
import io.skrastrek.aws.durable.execution.Operation
import io.skrastrek.aws.durable.execution.OperationAction
import io.skrastrek.aws.durable.execution.OperationStatus
import io.skrastrek.aws.durable.execution.OperationType
import io.skrastrek.aws.durable.execution.OperationUpdate
import io.skrastrek.aws.durable.execution.Serdes
import io.skrastrek.aws.durable.execution.StepDetails
import io.skrastrek.aws.durable.execution.runDurableExecution

/**
 * An in-memory durable execution service: applies checkpoints the way the Lambda service does, and lets tests
 * complete operations between invocations. [LocalDurableTestRunner] drives it until the execution completes.
 */
class LocalDurableExecutionService(
    inputPayload: String? = null,
) : DurableExecutionClient {
    private val execution =
        Operation(
            EXECUTION_ID,
            type = OperationType.EXECUTION,
            status = OperationStatus.STARTED,
            executionDetails = ExecutionDetails(inputPayload),
        )

    /** Every operation the execution checkpointed, by id, in the order they started. */
    val operations = linkedMapOf<String, Operation>()

    /** Every update the execution checkpointed, in order. */
    val updates = mutableListOf<OperationUpdate>()
    private var token = 0

    /** The operations [complete] changed since the last invocation. */
    private val updatedOperationIds = mutableSetOf<String>()

    /** The event Lambda would send for the next invocation. */
    fun input() =
        DurableExecutionInvocationInput(
            "arn:aws:lambda:eu-west-1:123456789012:function:f:\$LATEST/durable-execution/e/1",
            "token-$token",
            ExecutionState(listOf(execution) + operations.values.filter { it.id != EXECUTION_ID && !hiddenByCompletedParent(it) }),
            updatedOperationIds.toList(),
        )

    /** As Lambda does: a completed context's descendants are sent only when it was checkpointed to replay its children. */
    private tailrec fun hiddenByCompletedParent(op: Operation): Boolean {
        val parent = operations[op.parentId ?: return false] ?: return false
        if (parent.type == OperationType.CONTEXT && parent.status.isTerminal && parent.contextDetails?.replayChildren != true) return true
        return hiddenByCompletedParent(parent)
    }

    /** Runs one invocation of [handler] against the current state. */
    suspend fun <I, O> invoke(
        inputSerdes: Serdes<I>,
        outputSerdes: Serdes<O>,
        logDuringReplay: Boolean = false,
        plugins: List<DurableExecutionPlugin> = emptyList(),
        handler: suspend (I, DurableContext) -> O,
    ): DurableExecutionInvocationOutput {
        val input = input()
        updatedOperationIds.clear()
        return runDurableExecution(input, this, inputSerdes, outputSerdes, logDuringReplay, plugins, "request", handler)
    }

    /** The operation named [name]; fails unless exactly one has that name. */
    fun named(name: String) = operations.values.single { it.name == name }

    /** Sets the status (and for callbacks and chained invokes, the outcome) of operation [id], as the service would. */
    fun complete(
        id: String,
        status: OperationStatus,
        result: String? = null,
        error: ErrorObject? = null,
    ) {
        val op = operations.getValue(id)
        updatedOperationIds += id
        operations[id] =
            when (op.type) {
                OperationType.CALLBACK -> {
                    op.copy(
                        status = status,
                        callbackDetails = op.callbackDetails!!.copy(result = result, error = error),
                    )
                }

                OperationType.CHAINED_INVOKE -> {
                    op.copy(status = status, chainedInvokeDetails = ChainedInvokeDetails(result, error))
                }

                else -> {
                    op.copy(status = status)
                }
            }
    }

    /** Completes the callback whose id an external system would pass to `SendDurableExecutionCallbackSuccess`/`Failure`. */
    fun completeCallback(
        callbackId: String,
        status: OperationStatus,
        result: String? = null,
        error: ErrorObject? = null,
    ) = complete(operations.values.single { it.callbackDetails?.callbackId == callbackId }.id, status, result, error)

    override suspend fun checkpoint(
        durableExecutionArn: String,
        checkpointToken: String,
        updates: List<OperationUpdate>,
    ): CheckpointDurableExecutionResponse {
        check(checkpointToken == "token-$token") { "Expected checkpoint token token-$token, got $checkpointToken" }
        token++
        updates.forEach(::apply)
        this.updates += updates
        return CheckpointDurableExecutionResponse("token-$token", ExecutionState(updates.map { operations.getValue(it.id) }))
    }

    override suspend fun getExecutionState(
        durableExecutionArn: String,
        checkpointToken: String,
        marker: String,
    ) = ExecutionState()

    private fun apply(update: OperationUpdate) {
        val old = operations[update.id] ?: execution.takeIf { it.id == update.id }
        operations[update.id] =
            when (update.action) {
                OperationAction.START -> {
                    Operation(
                        update.id,
                        update.parentId,
                        update.name,
                        update.type,
                        update.subType,
                        OperationStatus.STARTED,
                        stepDetails = old?.stepDetails,
                        callbackDetails = if (update.type == OperationType.CALLBACK) CallbackDetails("callback-${update.id}") else null,
                    )
                }

                OperationAction.SUCCEED -> {
                    old!!.copy(
                        status = OperationStatus.SUCCEEDED,
                        stepDetails = StepDetails(old.stepDetails?.attempt, update.payload),
                        contextDetails = ContextDetails(update.contextOptions?.replayChildren, update.payload),
                    )
                }

                OperationAction.FAIL -> {
                    old!!.copy(
                        status = OperationStatus.FAILED,
                        stepDetails = StepDetails(old.stepDetails?.attempt, error = update.error),
                        contextDetails = ContextDetails(error = update.error),
                    )
                }

                OperationAction.RETRY -> {
                    old!!.copy(
                        status = OperationStatus.PENDING,
                        stepDetails = StepDetails((old.stepDetails?.attempt ?: 0) + 1, update.payload, update.error),
                    )
                }

                OperationAction.CANCEL -> {
                    old!!.copy(status = OperationStatus.CANCELLED)
                }
            }
    }

    internal companion object {
        const val EXECUTION_ID = "execution"
    }
}
