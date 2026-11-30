package io.skrastrek.aws.durable.execution

import kotlin.test.assertEquals

/** Applies checkpoints the way the Lambda service does, and lets tests complete operations between invocations. */
class FakeDurableExecutionService(
    inputPayload: String? = null,
) : DurableExecutionClient {
    private val execution =
        Operation(
            "execution",
            type = OperationType.EXECUTION,
            status = OperationStatus.STARTED,
            executionDetails = ExecutionDetails(inputPayload),
        )
    val operations = linkedMapOf<String, Operation>()
    val updates = mutableListOf<OperationUpdate>()
    private var token = 0

    /** The operations [complete] changed since the last invocation. */
    private val updatedOperationIds = mutableSetOf<String>()

    fun input() =
        DurableExecutionInvocationInput(
            "arn:aws:lambda:eu-west-1:123456789012:function:f:\$LATEST/durable-execution/e/1",
            "token-$token",
            ExecutionState(listOf(execution) + operations.values),
            updatedOperationIds.toList(),
        )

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

    fun named(name: String) = operations.values.single { it.name == name }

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

    override suspend fun checkpoint(
        durableExecutionArn: String,
        checkpointToken: String,
        updates: List<OperationUpdate>,
    ): CheckpointDurableExecutionResponse {
        assertEquals("token-$token", checkpointToken)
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
}
