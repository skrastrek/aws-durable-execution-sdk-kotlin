package io.skrastrek.aws.durable.execution

import kotlin.time.Instant

/**
 * Observes an execution, for tracing, metrics or logging. Every hook defaults to doing nothing, and an exception a
 * hook throws is ignored: a plugin never changes the outcome of an execution.
 *
 * Hooks run on the coroutine that triggers them, so they should return quickly.
 */
interface DurableExecutionPlugin {
    /** Before the handler runs. */
    fun onInvocationStart(info: InvocationInfo) {}

    /** After the invocation's outcome is decided, including invocations that suspend the execution. */
    fun onInvocationEnd(info: InvocationEndInfo) {}

    /**
     * When an operation starts ([OperationInfo.isReplay] false), or when an invocation finds it checkpointed but not
     * yet completed ([OperationInfo.isReplay] true).
     */
    fun onOperationStart(info: OperationInfo) {}

    /** Once per operation, when this SDK first sees it complete: from its own checkpoint, or from an earlier invocation's. */
    fun onOperationEnd(info: OperationInfo) {}

    /** After each checkpoint, with the operations it changed. */
    fun onOperationChange(info: OperationChangeInfo) {}

    /** Before a step attempt, a `waitForCondition` check, or a child context's block runs. */
    fun onUserFunctionStart(info: UserFunctionStartInfo) {}

    /** After the function [onUserFunctionStart] announced returns, throws, or is interrupted. */
    fun onUserFunctionEnd(info: UserFunctionEndInfo) {}
}

data class InvocationInfo(
    val requestId: String?,
    val durableExecutionArn: String,
    /** False when an earlier invocation of this execution checkpointed operations. */
    val isFirstInvocation: Boolean,
    val executionStartTimestamp: Instant?,
    val operations: Map<String, OperationInfo>,
    /** The operations the service changed since the previous invocation, such as a completed wait or callback. */
    val updatedOperations: Map<String, OperationInfo>,
)

data class InvocationEndInfo(
    val requestId: String?,
    val durableExecutionArn: String,
    val isFirstInvocation: Boolean,
    val executionStartTimestamp: Instant?,
    val operations: Map<String, OperationInfo>,
    val status: InvocationEndStatus,
    val executionError: ErrorObject?,
)

enum class InvocationEndStatus {
    SUCCEEDED,
    FAILED,

    /** The execution waits for a later invocation. */
    PENDING,

    /** The invocation failed, for example on a checkpoint error; Lambda retries it. */
    RETRYING,
}

data class OperationChangeInfo(
    val requestId: String?,
    val durableExecutionArn: String,
    val updatedOperations: Map<String, OperationInfo>,
    val operations: Map<String, OperationInfo>,
)

data class OperationInfo(
    val id: String,
    val name: String?,
    val type: OperationType,
    val subType: String?,
    val parentId: String?,
    val status: OperationStatus?,
    val startTimestamp: Instant?,
    val endTimestamp: Instant?,
    val attempt: Int?,
    /** The checkpointed, serialized result. */
    val result: String?,
    val error: ErrorObject?,
    /** True when the operation was observed from an earlier invocation's checkpoint. */
    val isReplay: Boolean,
)

data class UserFunctionStartInfo(
    val operation: OperationInfo,
    /** The step or check attempt, from 1; `null` for a child context. */
    val attempt: Int?,
    /** True when a child context runs again over operations it checkpointed in an earlier invocation. */
    val isReplayingChildren: Boolean,
)

data class UserFunctionEndInfo(
    val operation: OperationInfo,
    val attempt: Int?,
    val isReplayingChildren: Boolean,
    val outcome: UserFunctionOutcome,
    val error: Throwable?,
)

enum class UserFunctionOutcome {
    SUCCEEDED,
    FAILED,

    /** The function stopped before finishing, because the execution has to wait for a later invocation. */
    INCOMPLETE,
}

internal fun Operation.toInfo(isReplay: Boolean) =
    OperationInfo(
        id = id,
        name = name,
        type = type,
        subType = subType,
        parentId = parentId,
        status = status,
        startTimestamp = startTimestamp,
        endTimestamp = endTimestamp,
        attempt = stepDetails?.attempt,
        result = stepDetails?.result ?: callbackDetails?.result ?: contextDetails?.result ?: chainedInvokeDetails?.result,
        error = stepDetails?.error ?: callbackDetails?.error ?: contextDetails?.error ?: chainedInvokeDetails?.error,
        isReplay = isReplay,
    )
