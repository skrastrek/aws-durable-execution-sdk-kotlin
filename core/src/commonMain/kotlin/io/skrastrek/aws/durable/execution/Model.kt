package io.skrastrek.aws.durable.execution

import kotlinx.serialization.KSerializer
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlinx.serialization.descriptors.PrimitiveKind
import kotlinx.serialization.descriptors.PrimitiveSerialDescriptor
import kotlinx.serialization.encoding.Decoder
import kotlinx.serialization.encoding.Encoder
import kotlin.time.Instant

// The invocation event and response of a durable function, field names as in the Lambda service model. The update-side
// types are built by the SDK and handed to the client, so they carry no wire format of their own.

/** The event Lambda sends to a durable function. */
@Serializable
data class DurableExecutionInvocationInput(
    @SerialName("DurableExecutionArn") val durableExecutionArn: String,
    @SerialName("CheckpointToken") val checkpointToken: String,
    @SerialName("InitialExecutionState") val initialExecutionState: ExecutionState = ExecutionState(),
    /** The operations the service changed since the previous invocation. */
    @SerialName("UpdatedOperationIds") val updatedOperationIds: List<String> = emptyList(),
)

/** The response a durable function returns to Lambda. */
@Serializable
data class DurableExecutionInvocationOutput(
    @SerialName("Status") val status: InvocationStatus,
    @SerialName("Result") val result: String? = null,
    @SerialName("Error") val error: ErrorObject? = null,
)

@Serializable
enum class InvocationStatus { SUCCEEDED, FAILED, PENDING }

@Serializable
data class ExecutionState(
    @SerialName("Operations") val operations: List<Operation> = emptyList(),
    @SerialName("NextMarker") val nextMarker: String? = null,
)

@Serializable
data class Operation(
    @SerialName("Id") val id: String,
    @SerialName("ParentId") val parentId: String? = null,
    @SerialName("Name") val name: String? = null,
    @SerialName("Type") val type: OperationType,
    @SerialName("SubType") val subType: String? = null,
    @SerialName("Status") val status: OperationStatus,
    @SerialName("ExecutionDetails") val executionDetails: ExecutionDetails? = null,
    @SerialName("ContextDetails") val contextDetails: ContextDetails? = null,
    @SerialName("StepDetails") val stepDetails: StepDetails? = null,
    @SerialName("CallbackDetails") val callbackDetails: CallbackDetails? = null,
    @SerialName("ChainedInvokeDetails") val chainedInvokeDetails: ChainedInvokeDetails? = null,
    @SerialName("StartTimestamp") val startTimestamp: EpochMillis? = null,
    @SerialName("EndTimestamp") val endTimestamp: EpochMillis? = null,
    @SerialName("WaitDetails") val waitDetails: WaitDetails? = null,
)

// Lambda sends an operation's timestamps as epoch milliseconds, not the ISO string Instant's default serializer reads.
private typealias EpochMillis =
    @Serializable(with = EpochMillisSerializer::class)
    Instant

private object EpochMillisSerializer : KSerializer<Instant> {
    override val descriptor = PrimitiveSerialDescriptor("io.skrastrek.aws.durable.execution.EpochMillis", PrimitiveKind.LONG)

    override fun serialize(
        encoder: Encoder,
        value: Instant,
    ) = encoder.encodeLong(value.toEpochMilliseconds())

    override fun deserialize(decoder: Decoder) = Instant.fromEpochMilliseconds(decoder.decodeLong())
}

@Serializable
enum class OperationType { EXECUTION, CONTEXT, STEP, WAIT, CALLBACK, CHAINED_INVOKE }

// Internal, and the wire field stays a String: SubType is free-form in the service's API, and an execution can hold
// operations another SDK wrote, so a public enum would fail to decode a value this SDK does not write.
internal enum class OperationSubType(
    val wire: String,
) {
    STEP("Step"),
    WAIT("Wait"),
    CALLBACK("Callback"),
    RUN_IN_CHILD_CONTEXT("RunInChildContext"),
    WAIT_FOR_CALLBACK("WaitForCallback"),
    WAIT_FOR_CONDITION("WaitForCondition"),
    PARALLEL("Parallel"),
    PARALLEL_BRANCH("ParallelBranch"),
    MAP("Map"),
    MAP_ITERATION("MapIteration"),
}

@Serializable
enum class OperationStatus {
    STARTED,
    PENDING,
    READY,
    SUCCEEDED,
    FAILED,
    CANCELLED,
    TIMED_OUT,
    STOPPED,
    ;

    val isTerminal: Boolean get() = this != STARTED && this != PENDING && this != READY
}

@Serializable
data class ExecutionDetails(
    @SerialName("InputPayload") val inputPayload: String? = null,
)

@Serializable
data class ContextDetails(
    @SerialName("ReplayChildren") val replayChildren: Boolean? = null,
    @SerialName("Result") val result: String? = null,
    @SerialName("Error") val error: ErrorObject? = null,
)

@Serializable
data class StepDetails(
    @SerialName("Attempt") val attempt: Int? = null,
    @SerialName("Result") val result: String? = null,
    @SerialName("Error") val error: ErrorObject? = null,
    /** When a step waiting to retry is due again. */
    @SerialName("NextAttemptTimestamp") val nextAttemptTimestamp: EpochMillis? = null,
)

@Serializable
data class WaitDetails(
    /** When the wait is due to end. */
    @SerialName("ScheduledEndTimestamp") val scheduledEndTimestamp: EpochMillis? = null,
)

@Serializable
data class CallbackDetails(
    @SerialName("CallbackId") val callbackId: String? = null,
    @SerialName("Result") val result: String? = null,
    @SerialName("Error") val error: ErrorObject? = null,
)

@Serializable
data class ChainedInvokeDetails(
    @SerialName("Result") val result: String? = null,
    @SerialName("Error") val error: ErrorObject? = null,
)

@Serializable
data class ErrorObject(
    @SerialName("ErrorType") val errorType: String? = null,
    @SerialName("ErrorMessage") val errorMessage: String? = null,
    @SerialName("ErrorData") val errorData: String? = null,
    @SerialName("StackTrace") val stackTrace: List<String>? = null,
)

data class OperationUpdate(
    val id: String,
    val parentId: String? = null,
    val name: String? = null,
    val type: OperationType,
    val subType: String? = null,
    val action: OperationAction,
    val payload: String? = null,
    val error: ErrorObject? = null,
    val contextOptions: ContextOptions? = null,
    val stepOptions: StepOptions? = null,
    val waitOptions: WaitOptions? = null,
    val callbackOptions: CallbackOptions? = null,
    val chainedInvokeOptions: ChainedInvokeOptions? = null,
)

enum class OperationAction { START, SUCCEED, FAIL, RETRY, CANCEL }

data class ContextOptions(
    val replayChildren: Boolean,
)

data class StepOptions(
    val nextAttemptDelaySeconds: Int,
)

data class WaitOptions(
    val waitSeconds: Int,
)

data class CallbackOptions(
    val timeoutSeconds: Int? = null,
    val heartbeatTimeoutSeconds: Int? = null,
)

data class ChainedInvokeOptions(
    val functionName: String,
    val tenantId: String? = null,
)

data class CheckpointDurableExecutionResponse(
    val checkpointToken: String? = null,
    val newExecutionState: ExecutionState = ExecutionState(),
)
