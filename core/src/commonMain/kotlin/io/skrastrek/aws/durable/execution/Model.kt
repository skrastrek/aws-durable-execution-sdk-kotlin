package io.skrastrek.aws.durable.execution

import kotlinx.serialization.KSerializer
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlinx.serialization.descriptors.PrimitiveKind
import kotlinx.serialization.descriptors.PrimitiveSerialDescriptor
import kotlinx.serialization.encoding.Decoder
import kotlinx.serialization.encoding.Encoder
import kotlinx.serialization.json.JsonDecoder
import kotlinx.serialization.json.double
import kotlinx.serialization.json.jsonPrimitive
import kotlin.math.roundToLong
import kotlin.time.Instant

// Wire format of the Lambda durable execution API (2025-12-01), field names as in the Lambda service model.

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
    @Serializable(with = TimestampSerializer::class) @SerialName("StartTimestamp") val startTimestamp: Instant? = null,
    @Serializable(with = TimestampSerializer::class) @SerialName("EndTimestamp") val endTimestamp: Instant? = null,
)

/** ISO-8601 strings on the invocation event, epoch seconds in API responses. */
internal object TimestampSerializer : KSerializer<Instant> {
    override val descriptor = PrimitiveSerialDescriptor("Timestamp", PrimitiveKind.STRING)

    override fun serialize(
        encoder: Encoder,
        value: Instant,
    ) = encoder.encodeString(value.toString())

    override fun deserialize(decoder: Decoder): Instant {
        val value = (decoder as JsonDecoder).decodeJsonElement().jsonPrimitive
        return if (value.isString) Instant.parse(value.content) else Instant.fromEpochMilliseconds((value.double * 1000).roundToLong())
    }
}

@Serializable
enum class OperationType { EXECUTION, CONTEXT, STEP, WAIT, CALLBACK, CHAINED_INVOKE }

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

@Serializable
data class OperationUpdate(
    @SerialName("Id") val id: String,
    @SerialName("ParentId") val parentId: String? = null,
    @SerialName("Name") val name: String? = null,
    @SerialName("Type") val type: OperationType,
    @SerialName("SubType") val subType: String? = null,
    @SerialName("Action") val action: OperationAction,
    @SerialName("Payload") val payload: String? = null,
    @SerialName("Error") val error: ErrorObject? = null,
    @SerialName("ContextOptions") val contextOptions: ContextOptions? = null,
    @SerialName("StepOptions") val stepOptions: StepOptions? = null,
    @SerialName("WaitOptions") val waitOptions: WaitOptions? = null,
    @SerialName("CallbackOptions") val callbackOptions: CallbackOptions? = null,
    @SerialName("ChainedInvokeOptions") val chainedInvokeOptions: ChainedInvokeOptions? = null,
)

@Serializable
enum class OperationAction { START, SUCCEED, FAIL, RETRY, CANCEL }

@Serializable
data class ContextOptions(
    @SerialName("ReplayChildren") val replayChildren: Boolean,
)

@Serializable
data class StepOptions(
    @SerialName("NextAttemptDelaySeconds") val nextAttemptDelaySeconds: Int,
)

@Serializable
data class WaitOptions(
    @SerialName("WaitSeconds") val waitSeconds: Int,
)

@Serializable
data class CallbackOptions(
    @SerialName("TimeoutSeconds") val timeoutSeconds: Int? = null,
    @SerialName("HeartbeatTimeoutSeconds") val heartbeatTimeoutSeconds: Int? = null,
)

@Serializable
data class ChainedInvokeOptions(
    @SerialName("FunctionName") val functionName: String,
    @SerialName("TenantId") val tenantId: String? = null,
)

@Serializable
data class CheckpointDurableExecutionRequest(
    @SerialName("CheckpointToken") val checkpointToken: String,
    @SerialName("Updates") val updates: List<OperationUpdate>,
)

@Serializable
data class CheckpointDurableExecutionResponse(
    @SerialName("CheckpointToken") val checkpointToken: String? = null,
    @SerialName("NewExecutionState") val newExecutionState: ExecutionState = ExecutionState(),
)
