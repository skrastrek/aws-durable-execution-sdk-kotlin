package io.skrastrek.aws.durable.execution

/**
 * A call to the Lambda durable execution API failed. When [retryable] is false a new invocation cannot succeed either
 * (a validation error such as a payload over the checkpoint size limit, or a KMS key problem), so the execution fails
 * instead of being retried.
 */
class DurableApiException(
    /** The service's error code, e.g. `InvalidParameterValueException`. */
    val errorCode: String?,
    message: String?,
    val retryable: Boolean,
    cause: Throwable? = null,
) : Exception(message, cause)

/**
 * The classification AWS's durable execution SDKs share (Java `DurableApiErrorClassifier`, Python
 * `_classify_error_category`, JS `classifyCheckpointError`): KMS errors and 4xx are final, except throttling (429) and a
 * stale checkpoint token; 5xx and unknown errors are retried.
 */
internal fun isRetryableDurableApiError(
    errorCode: String?,
    httpStatus: Int?,
    message: String?,
): Boolean =
    when {
        errorCode in NON_RETRYABLE_ERROR_CODES -> false
        httpStatus == null || httpStatus !in 400..499 || httpStatus == 429 -> true
        else -> errorCode == "InvalidParameterValueException" && message.orEmpty().startsWith("Invalid checkpoint token")
    }

private val NON_RETRYABLE_ERROR_CODES =
    setOf("KMSAccessDeniedException", "KMSDisabledException", "KMSInvalidStateException", "KMSNotFoundException")
