package io.skrastrek.aws.durable.execution

import kotlinx.serialization.Serializable

/** When a batch stops waiting for its remaining items. With no limits set, it waits for all of them. */
data class CompletionConfig(
    /** Complete once this many items have succeeded. */
    val minSuccessful: Int? = null,
    /** Complete once more than this many items have failed. */
    val toleratedFailureCount: Int? = null,
    /** Complete once more than this percentage (0-100) of all items have failed. */
    val toleratedFailurePercentage: Double? = null,
) {
    internal fun reason(
        succeeded: Int,
        failed: Int,
        total: Int,
    ): CompletionReason? {
        val tooManyFailures =
            (toleratedFailureCount != null && failed > toleratedFailureCount) ||
                (toleratedFailurePercentage != null && failed * 100.0 > toleratedFailurePercentage * total)
        return when {
            tooManyFailures -> CompletionReason.FAILURE_TOLERANCE_EXCEEDED
            minSuccessful != null && succeeded >= minSuccessful -> CompletionReason.MIN_SUCCESSFUL_REACHED
            succeeded + failed == total -> CompletionReason.ALL_COMPLETED
            else -> null
        }
    }
}

@Serializable
enum class CompletionReason { ALL_COMPLETED, MIN_SUCCESSFUL_REACHED, FAILURE_TOLERANCE_EXCEEDED }

/** STARTED: the item started, and the batch completed before the item did. SKIPPED: the batch completed before the item started. */
@Serializable
enum class BatchItemStatus { SUCCEEDED, FAILED, STARTED, SKIPPED }

data class BatchItem<T>(
    val index: Int,
    val status: BatchItemStatus,
    val result: T? = null,
    val error: ErrorObject? = null,
)

/** The outcome of each item, in item order. Failed items do not throw until [throwIfError]. */
data class BatchResult<T>(
    val all: List<BatchItem<T>>,
    val completionReason: CompletionReason,
) {
    val succeeded: List<BatchItem<T>> get() = all.filter { it.status == BatchItemStatus.SUCCEEDED }

    val failed: List<BatchItem<T>> get() = all.filter { it.status == BatchItemStatus.FAILED }

    /** The items that had not started when the batch completed. */
    val skipped: List<BatchItem<T>> get() = all.filter { it.status == BatchItemStatus.SKIPPED }

    /** The results of the succeeded items. */
    @Suppress("UNCHECKED_CAST")
    fun results(): List<T> = succeeded.map { it.result as T }

    /** Throws the first failed item's error as a [ChildContextException]. */
    fun throwIfError() {
        failed.firstOrNull()?.let { throw ChildContextException(it.error) }
    }
}

/** What a batch checkpoints; results are replayed from the items' own checkpoints. */
@Serializable
internal data class BatchSummary(
    val statuses: List<BatchItemStatus>,
    val completionReason: CompletionReason,
)
