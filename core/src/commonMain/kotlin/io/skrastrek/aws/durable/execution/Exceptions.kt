package io.skrastrek.aws.durable.execution

/** A durable operation ended unsuccessfully; [error] is what its checkpoint recorded. */
sealed class DurableOperationException(
    val error: ErrorObject?,
    fallbackMessage: String,
) : Exception(error?.errorMessage ?: fallbackMessage)

class StepException(
    error: ErrorObject?,
) : DurableOperationException(error, "Step failed")

class ChildContextException(
    error: ErrorObject?,
) : DurableOperationException(error, "Child context failed")

/** [status] is FAILED, TIMED_OUT, CANCELLED or STOPPED; `null` when raised by [DurableContext.waitForCallback]. */
class CallbackException(
    error: ErrorObject?,
    val status: OperationStatus?,
) : DurableOperationException(error, "Callback ended with status $status")

class InvokeException(
    error: ErrorObject?,
    val status: OperationStatus,
) : DurableOperationException(error, "Invoke ended with status $status")

/** An AT_MOST_ONCE_PER_RETRY step attempt was interrupted before its result was checkpointed. */
class StepInterruptedException(
    message: String,
) : Exception(message)

/** The handler started a different operation than the one checkpointed at the same position. */
class NonDeterministicExecutionException(
    message: String,
) : Exception(message)
