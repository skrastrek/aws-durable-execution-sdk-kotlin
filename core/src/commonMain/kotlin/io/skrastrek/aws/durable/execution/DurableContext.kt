package io.skrastrek.aws.durable.execution

import io.skrastrek.aws.durable.execution.OperationStatus.CANCELLED
import io.skrastrek.aws.durable.execution.OperationStatus.FAILED
import io.skrastrek.aws.durable.execution.OperationStatus.PENDING
import io.skrastrek.aws.durable.execution.OperationStatus.STARTED
import io.skrastrek.aws.durable.execution.OperationStatus.STOPPED
import io.skrastrek.aws.durable.execution.OperationStatus.SUCCEEDED
import io.skrastrek.aws.durable.execution.OperationStatus.TIMED_OUT
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.async
import kotlinx.coroutines.cancelChildren
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.launch
import kotlinx.coroutines.selects.select
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit
import kotlinx.serialization.builtins.serializer
import org.kotlincrypto.hash.sha2.SHA256
import kotlin.math.ceil
import kotlin.time.Duration

/**
 * Durable operations of one execution or child context.
 *
 * Operations must start in the same order on every invocation: they are identified by their position.
 * Run non-deterministic code (time, randomness, I/O) inside [step].
 */
class DurableContext internal constructor(
    private val execution: Execution,
    private val parentId: String?,
) {
    private var counter = 0

    /** True while the handler is re-running operations completed in earlier invocations. */
    val isReplaying: Boolean get() = execution.replaying

    /** Drops records while replaying, unless the execution runs with `logDuringReplay`. */
    val logger = DurableLogger { execution.replaying && !execution.logDuringReplay }

    /** Runs [block] once and checkpoints its result, retrying failures as [retryStrategy] decides. */
    suspend fun <T> step(
        name: String? = null,
        serdes: Serdes<T>,
        retryStrategy: RetryStrategy = RetryStrategy.Default,
        semantics: StepSemantics = StepSemantics.AT_LEAST_ONCE_PER_RETRY,
        block: suspend StepScope.() -> T,
    ): T {
        val (id, op) = next(OperationType.STEP, name)

        fun update(
            action: OperationAction,
            payload: String? = null,
            error: ErrorObject? = null,
            options: StepOptions? = null,
        ) = OperationUpdate(id, parentId, name, OperationType.STEP, "Step", action, payload, error, stepOptions = options)

        when (op?.status) {
            SUCCEEDED -> {
                return serdes.deserialize(op.stepDetails?.result)
            }

            FAILED -> {
                throw StepException(op.stepDetails?.error)
            }

            PENDING -> {
                execution.suspendExecution()
            }

            // Waiting for the retry delay.
            else -> {}
        }
        val attempt = (op?.stepDetails?.attempt ?: 0) + 1
        val outcome =
            if (op?.status == STARTED && semantics == StepSemantics.AT_MOST_ONCE_PER_RETRY) {
                Result.failure(StepInterruptedException("Step $id was interrupted before its result was checkpointed"))
            } else {
                // A STARTED step was interrupted: run it again without a second START.
                if (op?.status != STARTED) execution.checkpoint(update(OperationAction.START))
                try {
                    Result.success(execution.userFunction(id, attempt, isReplayingChildren = false) { StepScope(attempt, logger).block() })
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Throwable) {
                    Result.failure(e)
                }
            }
        outcome.onSuccess {
            execution.checkpoint(update(OperationAction.SUCCEED, payload = serdes.serialize(it)))
            return it
        }
        val failure = outcome.exceptionOrNull()!!
        val error = failure.toErrorObject()
        val delay = retryStrategy.delayBeforeNextAttempt(failure, attempt)
        if (delay != null) {
            execution.checkpoint(update(OperationAction.RETRY, error = error, options = StepOptions(delay.toCheckpointSeconds())))
            execution.suspendExecution()
        }
        execution.checkpoint(update(OperationAction.FAIL, error = error))
        throw StepException(error)
    }

    /** Suspends the execution for [duration], without running or billing the function meanwhile. */
    suspend fun wait(
        duration: Duration,
        name: String? = null,
    ) {
        val (id, op) = next(OperationType.WAIT, name)
        if (op?.status == SUCCEEDED) return
        if (op == null) {
            execution.checkpoint(
                OperationUpdate(
                    id,
                    parentId,
                    name,
                    OperationType.WAIT,
                    "Wait",
                    OperationAction.START,
                    waitOptions = WaitOptions(duration.toCheckpointSeconds()),
                ),
            )
        }
        execution.suspendExecution()
    }

    /** Runs [block] with its own operations, checkpointing only its result once it completes. */
    suspend fun <T> runInChildContext(
        name: String? = null,
        serdes: Serdes<T>,
        block: suspend DurableContext.() -> T,
    ): T = childContext(next(OperationType.CONTEXT, name), name, "RunInChildContext", serdes, ::ChildContextException, block)

    /** Creates a callback an external system completes through `SendDurableExecutionCallbackSuccess`/`Failure`. */
    suspend fun <T> createCallback(
        name: String? = null,
        serdes: Serdes<T>,
        timeout: Duration? = null,
        heartbeatTimeout: Duration? = null,
    ): DurableCallback<T> {
        val (id, existing) = next(OperationType.CALLBACK, name)
        val op =
            existing ?: execution.checkpoint(
                OperationUpdate(
                    id,
                    parentId,
                    name,
                    OperationType.CALLBACK,
                    "Callback",
                    OperationAction.START,
                    callbackOptions = CallbackOptions(timeout?.toCheckpointSeconds(), heartbeatTimeout?.toCheckpointSeconds()),
                ),
            )
        val callbackId = op?.callbackDetails?.callbackId ?: error("Callback $id has no CallbackId")
        return DurableCallback(callbackId) {
            val current = execution.operations.getValue(id)
            when (current.status) {
                SUCCEEDED -> serdes.deserialize(current.callbackDetails?.result)
                FAILED, TIMED_OUT, CANCELLED, STOPPED -> throw CallbackException(current.callbackDetails?.error, current.status)
                else -> execution.suspendExecution()
            }
        }
    }

    /** Creates a callback, hands its id to [submitter] in a step, and waits for its result. */
    suspend fun <T> waitForCallback(
        name: String? = null,
        serdes: Serdes<T>,
        timeout: Duration? = null,
        heartbeatTimeout: Duration? = null,
        retryStrategy: RetryStrategy = RetryStrategy.Default,
        submitter: suspend StepScope.(callbackId: String) -> Unit,
    ): T =
        childContext(next(OperationType.CONTEXT, name), name, "WaitForCallback", serdes, { CallbackException(it, null) }) {
            val callback = createCallback(serdes = serdes, timeout = timeout, heartbeatTimeout = heartbeatTimeout)
            step(serdes = JsonSerdes(Unit.serializer()), retryStrategy = retryStrategy) { submitter(callback.callbackId) }
            callback.await()
        }

    /**
     * Runs [check] on the state until [waitStrategy] returns no delay, waiting between checks without running
     * the function. Each check gets the state the previous one returned, starting with [initialState].
     */
    suspend fun <S> waitForCondition(
        name: String? = null,
        initialState: S,
        serdes: Serdes<S>,
        waitStrategy: WaitStrategy<S>,
        check: suspend StepScope.(state: S) -> S,
    ): S {
        val (id, op) = next(OperationType.STEP, name)

        fun update(
            action: OperationAction,
            payload: String? = null,
            error: ErrorObject? = null,
            options: StepOptions? = null,
        ) = OperationUpdate(id, parentId, name, OperationType.STEP, "WaitForCondition", action, payload, error, stepOptions = options)

        when (op?.status) {
            SUCCEEDED -> {
                return serdes.deserialize(op.stepDetails?.result)
            }

            FAILED -> {
                throw StepException(op.stepDetails?.error)
            }

            PENDING -> {
                execution.suspendExecution()
            }

            else -> {}
        }
        val attempt = (op?.stepDetails?.attempt ?: 0) + 1
        // Earlier checks checkpoint their state as the step's result.
        val state = op?.stepDetails?.result.let { if (it == null) initialState else serdes.deserialize(it) }
        if (op?.status != STARTED) execution.checkpoint(update(OperationAction.START))
        val (next, delay) =
            try {
                val next = execution.userFunction(id, attempt, isReplayingChildren = false) { StepScope(attempt, logger).check(state) }
                next to waitStrategy.delayBeforeNextCheck(next, attempt)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Throwable) {
                val error = e.toErrorObject()
                execution.checkpoint(update(OperationAction.FAIL, error = error))
                throw StepException(error)
            }
        val payload = serdes.serialize(next)
        if (delay == null) {
            execution.checkpoint(update(OperationAction.SUCCEED, payload))
            return next
        }
        execution.checkpoint(update(OperationAction.RETRY, payload, options = StepOptions(delay.toCheckpointSeconds())))
        execution.suspendExecution()
    }

    /** Invokes another Lambda function and waits for its result. */
    suspend fun <I, O> invoke(
        functionName: String,
        input: I,
        inputSerdes: Serdes<I>,
        outputSerdes: Serdes<O>,
        name: String? = null,
        tenantId: String? = null,
    ): O {
        val (id, existing) = next(OperationType.CHAINED_INVOKE, name)
        val op =
            existing ?: execution.checkpoint(
                OperationUpdate(
                    id,
                    parentId,
                    name,
                    OperationType.CHAINED_INVOKE,
                    action = OperationAction.START,
                    payload = inputSerdes.serialize(input),
                    chainedInvokeOptions = ChainedInvokeOptions(functionName, tenantId),
                ),
            )
        return when (op?.status) {
            SUCCEEDED -> outputSerdes.deserialize(op.chainedInvokeDetails?.result)
            FAILED, TIMED_OUT, CANCELLED, STOPPED -> throw InvokeException(op.chainedInvokeDetails?.error, op.status)
            else -> execution.suspendExecution()
        }
    }

    /**
     * Runs [branches] concurrently, each in its own child context, until they complete or [completion] is met.
     * A branch that has to wait does not hold up the others; the batch waits once none of them can progress.
     */
    suspend fun <T> parallel(
        name: String? = null,
        branches: List<suspend DurableContext.() -> T>,
        serdes: Serdes<T>,
        maxConcurrency: Int? = null,
        completion: CompletionConfig = CompletionConfig(),
    ): BatchResult<T> = batch(name, "Parallel", "ParallelBranch", branches, serdes, maxConcurrency, completion)

    /** Runs [block] for each of [items] concurrently, each in its own child context, as [parallel] runs branches. */
    suspend fun <I, O> map(
        name: String? = null,
        items: List<I>,
        serdes: Serdes<O>,
        maxConcurrency: Int? = null,
        completion: CompletionConfig = CompletionConfig(),
        block: suspend DurableContext.(item: I, index: Int) -> O,
    ): BatchResult<O> {
        val iterations = items.mapIndexed<I, suspend DurableContext.() -> O> { i, item -> { block(item, i) } }
        return batch(name, "Map", "MapIteration", iterations, serdes, maxConcurrency, completion)
    }

    private suspend fun <T> batch(
        name: String?,
        subType: String,
        itemSubType: String,
        items: List<suspend DurableContext.() -> T>,
        serdes: Serdes<T>,
        maxConcurrency: Int?,
        completion: CompletionConfig,
    ): BatchResult<T> {
        require(maxConcurrency == null || maxConcurrency > 0) { "maxConcurrency must be positive" }
        val (id, op) = next(OperationType.CONTEXT, name)

        suspend fun checkpoint(
            action: OperationAction,
            payload: String? = null,
        ) = execution.checkpoint(OperationUpdate(id, parentId, name, OperationType.CONTEXT, subType, action, payload))

        val summary = if (op?.status == SUCCEEDED) durableJson.decodeFromString<BatchSummary>(op.contextDetails?.result!!) else null
        if (op == null) checkpoint(OperationAction.START)
        val context = DurableContext(execution, id)
        val slots = items.map { context.next(OperationType.CONTEXT, null) }

        suspend fun run(index: Int): BatchItem<T> =
            try {
                val result = context.childContext(slots[index], null, itemSubType, serdes, ::ChildContextException, items[index])
                BatchItem(index, BatchItemStatus.SUCCEEDED, result)
            } catch (e: ChildContextException) {
                BatchItem(index, BatchItemStatus.FAILED, error = e.error)
            }

        // Replay the items the batch completed with; their checkpoints hold the results.
        if (summary != null) {
            val all = summary.statuses.mapIndexed { i, status -> if (status == BatchItemStatus.STARTED) BatchItem(i, status) else run(i) }
            return BatchResult(all, summary.completionReason)
        }

        val done = arrayOfNulls<BatchItem<T>>(items.size)
        val reason =
            coroutineScope {
                val permits = Semaphore(maxConcurrency ?: items.size.coerceAtLeast(1))
                // null: the item has to wait for a later invocation.
                val finished = Channel<Pair<Int, BatchItem<T>?>>(Channel.UNLIMITED)
                items.indices.forEach { i ->
                    launch {
                        val item =
                            permits.withPermit {
                                val suspension = Suspension()
                                val running = async(suspension) { run(i) }
                                select {
                                    running.onAwait { it }
                                    suspension.signal.onAwait {
                                        running.cancel()
                                        null
                                    }
                                }
                            }
                        finished.send(i to item)
                    }
                }
                var reason = completion.reason(0, 0, items.size)
                var received = 0
                while (reason == null && received < items.size) {
                    val (i, item) = finished.receive()
                    received++
                    done[i] = item
                    reason =
                        completion.reason(
                            done.count { it?.status == BatchItemStatus.SUCCEEDED },
                            done.count { it?.status == BatchItemStatus.FAILED },
                            items.size,
                        )
                }
                coroutineContext.cancelChildren()
                reason
            } ?: execution.suspendExecution()
        val all = done.mapIndexed { i, item -> item ?: BatchItem(i, BatchItemStatus.STARTED) }
        checkpoint(OperationAction.SUCCEED, durableJson.encodeToString(BatchSummary(all.map { it.status }, reason)))
        return BatchResult(all, reason)
    }

    private suspend fun <T> childContext(
        slot: Pair<String, Operation?>,
        name: String?,
        subType: String,
        serdes: Serdes<T>,
        exception: (ErrorObject?) -> Exception,
        block: suspend DurableContext.() -> T,
    ): T {
        val (id, op) = slot

        suspend fun checkpoint(
            action: OperationAction,
            payload: String? = null,
            error: ErrorObject? = null,
            options: ContextOptions? = null,
        ) = execution.checkpoint(OperationUpdate(id, parentId, name, OperationType.CONTEXT, subType, action, payload, error, options))

        // A result too large to checkpoint is rebuilt by running the child again over its checkpointed operations.
        val rebuild = op?.status == SUCCEEDED && op.contextDetails?.replayChildren == true
        when {
            op?.status == SUCCEEDED && !rebuild -> return serdes.deserialize(op.contextDetails?.result)
            op?.status == FAILED -> throw exception(op.contextDetails?.error)
            op == null -> checkpoint(OperationAction.START)
        }
        val result =
            try {
                execution.userFunction(id, attempt = null, isReplayingChildren = op != null) { DurableContext(execution, id).block() }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Throwable) {
                val error = e.toErrorObject()
                if (!rebuild) checkpoint(OperationAction.FAIL, error = error)
                throw exception(error)
            }
        if (rebuild) return result
        val payload = serdes.serialize(result)
        if ((payload?.encodeToByteArray()?.size ?: 0) > MAX_CONTEXT_RESULT_BYTES) {
            checkpoint(OperationAction.SUCCEED, options = ContextOptions(replayChildren = true))
        } else {
            checkpoint(OperationAction.SUCCEED, payload = payload)
        }
        return result
    }

    /** The next operation's id, and its checkpoint from an earlier invocation if there is one. */
    private suspend fun next(
        type: OperationType,
        name: String?,
    ): Pair<String, Operation?> {
        val id = operationId(parentId, ++counter)
        val op = execution.operations[id]
        if (op != null && (op.type != type || op.name != name)) {
            execution.fail(
                NonDeterministicExecutionException(
                    "Non-deterministic execution at operation $id: " +
                        "checkpointed operation is ${op.type} ${op.name.quoted()}, current operation is $type ${name.quoted()}",
                ),
            )
        }
        if (op == null || !op.status.isTerminal) execution.replaying = false
        return id to op
    }

    private companion object {
        const val MAX_CONTEXT_RESULT_BYTES = 256 * 1024
    }
}

class StepScope internal constructor(
    /** 1 for the first attempt. */
    val attempt: Int,
    val logger: DurableLogger,
)

enum class StepSemantics {
    /** An attempt interrupted before its result was checkpointed runs again. */
    AT_LEAST_ONCE_PER_RETRY,

    /** An attempt interrupted before its result was checkpointed fails with [StepInterruptedException]. */
    AT_MOST_ONCE_PER_RETRY,
}

class DurableCallback<T> internal constructor(
    /** The id an external system passes to `SendDurableExecutionCallbackSuccess`/`Failure`/`Heartbeat`. */
    val callbackId: String,
    private val result: suspend () -> T,
) {
    /** The callback's result; suspends the execution until the external system completes it. */
    suspend fun await(): T = result()
}

class DurableLogger internal constructor(
    private val suppressed: () -> Boolean,
) {
    fun info(message: String) = log("INFO", message)

    fun warn(message: String) = log("WARN", message)

    fun error(message: String) = log("ERROR", message)

    private fun log(
        level: String,
        message: String,
    ) {
        if (!suppressed()) println("[$level] $message")
    }
}

@OptIn(ExperimentalStdlibApi::class)
private fun operationId(
    parentId: String?,
    position: Int,
) = SHA256().digest((if (parentId == null) "$position" else "$parentId-$position").encodeToByteArray()).toHexString().take(32)

private fun String?.quoted() = if (this == null) "(unnamed)" else "\"$this\""

/** The API takes whole seconds, at least 1. */
private fun Duration.toCheckpointSeconds() = ceil(inWholeMilliseconds / 1000.0).toInt().coerceAtLeast(1)
