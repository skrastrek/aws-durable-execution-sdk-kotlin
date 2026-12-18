package io.skrastrek.aws.durable.execution

import io.skrastrek.aws.durable.execution.OperationAction.FAIL
import io.skrastrek.aws.durable.execution.OperationAction.RETRY
import io.skrastrek.aws.durable.execution.OperationAction.START
import io.skrastrek.aws.durable.execution.OperationAction.SUCCEED
import io.skrastrek.aws.durable.execution.OperationStatus.FAILED
import io.skrastrek.aws.durable.execution.OperationStatus.PENDING
import io.skrastrek.aws.durable.execution.OperationStatus.STARTED
import io.skrastrek.aws.durable.execution.OperationStatus.SUCCEEDED
import kotlinx.coroutines.async
import kotlinx.coroutines.cancelChildren
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.selects.select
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

    /** The Lambda request id of the current invocation, when the runtime passed one. */
    val requestId: String? get() = execution.requestId

    /** Drops records while replaying, unless the execution runs with `logDuringReplay`. */
    val logger = DurableLogger(execution, operationId = parentId, operationName = null, attempt = null)

    /** Runs [block] once and checkpoints its result, retrying failures as [retryStrategy] decides. */
    suspend fun <T> step(
        name: String,
        serdes: Serdes<T>,
        retryStrategy: RetryStrategy = RetryStrategy.Default,
        semantics: StepSemantics = StepSemantics.AT_LEAST_ONCE_PER_RETRY,
        block: suspend StepScope.() -> T,
    ): T {
        val slot = next(OperationType.STEP, name, OperationSubType.STEP)
        slot.op?.takeIf { it.status == SUCCEEDED }?.let { return serdes.deserialize(it.stepDetails?.result) }
        val attempt = slot.stepAttempt()
        val outcome =
            if (slot.op?.status == STARTED && semantics == StepSemantics.AT_MOST_ONCE_PER_RETRY) {
                Result.failure(StepInterruptedException("Step ${slot.id} was interrupted before its result was checkpointed"))
            } else {
                // A STARTED step was interrupted: run it again without a second START.
                if (slot.op?.status != STARTED) slot.checkpoint(START)
                catching { userStep(slot, attempt, block) }
            }
        val result =
            outcome.getOrElse { failure ->
                val error = failure.toErrorObject()
                val delay = retryStrategy.delayBeforeNextAttempt(failure, attempt)
                if (delay != null) slot.retry(delay, error = error)
                slot.checkpoint(FAIL, error = error)
                throw StepException(error)
            }
        slot.checkpoint(SUCCEED, serdes.serialize(result))
        return result
    }

    /** Suspends the execution for [duration], without running or billing the function meanwhile. */
    suspend fun wait(
        name: String,
        duration: Duration,
    ) {
        val slot = next(OperationType.WAIT, name, OperationSubType.WAIT)
        if (slot.op?.status == SUCCEEDED) return
        if (slot.op == null) slot.checkpoint(START) { copy(waitOptions = WaitOptions(duration.toCheckpointSeconds())) }
        execution.suspendExecution()
    }

    /** Runs [block] with its own operations, checkpointing only its result once it completes. */
    suspend fun <T> runInChildContext(
        name: String,
        serdes: Serdes<T>,
        block: suspend DurableContext.() -> T,
    ): T = childContext(next(OperationType.CONTEXT, name, OperationSubType.RUN_IN_CHILD_CONTEXT), serdes, ::ChildContextException, block)

    /** Creates a callback an external system completes through `SendDurableExecutionCallbackSuccess`/`Failure`. */
    suspend fun <T> createCallback(
        name: String,
        serdes: Serdes<T>,
        timeout: Duration? = null,
        heartbeatTimeout: Duration? = null,
    ): DurableCallback<T> {
        val slot = next(OperationType.CALLBACK, name, OperationSubType.CALLBACK)
        val op =
            slot.op ?: slot.checkpoint(START) {
                copy(callbackOptions = CallbackOptions(timeout?.toCheckpointSeconds(), heartbeatTimeout?.toCheckpointSeconds()))
            }
        val callbackId = op?.callbackDetails?.callbackId ?: error("Callback ${slot.id} has no CallbackId")
        return DurableCallback(callbackId) {
            val current = execution.operations.getValue(slot.id)
            when {
                current.status == SUCCEEDED -> serdes.deserialize(current.callbackDetails?.result)
                current.status.isTerminal -> throw CallbackException(current.callbackDetails?.error, current.status)
                else -> execution.suspendExecution()
            }
        }
    }

    /**
     * Creates a callback, hands its id to [submitter] in a step, and waits for its result. The callback and the
     * step are named `callback` and `submitter` within the child context [name] names.
     */
    suspend fun <T> waitForCallback(
        name: String,
        serdes: Serdes<T>,
        timeout: Duration? = null,
        heartbeatTimeout: Duration? = null,
        retryStrategy: RetryStrategy = RetryStrategy.Default,
        submitter: suspend StepScope.(callbackId: String) -> Unit,
    ): T =
        childContext(next(OperationType.CONTEXT, name, OperationSubType.WAIT_FOR_CALLBACK), serdes, { CallbackException(it, null) }) {
            val callback = createCallback("callback", serdes, timeout, heartbeatTimeout)
            step("submitter", JsonSerdes(Unit.serializer()), retryStrategy) { submitter(callback.callbackId) }
            callback.await()
        }

    /**
     * Runs [check] on the state until [waitStrategy] returns no delay, waiting between checks without running
     * the function. Each check gets the state the previous one returned, starting with [initialState].
     */
    suspend fun <S> waitForCondition(
        name: String,
        initialState: S,
        serdes: Serdes<S>,
        waitStrategy: WaitStrategy<S>,
        check: suspend StepScope.(state: S) -> S,
    ): S {
        val slot = next(OperationType.STEP, name, OperationSubType.WAIT_FOR_CONDITION)
        slot.op?.takeIf { it.status == SUCCEEDED }?.let { return serdes.deserialize(it.stepDetails?.result) }
        val attempt = slot.stepAttempt()
        // Earlier checks checkpoint their state as the step's result.
        val state = slot.op?.stepDetails?.result.let { if (it == null) initialState else serdes.deserialize(it) }
        if (slot.op?.status != STARTED) slot.checkpoint(START)
        val (next, delay) =
            catching {
                val next = userStep(slot, attempt) { check(state) }
                next to waitStrategy.delayBeforeNextCheck(next, attempt)
            }.getOrElse {
                val error = it.toErrorObject()
                slot.checkpoint(FAIL, error = error)
                throw StepException(error)
            }
        val payload = serdes.serialize(next)
        if (delay == null) {
            slot.checkpoint(SUCCEED, payload)
            return next
        }
        slot.retry(delay, payload)
    }

    /** Invokes another Lambda function and waits for its result. */
    suspend fun <I, O> invoke(
        name: String,
        functionName: String,
        input: I,
        inputSerdes: Serdes<I>,
        outputSerdes: Serdes<O>,
        tenantId: String? = null,
    ): O {
        val slot = next(OperationType.CHAINED_INVOKE, name, subType = null)
        val op =
            slot.op ?: slot.checkpoint(START, inputSerdes.serialize(input)) {
                copy(chainedInvokeOptions = ChainedInvokeOptions(functionName, tenantId))
            }
        return when {
            op == null || !op.status.isTerminal -> execution.suspendExecution()
            op.status == SUCCEEDED -> outputSerdes.deserialize(op.chainedInvokeDetails?.result)
            else -> throw InvokeException(op.chainedInvokeDetails?.error, op.status)
        }
    }

    /**
     * Runs [branches] concurrently, each in its own child context, until they complete or [completion] is met.
     * A branch that has to wait does not hold up the others; the batch waits once none of them can progress.
     *
     * [maxConcurrency] limits how many branches are in flight: started and not yet completed, across invocations. A
     * branch that has to wait keeps its slot until it completes, so with `maxConcurrency = 5`, 500 branches that each
     * start a chained invoke or callback start five, and the next one only when one of the five completes. Branches
     * start in index order. A branch that never starts before [completion] is met is `SKIPPED`.
     *
     * [branchName] names each branch's child context, `branch-<index>` unless it is given.
     */
    suspend fun <T> parallel(
        name: String,
        branches: List<suspend DurableContext.() -> T>,
        serdes: Serdes<T>,
        maxConcurrency: Int? = null,
        completion: CompletionConfig = CompletionConfig(),
        branchName: (index: Int) -> String = { "branch-$it" },
    ): BatchResult<T> =
        batch(name, OperationSubType.PARALLEL, OperationSubType.PARALLEL_BRANCH, branches, branchName, serdes, maxConcurrency, completion)

    /**
     * Runs [block] for each of [items] concurrently, each in its own child context, as [parallel] runs branches.
     * [itemName] names each item's child context, `item-<index>` unless it is given.
     */
    suspend fun <I, O> map(
        name: String,
        items: List<I>,
        serdes: Serdes<O>,
        maxConcurrency: Int? = null,
        completion: CompletionConfig = CompletionConfig(),
        itemName: (item: I, index: Int) -> String = { _, index -> "item-$index" },
        block: suspend DurableContext.(item: I, index: Int) -> O,
    ): BatchResult<O> {
        val iterations = items.mapIndexed<I, suspend DurableContext.() -> O> { i, item -> { block(item, i) } }
        return batch(name, OperationSubType.MAP, OperationSubType.MAP_ITERATION, iterations, { i ->
            itemName(items[i], i)
        }, serdes, maxConcurrency, completion)
    }

    private suspend fun <T> batch(
        name: String,
        subType: OperationSubType,
        itemSubType: OperationSubType,
        items: List<suspend DurableContext.() -> T>,
        itemName: (index: Int) -> String,
        serdes: Serdes<T>,
        maxConcurrency: Int?,
        completion: CompletionConfig,
    ): BatchResult<T> {
        require(maxConcurrency == null || maxConcurrency > 0) { "maxConcurrency must be positive" }
        val slot = next(OperationType.CONTEXT, name, subType)
        val op = slot.op
        val summary = if (op?.status == SUCCEEDED) durableJson.decodeFromString<BatchSummary>(op.contextDetails?.result!!) else null
        if (op == null) slot.checkpoint(START)
        val context = DurableContext(execution, slot.id)
        val slots = items.indices.map { context.next(OperationType.CONTEXT, itemName(it), itemSubType) }

        suspend fun run(index: Int): BatchItem<T> =
            try {
                val result = context.childContext(slots[index], serdes, ::ChildContextException, items[index])
                BatchItem(index, BatchItemStatus.SUCCEEDED, result)
            } catch (e: ChildContextException) {
                BatchItem(index, BatchItemStatus.FAILED, error = e.error)
            }

        // Replay the items the batch completed with; their checkpoints hold the results.
        if (summary != null) {
            if (summary.statuses.size != items.size) {
                nonDeterministic(slot.id, "the batch completed with ${summary.statuses.size} items, the handler now has ${items.size}")
            }
            val all =
                summary.statuses.mapIndexed { i, status ->
                    when (status) {
                        BatchItemStatus.SKIPPED -> {
                            BatchItem(i, status)
                        }

                        BatchItemStatus.STARTED -> {
                            // Cut off when the batch completed: never run again.
                            execution.skipChildren(slots[i].id)
                            BatchItem(i, status)
                        }

                        else -> {
                            run(i)
                        }
                    }
                }
            return BatchResult(all, summary.completionReason)
        }

        val done = arrayOfNulls<BatchItem<T>>(items.size)
        // An item is in flight from its START checkpoint to its completion, so its slot outlives an invocation.
        val started = BooleanArray(items.size) { slots[it].op != null }
        val reason =
            coroutineScope {
                val limit = maxConcurrency ?: items.size.coerceAtLeast(1)
                // null: the item has to wait for a later invocation, and keeps its slot.
                val events = Channel<Pair<Int, BatchItem<T>?>>(Channel.UNLIMITED)
                var inFlight = 0
                var unreported = 0

                fun launchItem(i: Int) {
                    inFlight++
                    unreported++
                    launch {
                        val suspension = Suspension()
                        val running = async(suspension) { run(i) }
                        val item =
                            select {
                                running.onAwait { it }
                                suspension.signal.onAwait {
                                    running.cancel()
                                    null
                                }
                            }
                        events.send(i to item)
                    }
                }

                var next = 0

                fun startMore() {
                    while (inFlight < limit) {
                        while (next < items.size && started[next]) next++
                        if (next == items.size) return
                        started[next] = true
                        launchItem(next)
                    }
                }

                items.indices.filter { started[it] }.forEach(::launchItem)
                var reason = completion.reason(0, 0, items.size)
                if (reason == null) startMore()
                while (reason == null && unreported > 0) {
                    val (i, item) = events.receive()
                    unreported--
                    if (item == null) continue
                    done[i] = item
                    inFlight--
                    reason =
                        completion.reason(
                            done.count { it?.status == BatchItemStatus.SUCCEEDED },
                            done.count { it?.status == BatchItemStatus.FAILED },
                            items.size,
                        )
                    if (reason == null) startMore()
                }
                coroutineContext.cancelChildren()
                reason
            } ?: execution.suspendExecution()
        val all =
            items.indices.map { i ->
                done[i] ?: BatchItem(i, if (started[i]) BatchItemStatus.STARTED else BatchItemStatus.SKIPPED)
            }
        // The summary holds statuses only: a replay rebuilds each result from its item's context, which Lambda leaves out
        // of a completed context's state unless asked to replay its children.
        slot.checkpoint(SUCCEED, durableJson.encodeToString(BatchSummary(all.map { it.status }, reason))) {
            copy(contextOptions = ContextOptions(replayChildren = true))
        }
        return BatchResult(all, reason)
    }

    private suspend fun <T> childContext(
        slot: Slot,
        serdes: Serdes<T>,
        exception: (ErrorObject?) -> Exception,
        block: suspend DurableContext.() -> T,
    ): T {
        val op = slot.op
        // A result too large to checkpoint is rebuilt by running the child again over its checkpointed operations.
        val rebuild = op?.status == SUCCEEDED && op.contextDetails?.replayChildren == true
        when {
            op?.status == SUCCEEDED && !rebuild -> {
                execution.skipChildren(slot.id)
                return serdes.deserialize(op.contextDetails?.result)
            }

            op?.status == FAILED -> {
                execution.skipChildren(slot.id)
                throw exception(op.contextDetails?.error)
            }

            op == null -> {
                slot.checkpoint(START)
            }
        }
        val result =
            catching {
                execution.userFunction(slot.id, attempt = null, isReplayingChildren = op != null) {
                    DurableContext(execution, slot.id).block()
                }
            }.getOrElse {
                val error = it.toErrorObject()
                if (!rebuild) slot.checkpoint(FAIL, error = error)
                throw exception(error)
            }
        if (rebuild) return result
        val payload = serdes.serialize(result)
        if ((payload?.encodeToByteArray()?.size ?: 0) > MAX_CONTEXT_RESULT_BYTES) {
            slot.checkpoint(SUCCEED) { copy(contextOptions = ContextOptions(replayChildren = true)) }
        } else {
            slot.checkpoint(SUCCEED, payload)
        }
        return result
    }

    /** Runs one attempt of a step's [block]. */
    private suspend fun <T> userStep(
        slot: Slot,
        attempt: Int,
        block: suspend StepScope.() -> T,
    ): T =
        execution.userFunction(slot.id, attempt, isReplayingChildren = false) {
            StepScope(attempt, DurableLogger(execution, slot.id, slot.name, attempt)).block()
        }

    /** The next operation, with its checkpoint from an earlier invocation if there is one. */
    private suspend fun next(
        type: OperationType,
        name: String,
        subType: OperationSubType?,
    ): Slot {
        // A handler that caught its own cancellation must not start, or checkpoint, another operation.
        currentCoroutineContext().ensureActive()
        // OperationUpdate.Name's limit: the service would reject any other name at the checkpoint, away from the call.
        require(name.length in 1..MAX_OPERATION_NAME_LENGTH && name.all { it in ' '..'~' }) {
            "Operation name ${name.quoted()} must be 1 to $MAX_OPERATION_NAME_LENGTH printable ASCII characters"
        }
        val id = operationId(parentId, ++counter)
        val op = execution.operations[id]
        if (op != null && (op.type != type || op.name != name)) {
            nonDeterministic(id, "checkpointed operation is ${op.type} ${op.name.quoted()}, current operation is $type ${name.quoted()}")
        }
        if (op == null || !op.status.isTerminal) execution.replaying = false
        execution.reach(id)
        return Slot(id, op, name, type, subType)
    }

    private suspend fun nonDeterministic(
        id: String,
        detail: String,
    ): Nothing = execution.fail(NonDeterministicExecutionException("Non-deterministic execution at operation $id: $detail"))

    /** One operation of this context, and its checkpoint from an earlier invocation if there is one. */
    private inner class Slot(
        val id: String,
        val op: Operation?,
        val name: String,
        val type: OperationType,
        val subType: OperationSubType?,
    ) {
        /** Checkpoints [action] on this operation; [options] adds the action's type-specific options. */
        suspend fun checkpoint(
            action: OperationAction,
            payload: String? = null,
            error: ErrorObject? = null,
            options: OperationUpdate.() -> OperationUpdate = { this },
        ) = execution.checkpoint(OperationUpdate(id, parentId, name, type, subType?.wire, action, payload, error).options())

        /** Checkpoints a step retry after [delay] and suspends the execution until it is due. */
        suspend fun retry(
            delay: Duration,
            payload: String? = null,
            error: ErrorObject? = null,
        ): Nothing {
            checkpoint(RETRY, payload, error) { copy(stepOptions = StepOptions(delay.toCheckpointSeconds())) }
            execution.suspendExecution()
        }

        /**
         * The step attempt to run next, for a step that has not succeeded. A step an earlier invocation failed
         * throws its error; one waiting for its retry delay suspends the execution.
         *
         * Not `suspend inline` with a returning lambda: Kotlin/Native code generation crashes on that (Kotlin 2.4.21).
         */
        suspend fun stepAttempt(): Int {
            when (op?.status) {
                FAILED -> {
                    throw StepException(op.stepDetails?.error)
                }

                PENDING -> {
                    execution.suspendExecution()
                }

                // STARTED: interrupted; READY: the retry delay has passed.
                else -> {}
            }
            return (op?.stepDetails?.attempt ?: 0) + 1
        }
    }

    private companion object {
        const val MAX_CONTEXT_RESULT_BYTES = 256 * 1024
        const val MAX_OPERATION_NAME_LENGTH = 256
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

@OptIn(ExperimentalStdlibApi::class)
private fun operationId(
    parentId: String?,
    position: Int,
) = SHA256().digest((if (parentId == null) "$position" else "$parentId-$position").encodeToByteArray()).toHexString().take(32)

private fun String?.quoted() = if (this == null) "(unnamed)" else "\"$this\""

/** The API takes whole seconds, at least 1. */
private fun Duration.toCheckpointSeconds() = ceil(inWholeMilliseconds / 1000.0).toInt().coerceAtLeast(1)
