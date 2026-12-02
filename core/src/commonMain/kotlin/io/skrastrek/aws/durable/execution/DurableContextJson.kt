package io.skrastrek.aws.durable.execution

import kotlin.time.Duration

// Overloads that serialize with kotlinx.serialization and [durableJson].

suspend inline fun <reified T> DurableContext.step(
    name: String? = null,
    retryStrategy: RetryStrategy = RetryStrategy.Default,
    semantics: StepSemantics = StepSemantics.AT_LEAST_ONCE_PER_RETRY,
    noinline block: suspend StepScope.() -> T,
): T = step(name, jsonSerdes(), retryStrategy, semantics, block)

suspend inline fun <reified T> DurableContext.runInChildContext(
    name: String? = null,
    noinline block: suspend DurableContext.() -> T,
): T = runInChildContext(name, jsonSerdes(), block)

suspend inline fun <reified T> DurableContext.createCallback(
    name: String? = null,
    timeout: Duration? = null,
    heartbeatTimeout: Duration? = null,
): DurableCallback<T> = createCallback(name, jsonSerdes(), timeout, heartbeatTimeout)

suspend inline fun <reified T> DurableContext.waitForCallback(
    name: String? = null,
    timeout: Duration? = null,
    heartbeatTimeout: Duration? = null,
    retryStrategy: RetryStrategy = RetryStrategy.Default,
    noinline submitter: suspend StepScope.(callbackId: String) -> Unit,
): T = waitForCallback(name, jsonSerdes(), timeout, heartbeatTimeout, retryStrategy, submitter)

suspend inline fun <reified I, reified O> DurableContext.invoke(
    functionName: String,
    input: I,
    name: String? = null,
    tenantId: String? = null,
): O = invoke(functionName, input, jsonSerdes(), jsonSerdes(), name, tenantId)

suspend inline fun <reified T> DurableContext.parallel(
    name: String? = null,
    branches: List<suspend DurableContext.() -> T>,
    maxConcurrency: Int? = null,
    completion: CompletionConfig = CompletionConfig(),
    noinline branchName: ((index: Int) -> String?)? = null,
): BatchResult<T> = parallel(name, branches, jsonSerdes(), maxConcurrency, completion, branchName)

suspend inline fun <I, reified O> DurableContext.map(
    name: String? = null,
    items: List<I>,
    maxConcurrency: Int? = null,
    completion: CompletionConfig = CompletionConfig(),
    noinline itemName: ((item: I, index: Int) -> String?)? = null,
    noinline block: suspend DurableContext.(item: I, index: Int) -> O,
): BatchResult<O> = map(name, items, jsonSerdes(), maxConcurrency, completion, itemName, block)

suspend inline fun <reified S> DurableContext.waitForCondition(
    name: String? = null,
    initialState: S,
    waitStrategy: WaitStrategy<S>,
    noinline check: suspend StepScope.(state: S) -> S,
): S = waitForCondition(name, initialState, jsonSerdes(), waitStrategy, check)
