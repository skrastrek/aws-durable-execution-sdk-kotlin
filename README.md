# aws-durable-execution-sdk-kotlin
Kotlin Multiplatform SDK for [AWS Lambda durable functions](https://docs.aws.amazon.com/lambda/latest/dg/durable-functions.html). Targets: `jvm`, `linuxX64`, `linuxArm64`.

A durable function checkpoints each operation through the Lambda durable execution API. When the function is invoked again (after a wait, a retry delay or a callback), the SDK replays the checkpointed results instead of running the operations again.

```kotlin
suspend fun handle(order: Order, context: DurableContext): Receipt {
    val payment = context.step("charge") { payments.charge(order) }
    context.wait("cooling-off", 1.hours)
    val approval = context.waitForCallback<Approval>("approval", timeout = 1.days) { callbackId ->
        approvals.request(order, callbackId)
    }
    return context.step("ship") { shipping.ship(order, payment, approval) }
}
```

## Operations

| Operation | |
|---|---|
| `step` | Runs a block once and checkpoints its result. Failures are retried as the `RetryStrategy` decides (default: 6 attempts, exponential backoff from 5s to 60s, full jitter). `StepSemantics.AT_MOST_ONCE_PER_RETRY` fails an attempt interrupted before its result was checkpointed instead of running it again. |
| `wait` | Suspends the execution for a duration. |
| `runInChildContext` | Runs a block with its own operations. Results over 256 KB are rebuilt on replay instead of checkpointed. |
| `createCallback` / `DurableCallback.await` | Creates a callback an external system completes with `SendDurableExecutionCallbackSuccess`/`Failure`. |
| `waitForCallback` | Creates a callback, hands its id to a submitter in a step, and waits for the result. |
| `invoke` | Invokes another Lambda function and waits for its result. |
| `parallel` | Runs branches concurrently, each in its own child context, and returns a `BatchResult` with each branch's result or error. `maxConcurrency` limits how many are in flight, started and not yet completed, across invocations: a branch that waits keeps its slot until it completes, and branches start in index order. `CompletionConfig` stops the batch early after enough successes or too many failures; a branch that had not started by then is left out of the result. A waiting branch does not hold up the others while slots are free. `branchName` names each branch's child context, `branch-<index>` unless given. |
| `map` | Runs a block for each item of a list, the way `parallel` runs branches. `itemName` names each item's child context, `item-<index>` unless given. |
| `waitForCondition` | Runs a check on a state until a `WaitStrategy` returns no delay, waiting between checks without running the function. |

Each operation takes a `Serdes` for its result; the overloads without one use kotlinx.serialization (`jsonSerdes<T>()`).

Operations must start in the same order on every invocation, and code that is not deterministic (time, randomness, I/O) belongs in a `step`. Starting a different operation at a position that already has a checkpoint fails the execution with `NonDeterministicExecutionException`.

A failure is checkpointed as an `ErrorObject` with the exception's simple class name, message and stack trace. A failed operation throws a `DurableOperationException` (`StepException`, `ChildContextException`, `CallbackException`, `InvokeException`) whose `error` is the error its checkpoint recorded; rethrown, it keeps that error rather than being recorded as itself. A `CancellationException` from your own code, such as a `withTimeout` inside a step, is an ordinary failure; once the execution has to wait, the SDK cancels the handler, and no operation starts after that, even if the handler catches the cancellation.

`context.logger`, and `logger` inside a step, log through [kotlin-logging](https://github.com/oshai/kotlin-logging) under the logger name `DURABLE_LOGGER_NAME`, so your logging setup decides the format: SLF4J on the JVM, `KotlinLoggingConfiguration.direct` on Kotlin/Native. Each event carries `executionArn`, `requestId` and, inside a step, `operationId`, `operationName` and `attempt` as its payload. Events are dropped while replaying, unless the execution runs with `logDuringReplay = true`. Replay ends once the handler has reached every operation checkpointed in earlier invocations, or a new one; `context.isReplaying` says which.

```kotlin
context.step("charge") {
    logger.info { "charging attempt $attempt" }              // built only when logged
    logger.warn(e) { "card declined" }
    logger.at(Level.INFO) { message = "charged"; payload = mapOf("orderId" to order.id) }
}
val log = context.logger.named("Checkout")                   // its own name, to set its level apart
```

Levels are `trace` to `error`, each taking a `String` or a lambda; `AWS_LAMBDA_LOG_LEVEL` filters them as it does any line. A payload of your own keeps its keys, except that the execution's fields win over one of the same name.

Every AWS durable SDK tags its lines with `executionArn`, the field that ties a line to its execution, as in the Lambda console's execution logs. `runDurableExecution` puts the same fields into aws-lambda-kotlin's `LambdaLogContext`, so lines from your own loggers and from libraries carry them too: `executionArn` and `requestId` for the whole invocation, and `operationId`, `operationName` and `attempt` inside a step, a `waitForCondition` check or a child context, each `parallel` branch its own. Only `DurableLogger` drops lines while replaying; log elsewhere inside a `step`, which runs once.

A user function's fields travel with its coroutine and are reinstalled each time it resumes, so a field you add inside one with the blocking `withLambdaLogContext(…) { }` is gone after the next suspension; use the suspending `withLambdaLogContext(context, …)` there. On Kotlin/Native that wraps the dispatcher, so inside a user function `delay` runs in real time even under `runTest`.

`context.requestId` is the Lambda request id of the current invocation.

## Running

`runDurableExecution` handles one invocation: it takes the event Lambda sends and returns the response Lambda expects. Call it from a single-threaded context such as `runBlocking`, since `parallel` and `map` branches share the execution's state without locks; `DurableHandler` does.

```kotlin
val output: DurableExecutionInvocationOutput =
    runDurableExecution(event, LambdaDurableExecutionClient.fromEnvironment(), jsonSerdes<Order>(), jsonSerdes<Receipt>(), handler = ::handle)
```

A result or error too large for Lambda's 6 MB response is checkpointed on the execution instead, and the response carries none.

A failed call to the durable execution API is classified as the AWS SDKs do: throttling (429), a stale checkpoint token, 5xx and unknown errors are thrown, so Lambda retries the invocation; any other 4xx, or a KMS error, fails the execution with the service's error code, since a retry would fail the same way. A step result over the service's 1 MB limit per operation payload is such an error.

Every operation takes a name, its first parameter, so the execution history and log events show what each operation is. A name is 1 to 256 printable ASCII characters, the service's limit; any other name fails the call that gives it with an `IllegalArgumentException`, rather than the checkpoint. Names need not be unique: an operation is identified by its position, and its type and name are checked against its checkpoint on replay. The operations the SDK starts itself are named too: `callback` and `submitter` inside `waitForCallback`.

`LambdaDurableExecutionClient.fromEnvironment()` calls the Lambda API through the [AWS SDK for Kotlin](https://github.com/awslabs/aws-sdk-kotlin) in the function's region, with the default credential chain. Set `AWS_ENDPOINT_URL_LAMBDA` to use another endpoint, or pass your own `LambdaClient` to `LambdaDurableExecutionClient`. On Kotlin/Native it uses the same HTTP and TLS stack as the function's other AWS SDK clients, so the two link into one binary. The function's role needs `lambda:CheckpointDurableExecution` and `lambda:GetDurableExecutionState`.

### `DurableHandler`

`io.skrastrek:aws-durable-execution-sdk-kotlin-handler` runs a durable function as an [aws-lambda-kotlin](https://github.com/skrastrek/aws-lambda-kotlin) handler, on the JVM and Kotlin/Native runtimes. It calls `runDurableExecution` with the invocation's request id.

```kotlin
object Greeter : DurableHandler<String, String> {
    override val inputSerdes = jsonSerdes<String>()
    override val outputSerdes = jsonSerdes<String>()

    override suspend fun handle(input: String, context: DurableContext): String =
        context.step("greet") { "Hello, $input!" }
}
```

Override `durableExecutionClient`, `logDuringReplay` or `plugins` to change what `runDurableExecution` gets; each defaults as it does there, the client to `LambdaDurableExecutionClient.fromEnvironment()`.

## Testing

`io.skrastrek:aws-durable-execution-sdk-kotlin-testing` runs a durable function in memory on every target. `LocalDurableTestRunner.runUntilComplete` applies checkpoints and invokes the handler again until it completes. Waits and retry delays take their real duration through `delay`, in the order they are due. Run it under `runTest` and virtual time skips them, so a test can assert on `currentTime`. Chained invokes return what `stubInvoke` returns.

```kotlin
val runner = LocalDurableTestRunner(jsonSerdes<Order>(), jsonSerdes<Receipt>(), handler = ::handle)
runner.stubInvoke("shipping", jsonSerdes<Order>(), jsonSerdes<Shipment>()) { Shipment(it.id) }

val result = runner.runUntilComplete(order)
assertEquals(InvocationStatus.SUCCEEDED, result.status)
assertEquals("\"charged\"", result.operation("charge").result)
```

`result.operations` lists every checkpointed operation, nested ones included, with its name, type, `result` and `error`. A callback leaves the execution `PENDING`: complete it with `runner.service.completeCallback(callbackId, OperationStatus.SUCCEEDED, payload)` and call `runner.resume()`.

## Plugins

A `DurableExecutionPlugin` observes an execution, for tracing, metrics or logging. Pass plugins to `runDurableExecution(..., plugins = listOf(...))`. Hooks cover invocations (`onInvocationStart`/`End`), operations (`onOperationStart`/`End`, `onOperationChange` after each checkpoint) and user functions (`onUserFunctionStart`/`End` around step attempts, `waitForCondition` checks and child context blocks). Every hook is optional, and exceptions they throw are ignored.
