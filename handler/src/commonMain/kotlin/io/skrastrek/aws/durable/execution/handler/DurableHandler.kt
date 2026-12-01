package io.skrastrek.aws.durable.execution.handler

import io.skrastrek.aws.durable.execution.DurableContext
import io.skrastrek.aws.durable.execution.DurableExecutionClient
import io.skrastrek.aws.durable.execution.DurableExecutionInvocationInput
import io.skrastrek.aws.durable.execution.DurableExecutionInvocationOutput
import io.skrastrek.aws.durable.execution.DurableExecutionPlugin
import io.skrastrek.aws.durable.execution.DurableLogSink
import io.skrastrek.aws.durable.execution.LambdaDurableExecutionClient
import io.skrastrek.aws.durable.execution.Serdes
import io.skrastrek.aws.durable.execution.runDurableExecution
import io.skrastrek.aws.lambda.kotlin.core.Context
import io.skrastrek.aws.lambda.kotlin.coroutines.SuspendingRequestHandler

/**
 * A durable function, run by [aws-lambda-kotlin](https://github.com/skrastrek/aws-lambda-kotlin) on the JVM and
 * Kotlin/Native runtimes.
 *
 * ```
 * object Greeter : DurableHandler<String, String> {
 *     override val inputSerdes = jsonSerdes<String>()
 *     override val outputSerdes = jsonSerdes<String>()
 *
 *     override suspend fun handle(input: String, context: DurableContext): String =
 *         context.step("greet") { "Hello, $input!" }
 * }
 * ```
 */
interface DurableHandler<I, O> : SuspendingRequestHandler<DurableExecutionInvocationInput, DurableExecutionInvocationOutput> {
    val inputSerdes: Serdes<I>
    val outputSerdes: Serdes<O>

    /** Defaults to the Lambda API with the execution role's credentials. */
    val durableExecutionClient: DurableExecutionClient get() = defaultClient

    /** Whether [DurableContext.logger] also logs while replaying. */
    val logDuringReplay: Boolean get() = false

    /** Observe the execution, for tracing, metrics or logging. */
    val plugins: List<DurableExecutionPlugin> get() = emptyList()

    /** Where [DurableContext.logger] writes. */
    val logSink: DurableLogSink get() = DurableLogSink.Stdout

    suspend fun handle(
        input: I,
        context: DurableContext,
    ): O

    override val deserializer get() = DurableExecutionInvocationInput.serializer()
    override val serializer get() = DurableExecutionInvocationOutput.serializer()

    override suspend fun handle(
        input: DurableExecutionInvocationInput,
        context: Context,
    ): DurableExecutionInvocationOutput =
        runDurableExecution(
            input = input,
            client = durableExecutionClient,
            inputSerdes = inputSerdes,
            outputSerdes = outputSerdes,
            logDuringReplay = logDuringReplay,
            plugins = plugins,
            requestId = context.awsRequestId,
            logSink = logSink,
            handler = ::handle,
        )
}

private val defaultClient by lazy { LambdaDurableExecutionClient.fromEnvironment() }
