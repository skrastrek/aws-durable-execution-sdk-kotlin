package io.skrastrek.aws.durable.execution

import aws.sdk.kotlin.services.lambda.LambdaClient
import aws.sdk.kotlin.services.lambda.checkpointDurableExecution
import aws.sdk.kotlin.services.lambda.getDurableExecutionState
import aws.smithy.kotlin.runtime.ServiceException
import aws.smithy.kotlin.runtime.http.response.HttpResponse
import aws.smithy.kotlin.runtime.net.url.Url

/** The Lambda durable execution control-plane calls the SDK makes while running an execution. */
interface DurableExecutionClient {
    suspend fun checkpoint(
        durableExecutionArn: String,
        checkpointToken: String,
        updates: List<OperationUpdate>,
    ): CheckpointDurableExecutionResponse

    suspend fun getExecutionState(
        durableExecutionArn: String,
        checkpointToken: String,
        marker: String,
    ): ExecutionState
}

/**
 * Calls the Lambda API through the AWS SDK for Kotlin, which signs with its default credential chain and, on Kotlin/Native,
 * uses the same HTTP and TLS stack as every other AWS SDK client in the function.
 */
class LambdaDurableExecutionClient(
    private val lambda: LambdaClient,
) : DurableExecutionClient {
    override suspend fun checkpoint(
        durableExecutionArn: String,
        checkpointToken: String,
        updates: List<OperationUpdate>,
    ): CheckpointDurableExecutionResponse {
        val response =
            classified {
                lambda.checkpointDurableExecution {
                    this.durableExecutionArn = durableExecutionArn
                    this.checkpointToken = checkpointToken
                    this.updates = updates.map { it.toAws() }
                }
            }
        return CheckpointDurableExecutionResponse(
            response.checkpointToken,
            ExecutionState(response.newExecutionState?.operations.orEmpty().map { it.toModel() }, response.newExecutionState?.nextMarker),
        )
    }

    override suspend fun getExecutionState(
        durableExecutionArn: String,
        checkpointToken: String,
        marker: String,
    ): ExecutionState {
        val response =
            classified {
                lambda.getDurableExecutionState {
                    this.durableExecutionArn = durableExecutionArn
                    this.checkpointToken = checkpointToken
                    this.marker = marker
                }
            }
        return ExecutionState(response.operations.map { it.toModel() }, response.nextMarker)
    }

    private inline fun <T> classified(call: () -> T): T =
        try {
            call()
        } catch (e: ServiceException) {
            val metadata = e.sdkErrorMetadata
            val status = (metadata.protocolResponse as? HttpResponse)?.status?.value
            throw DurableApiException(
                metadata.errorCode,
                metadata.errorMessage ?: e.message,
                isRetryableDurableApiError(metadata.errorCode, status, metadata.errorMessage ?: e.message),
                e,
            )
        }

    companion object {
        /** The function's region and, when set, `AWS_ENDPOINT_URL_LAMBDA`; credentials come from the default chain. */
        fun fromEnvironment(): LambdaDurableExecutionClient =
            LambdaDurableExecutionClient(
                LambdaClient {
                    region = env("AWS_REGION") ?: error("Environment variable AWS_REGION is not set")
                    endpointUrl = env("AWS_ENDPOINT_URL_LAMBDA")?.let(Url::parse)
                },
            )
    }
}
