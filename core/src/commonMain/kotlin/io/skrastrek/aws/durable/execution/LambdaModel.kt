package io.skrastrek.aws.durable.execution

import kotlin.time.Instant
import aws.sdk.kotlin.services.lambda.model.CallbackDetails as AwsCallbackDetails
import aws.sdk.kotlin.services.lambda.model.CallbackOptions as AwsCallbackOptions
import aws.sdk.kotlin.services.lambda.model.ChainedInvokeDetails as AwsChainedInvokeDetails
import aws.sdk.kotlin.services.lambda.model.ChainedInvokeOptions as AwsChainedInvokeOptions
import aws.sdk.kotlin.services.lambda.model.ContextDetails as AwsContextDetails
import aws.sdk.kotlin.services.lambda.model.ContextOptions as AwsContextOptions
import aws.sdk.kotlin.services.lambda.model.ErrorObject as AwsErrorObject
import aws.sdk.kotlin.services.lambda.model.ExecutionDetails as AwsExecutionDetails
import aws.sdk.kotlin.services.lambda.model.Operation as AwsOperation
import aws.sdk.kotlin.services.lambda.model.OperationAction as AwsOperationAction
import aws.sdk.kotlin.services.lambda.model.OperationStatus as AwsOperationStatus
import aws.sdk.kotlin.services.lambda.model.OperationType as AwsOperationType
import aws.sdk.kotlin.services.lambda.model.OperationUpdate as AwsOperationUpdate
import aws.sdk.kotlin.services.lambda.model.StepDetails as AwsStepDetails
import aws.sdk.kotlin.services.lambda.model.StepOptions as AwsStepOptions
import aws.sdk.kotlin.services.lambda.model.WaitOptions as AwsWaitOptions
import aws.smithy.kotlin.runtime.time.Instant as AwsInstant

// The SDK's own model is what the invocation event decodes into and what the handler code sees; these map it to and
// from the AWS SDK's, field for field. Enums cross by their wire value, so both sides name them as the service does.

internal fun OperationUpdate.toAws(): AwsOperationUpdate =
    AwsOperationUpdate {
        id = this@toAws.id
        parentId = this@toAws.parentId
        name = this@toAws.name
        type = AwsOperationType.fromValue(this@toAws.type.name)
        subType = this@toAws.subType
        action = AwsOperationAction.fromValue(this@toAws.action.name)
        payload = this@toAws.payload
        error = this@toAws.error?.toAws()
        contextOptions = this@toAws.contextOptions?.let { AwsContextOptions { replayChildren = it.replayChildren } }
        stepOptions = this@toAws.stepOptions?.let { AwsStepOptions { nextAttemptDelaySeconds = it.nextAttemptDelaySeconds } }
        waitOptions = this@toAws.waitOptions?.let { AwsWaitOptions { waitSeconds = it.waitSeconds } }
        callbackOptions =
            this@toAws.callbackOptions?.let {
                AwsCallbackOptions {
                    it.timeoutSeconds?.let { seconds -> timeoutSeconds = seconds }
                    it.heartbeatTimeoutSeconds?.let { seconds -> heartbeatTimeoutSeconds = seconds }
                }
            }
        chainedInvokeOptions =
            this@toAws.chainedInvokeOptions?.let {
                AwsChainedInvokeOptions {
                    functionName = it.functionName
                    tenantId = it.tenantId
                }
            }
    }

internal fun AwsOperation.toModel(): Operation =
    Operation(
        id = id,
        parentId = parentId,
        name = name,
        type = OperationType.valueOf(type.value),
        subType = subType,
        status = OperationStatus.valueOf(status.value),
        executionDetails = executionDetails?.toModel(),
        contextDetails = contextDetails?.toModel(),
        stepDetails = stepDetails?.toModel(),
        callbackDetails = callbackDetails?.toModel(),
        chainedInvokeDetails = chainedInvokeDetails?.toModel(),
        startTimestamp = startTimestamp.toModel(),
        endTimestamp = endTimestamp?.toModel(),
        waitDetails = waitDetails?.let { WaitDetails(it.scheduledEndTimestamp?.toModel()) },
    )

private fun AwsExecutionDetails.toModel() = ExecutionDetails(inputPayload)

private fun AwsContextDetails.toModel() = ContextDetails(replayChildren, result, error?.toModel())

private fun AwsStepDetails.toModel() = StepDetails(attempt, result, error?.toModel(), nextAttemptTimestamp?.toModel())

private fun AwsCallbackDetails.toModel() = CallbackDetails(callbackId, result, error?.toModel())

private fun AwsChainedInvokeDetails.toModel() = ChainedInvokeDetails(result, error?.toModel())

private fun AwsErrorObject.toModel() = ErrorObject(errorType, errorMessage, errorData, stackTrace)

private fun ErrorObject.toAws() =
    AwsErrorObject {
        errorType = this@toAws.errorType
        errorMessage = this@toAws.errorMessage
        errorData = this@toAws.errorData
        stackTrace = this@toAws.stackTrace
    }

private fun AwsInstant.toModel() = Instant.fromEpochSeconds(epochSeconds, nanosecondsOfSecond)
