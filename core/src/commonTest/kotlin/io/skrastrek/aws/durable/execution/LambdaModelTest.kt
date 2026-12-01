package io.skrastrek.aws.durable.execution

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.time.Instant
import aws.sdk.kotlin.services.lambda.model.ErrorObject as AwsErrorObject
import aws.sdk.kotlin.services.lambda.model.Operation as AwsOperation
import aws.sdk.kotlin.services.lambda.model.OperationAction as AwsOperationAction
import aws.sdk.kotlin.services.lambda.model.OperationStatus as AwsOperationStatus
import aws.sdk.kotlin.services.lambda.model.OperationType as AwsOperationType
import aws.sdk.kotlin.services.lambda.model.StepDetails as AwsStepDetails
import aws.sdk.kotlin.services.lambda.model.WaitDetails as AwsWaitDetails
import aws.smithy.kotlin.runtime.time.Instant as AwsInstant

class LambdaModelTest {
    @Test
    fun mapsAnUpdateToTheAwsModelWithItsOptions() {
        val update =
            OperationUpdate(
                id = "a",
                parentId = "p",
                name = "charge",
                type = OperationType.STEP,
                subType = "Step",
                action = OperationAction.RETRY,
                payload = "\"x\"",
                error = ErrorObject("E", "failed", stackTrace = listOf("at f")),
                stepOptions = StepOptions(5),
            )

        val aws = update.toAws()

        assertEquals(AwsOperationType.Step, aws.type)
        assertEquals(AwsOperationAction.Retry, aws.action)
        assertEquals(listOf("a", "p", "charge", "Step", "\"x\""), listOf(aws.id, aws.parentId, aws.name, aws.subType, aws.payload))
        assertEquals(5, aws.stepOptions?.nextAttemptDelaySeconds)
        assertEquals("failed", aws.error?.errorMessage)
        assertEquals(listOf("at f"), aws.error?.stackTrace)
    }

    @Test
    fun mapsAnAwsOperationToTheModel() {
        val aws =
            AwsOperation {
                id = "a"
                name = "charge"
                type = AwsOperationType.Step
                status = AwsOperationStatus.TimedOut
                startTimestamp = AwsInstant.fromEpochSeconds(1796032800, 500_000_000)
                stepDetails =
                    AwsStepDetails {
                        attempt = 2
                        result = "\"x\""
                        error = AwsErrorObject { errorType = "E" }
                        nextAttemptTimestamp = AwsInstant.fromEpochSeconds(1796032805)
                    }
            }

        val operation = aws.toModel()

        assertEquals(OperationType.STEP, operation.type)
        assertEquals(OperationStatus.TIMED_OUT, operation.status)
        assertEquals(Instant.parse("2026-11-30T10:00:00.5Z"), operation.startTimestamp)
        assertEquals(StepDetails(2, "\"x\"", ErrorObject("E"), Instant.parse("2026-11-30T10:00:05Z")), operation.stepDetails)
    }

    @Test
    fun mapsAWaitsScheduledEnd() {
        val aws =
            AwsOperation {
                id = "w"
                type = AwsOperationType.Wait
                status = AwsOperationStatus.Started
                startTimestamp = AwsInstant.fromEpochSeconds(1796032800)
                waitDetails = AwsWaitDetails { scheduledEndTimestamp = AwsInstant.fromEpochSeconds(1796036400) }
            }

        assertEquals(WaitDetails(Instant.parse("2026-11-30T11:00:00Z")), aws.toModel().waitDetails)
    }

    @Test
    fun readsTheNewTimestampsAsEpochMillisFromTheEvent() {
        val event =
            """{"Id":"w","Type":"WAIT","Status":"STARTED","WaitDetails":{"ScheduledEndTimestamp":1796036400000}}"""

        val operation = kotlinx.serialization.json.Json.decodeFromString(Operation.serializer(), event)

        assertEquals(Instant.parse("2026-11-30T11:00:00Z"), operation.waitDetails?.scheduledEndTimestamp)
    }
}
