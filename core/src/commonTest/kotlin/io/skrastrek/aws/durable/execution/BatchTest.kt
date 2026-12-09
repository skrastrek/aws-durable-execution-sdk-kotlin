package io.skrastrek.aws.durable.execution

import io.skrastrek.aws.durable.execution.BatchItemStatus.FAILED
import io.skrastrek.aws.durable.execution.BatchItemStatus.SKIPPED
import io.skrastrek.aws.durable.execution.BatchItemStatus.STARTED
import io.skrastrek.aws.durable.execution.BatchItemStatus.SUCCEEDED
import io.skrastrek.aws.durable.execution.InvocationStatus.PENDING
import io.skrastrek.aws.durable.execution.testing.LocalDurableExecutionService
import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.time.Duration.Companion.seconds

class BatchTest {
    private val string = jsonSerdes<String?>()

    @Test
    fun parallelRunsEveryBranchAndReplaysWithoutRunning() =
        runTest {
            val service = LocalDurableExecutionService()
            val runs = mutableListOf<String>()
            var result: BatchResult<String>? = null
            val handler: suspend (String?, DurableContext) -> String? = { _, context ->
                result =
                    context.parallel(
                        "fan-out",
                        listOf(
                            { step("a") { "A".also { runs += it } } },
                            { step<String>("b", retryStrategy = RetryStrategy.None) { error("b failed") } },
                            { step("c") { "C".also { runs += it } } },
                        ),
                    )
                result!!.results().joinToString()
            }

            assertEquals(
                DurableExecutionInvocationOutput(InvocationStatus.SUCCEEDED, "\"A, C\""),
                service.invoke(string, string, handler = handler),
            )
            assertEquals(listOf(SUCCEEDED, FAILED, SUCCEEDED), result!!.all.map { it.status })
            assertEquals("b failed", result!!.all[1].error?.errorMessage)
            assertEquals(CompletionReason.ALL_COMPLETED, result!!.completionReason)

            val parallel = service.named("fan-out")
            assertEquals("Parallel", parallel.subType)
            val branches = service.operations.values.filter { it.parentId == parallel.id }
            assertEquals(listOf("ParallelBranch"), branches.map { it.subType }.distinct())
            assertEquals(listOf("branch-0", "branch-1", "branch-2"), branches.map { it.name })
            assertEquals(branches.map { it.id }.toSet(), listOf("a", "b", "c").map { service.named(it).parentId }.toSet())

            val updates = service.updates.size
            val first = result
            assertEquals(
                DurableExecutionInvocationOutput(InvocationStatus.SUCCEEDED, "\"A, C\""),
                service.invoke(string, string, handler = handler),
            )
            assertEquals(first, result)
            assertEquals(listOf("A", "C"), runs)
            assertEquals(updates, service.updates.size)
        }

    @Test
    fun waitingBranchDoesNotHoldUpTheOthers() =
        runTest {
            val service = LocalDurableExecutionService()
            var runs = 0
            val handler: suspend (String?, DurableContext) -> String? = { _, context ->
                context
                    .parallel(
                        name = "batch",
                        branches =
                            listOf(
                                {
                                    wait("pause", 5.seconds)
                                    "waited"
                                },
                                { step("work") { "worked".also { runs++ } } },
                            ),
                    ).results()
                    .joinToString()
            }

            assertEquals(PENDING, service.invoke(string, string, handler = handler).status)
            assertEquals(OperationStatus.SUCCEEDED, service.named("work").status)

            service.complete(service.named("pause").id, OperationStatus.SUCCEEDED)
            assertEquals(
                DurableExecutionInvocationOutput(InvocationStatus.SUCCEEDED, "\"waited, worked\""),
                service.invoke(string, string, handler = handler),
            )
            assertEquals(1, runs)
        }

    @Test
    fun waitingBranchKeepsItsSlotUntilItCompletes() =
        runTest {
            val service = LocalDurableExecutionService()
            val handler: suspend (String?, DurableContext) -> String? = { _, context ->
                context
                    .parallel(
                        name = "batch",
                        branches =
                            listOf(
                                {
                                    wait("pause", 5.seconds)
                                    "waited"
                                },
                                { step("work") { "worked" } },
                            ),
                        maxConcurrency = 1,
                    ).results()
                    .joinToString()
            }

            assertEquals(PENDING, service.invoke(string, string, handler = handler).status)
            assertEquals(null, service.operations.values.singleOrNull { it.name == "work" })
            assertEquals(null, service.operations.values.singleOrNull { it.name == "branch-1" })

            service.complete(service.named("pause").id, OperationStatus.SUCCEEDED)
            assertEquals(
                DurableExecutionInvocationOutput(InvocationStatus.SUCCEEDED, "\"waited, worked\""),
                service.invoke(string, string, handler = handler),
            )
        }

    @Test
    fun maxConcurrencyBoundsItemsInFlightAcrossInvocations() =
        runTest {
            val service = LocalDurableExecutionService()
            val handler: suspend (String?, DurableContext) -> String? = { _, context ->
                context
                    .map("dates", listOf("a", "b", "c", "d", "e"), maxConcurrency = 2) { item, _ ->
                        wait("wait-$item", 5.seconds)
                        item
                    }.results()
                    .joinToString()
            }

            fun waitsStarted() = service.operations.values.mapNotNull { it.name }.filter { it.startsWith("wait-") }.sorted()

            assertEquals(PENDING, service.invoke(string, string, handler = handler).status)
            assertEquals(listOf("wait-a", "wait-b"), waitsStarted())

            service.complete(service.named("wait-b").id, OperationStatus.SUCCEEDED)
            assertEquals(PENDING, service.invoke(string, string, handler = handler).status)
            assertEquals(listOf("wait-a", "wait-b", "wait-c"), waitsStarted())

            service.complete(service.named("wait-a").id, OperationStatus.SUCCEEDED)
            service.complete(service.named("wait-c").id, OperationStatus.SUCCEEDED)
            assertEquals(PENDING, service.invoke(string, string, handler = handler).status)
            assertEquals(listOf("wait-a", "wait-b", "wait-c", "wait-d", "wait-e"), waitsStarted())

            service.complete(service.named("wait-d").id, OperationStatus.SUCCEEDED)
            service.complete(service.named("wait-e").id, OperationStatus.SUCCEEDED)
            assertEquals(
                DurableExecutionInvocationOutput(InvocationStatus.SUCCEEDED, "\"a, b, c, d, e\""),
                service.invoke(string, string, handler = handler),
            )
        }

    @Test
    fun itemsThatNeverStartAreSkippedInTheResultAndItsReplay() =
        runTest {
            val service = LocalDurableExecutionService()
            var result: BatchResult<Int>? = null
            val handler: suspend (String?, DurableContext) -> String? = { _, context ->
                result =
                    context.map(
                        "first",
                        listOf(1, 2, 3),
                        maxConcurrency = 1,
                        completion = CompletionConfig(minSuccessful = 1),
                    ) { item, index -> step("value-$index") { item } }
                result!!.results().joinToString()
            }

            assertEquals(
                DurableExecutionInvocationOutput(InvocationStatus.SUCCEEDED, "\"1\""),
                service.invoke(string, string, handler = handler),
            )
            assertEquals(listOf(SUCCEEDED, SKIPPED, SKIPPED), result!!.all.map { it.status })
            assertEquals(listOf(1, 2), result!!.skipped.map { it.index })
            assertEquals(CompletionReason.MIN_SUCCESSFUL_REACHED, result!!.completionReason)
            assertEquals(null, service.operations.values.singleOrNull { it.name == "item-1" })

            val first = result
            val updates = service.updates.size
            assertEquals(
                DurableExecutionInvocationOutput(InvocationStatus.SUCCEEDED, "\"1\""),
                service.invoke(string, string, handler = handler),
            )
            assertEquals(first, result)
            assertEquals(updates, service.updates.size)
        }

    @Test
    fun minSuccessfulCompletesWithoutTheRemainingBranches() =
        runTest {
            val service = LocalDurableExecutionService()
            var result: BatchResult<String>? = null
            val handler: suspend (String?, DurableContext) -> String? = { _, context ->
                result =
                    context.parallel(
                        name = "batch",
                        branches =
                            listOf(
                                {
                                    wait("slow", 5.seconds)
                                    "slow"
                                },
                                { step("fast") { "fast" } },
                            ),
                        completion = CompletionConfig(minSuccessful = 1),
                    )
                context.wait("after", 1.seconds)
                result!!.results().joinToString()
            }

            assertEquals(PENDING, service.invoke(string, string, handler = handler).status)
            assertEquals(listOf(STARTED, SUCCEEDED), result!!.all.map { it.status })
            assertEquals(CompletionReason.MIN_SUCCESSFUL_REACHED, result!!.completionReason)

            // The slow branch completing later does not change the checkpointed result.
            service.complete(service.named("slow").id, OperationStatus.SUCCEEDED)
            service.complete(service.named("after").id, OperationStatus.SUCCEEDED)
            assertEquals(
                DurableExecutionInvocationOutput(InvocationStatus.SUCCEEDED, "\"fast\""),
                service.invoke(string, string, handler = handler),
            )
        }

    @Test
    fun failureToleranceStopsTheBatch() =
        runTest {
            val service = LocalDurableExecutionService()
            val output =
                service.invoke(string, string) { _, context ->
                    val result =
                        context.parallel<String>(
                            name = "batch",
                            branches = listOf({ error("x") }, { error("y") }, { "z" }),
                            maxConcurrency = 1,
                            completion = CompletionConfig(toleratedFailureCount = 1),
                        )
                    "${result.completionReason} ${result.all.map { it.status }}"
                }

            assertEquals("\"FAILURE_TOLERANCE_EXCEEDED [FAILED, FAILED, SKIPPED]\"", output.result)
            assertEquals(null, service.operations.values.singleOrNull { it.name == "branch-2" })
        }

    @Test
    fun mapRunsTheBlockForEachItem() =
        runTest {
            val service = LocalDurableExecutionService()
            val output =
                service.invoke(string, string) { _, context ->
                    context
                        .map("double", listOf(1, 2, 3), maxConcurrency = 2) { item, index -> step("times-two-$index") { item * 2 } }
                        .results()
                        .joinToString()
                }

            assertEquals("\"2, 4, 6\"", output.result)
            val map = service.named("double")
            assertEquals("Map", map.subType)
            val iterations = service.operations.values.filter { it.parentId == map.id }
            assertEquals(listOf("MapIteration"), iterations.map { it.subType }.distinct())
            assertEquals(listOf("item-0", "item-1", "item-2"), iterations.map { it.name })
        }

    @Test
    fun namedBranchesAndItemsNameTheirChildContexts() =
        runTest {
            val service = LocalDurableExecutionService()
            val output =
                service.invoke(string, string) { _, context ->
                    val arms =
                        context.parallel(
                            "arms",
                            listOf({ step("fit") { "young" } }, { step("fit") { "old" } }),
                            branchName = { listOf("arm:young", "arm:old")[it] },
                        )
                    val doubled = context.map("double", listOf(1, 2), itemName = { item, _ -> "item:$item" }) { item, _ -> item * 2 }
                    (arms.results() + doubled.results()).joinToString()
                }

            assertEquals("\"young, old, 2, 4\"", output.result)
            assertEquals("ParallelBranch", service.named("arm:young").subType)
            assertEquals(service.named("arms").id, service.named("arm:old").parentId)
            assertEquals(service.named("double").id, service.named("item:2").parentId)
        }
}
