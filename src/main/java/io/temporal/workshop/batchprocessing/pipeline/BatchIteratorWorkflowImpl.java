package io.temporal.workshop.batchprocessing.pipeline;

import io.temporal.activity.ActivityOptions;
import io.temporal.common.RetryOptions;
import io.temporal.spring.boot.WorkflowImpl;
import io.temporal.workflow.Async;
import io.temporal.workflow.Promise;
import io.temporal.workflow.Workflow;
import io.temporal.workshop.batchprocessing.TaskQueues;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.slf4j.Logger;

/**
 * Sprint 1's answer to "what bounds this loop?": nothing bounds it, so stop writing it as a loop.
 *
 * <p>{@link NaivePipelineWorkflowImpl} fails because a workflow's history is append-only and one
 * execution has to keep all of it. The fix is not to schedule fewer activities overall — it is to
 * stop one execution from being responsible for all of them. Each run here handles exactly one
 * batch, then calls {@link Workflow#continueAsNew} to atomically close itself and start a fresh run
 * of the same workflow type, under the same workflow id, carrying the cursor forward as its input.
 * The successor begins with an empty history.
 *
 * <p>What that buys, against the module's four rules:
 *
 * <ul>
 *   <li><b>Rule 3 (history)</b> — fixed, and fixed in a way that does not depend on the range. Each
 *       run costs about {@code 3 × batchSize} events no matter whether the chain covers 10,000
 *       records or 10,000,000; the range only decides how many runs there are, never how big one
 *       gets. Note that this is a genuine reduction rather than the relocation
 *       {@link PipelineWorkflowImpl} performs — there is no child execution quietly holding the
 *       events that left this one.
 *   <li><b>Pending activities</b> — fixed as a side effect. Only one batch is ever in flight, so the
 *       server's 2,000-pending-activity cap, the limit that stalls the naive workflow outright on a
 *       real cluster, is never approached.
 *   <li><b>Rule 4 (throttling)</b> — <em>still broken, and measurably worse than before.</em> The
 *       batch is still started all at once, so a run of 200 puts 200 requests in front of the
 *       warehouse and the peak lands wherever the worker's activity slots leave it: the benchmark
 *       records a peak of 200 here against the naive workflow's 91. Batching turned a long ragged
 *       trickle into fifty tight bursts, each large enough to saturate the worker. Batch size does
 *       bound concurrency, but only incidentally — because it happens to be the same number, not
 *       because anything asked it to be. Sprint 2's sliding window separates the two.
 * </ul>
 *
 * <p>Two rules the pattern imposes in exchange, both visible below:
 *
 * <ol>
 *   <li><b>Finish the batch first.</b> Continuing as new abandons anything still outstanding, so the
 *       {@code allOf().get()} is not merely convenient — it is what makes the handover safe.
 *   <li><b>Everything the successor needs is in the input.</b> Fields do not survive the boundary.
 *       {@code processed} below is rebuilt from {@code processedSoFar} on entry precisely because it
 *       cannot be inherited.
 * </ol>
 */
@WorkflowImpl(taskQueues = TaskQueues.PIPELINE)
public class BatchIteratorWorkflowImpl implements BatchIteratorWorkflow {

    private static final Logger log = Workflow.getLogger(BatchIteratorWorkflowImpl.class);

    private final PipelineActivities activities =
            Workflow.newActivityStub(
                    PipelineActivities.class,
                    ActivityOptions.newBuilder()
                            .setStartToCloseTimeout(Duration.ofSeconds(30))
                            .setRetryOptions(
                                    RetryOptions.newBuilder().setMaximumAttempts(3).build())
                            .build());

    /** Chain-wide total, seeded from the input because a new run inherits no fields. */
    private int processed;

    @Override
    public int processRecords(BatchIteratorInput input) {
        processed = input.processedSoFar();

        int batchSize = input.currentBatchSize();
        log.info(
                "Run {} of {}: ingesting records [{}, {}) — {} done before this run",
                input.runIndex() + 1,
                input.runCount(),
                input.nextIndex(),
                input.nextIndex() + batchSize,
                processed);

        List<Promise<Void>> pending = new ArrayList<>(batchSize);
        for (int offset = 0; offset < batchSize; offset++) {
            pending.add(
                    Async.procedure(
                            activities::ingestRecord, RecordIds.of(input.nextIndex() + offset)));
        }

        // Nothing may still be running when this run ends: continueAsNew closes the execution, and
        // an in-flight activity would be abandoned rather than inherited by the successor.
        Promise.allOf(pending.toArray(new Promise<?>[0])).get();
        processed += batchSize;

        BatchIteratorInput next = input.advance(batchSize);
        if (!next.hasMore()) {
            log.info(
                    "Iterator exhausted after {} runs: {} records ingested",
                    input.runCount(),
                    processed);
            return processed;
        }

        log.info("Batch done, continuing as new at index {}", next.nextIndex());

        // Does not return: it throws a control-flow signal the SDK converts into a
        // ContinueAsNewWorkflowExecution command. Anything written after it is unreachable, which
        // is why the running total has to leave through `next` rather than through a return.
        Workflow.continueAsNew(next);
        throw new IllegalStateException("unreachable: continueAsNew never returns normally");
    }

    @Override
    public int getProcessedCount() {
        return processed;
    }
}
