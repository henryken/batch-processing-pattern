package io.temporal.workshop.batchprocessing.pipeline;

import io.temporal.spring.boot.WorkflowImpl;
import io.temporal.workflow.Async;
import io.temporal.workflow.ChildWorkflowOptions;
import io.temporal.workflow.Promise;
import io.temporal.workflow.Workflow;
import io.temporal.workshop.batchprocessing.TaskQueues;
import java.util.ArrayList;
import java.util.List;
import org.slf4j.Logger;

/**
 * Fan-out with child workflows, in its plainest form.
 *
 * <p>The parent does almost nothing itself: it slices the range, starts every child at once, waits
 * for all of them, and sums what they report. Delegating the per-record work to children is what
 * keeps <em>this</em> history small — the parent records roughly three events per child instead of
 * three per record — and it is the structure the later sprints refine rather than replace.
 *
 * <p>What it deliberately does <em>not</em> do is bound anything. Every child starts in the same
 * workflow task, and each child in turn starts every one of its activities at once, so the number of
 * requests in flight against the warehouse is decided by the worker's thread pool rather than by the
 * pipeline. Two limits are therefore still unguarded:
 *
 * <ul>
 *   <li><b>concurrency</b> — nothing here caps in-flight activities, so the peak lands wherever
 *       {@code maxConcurrentActivityExecutionSize} happens to sit (200 by default);
 *   <li><b>history size</b> — the parent stays small at the default batch size, but the cost simply
 *       moved into the children, and shrinking {@code batchSize} towards 1 moves it straight back.
 * </ul>
 */
@WorkflowImpl(taskQueues = TaskQueues.PIPELINE)
public class PipelineWorkflowImpl implements PipelineWorkflow {

    private static final Logger log = Workflow.getLogger(PipelineWorkflowImpl.class);

    @Override
    public int processRecords(PipelineInput input) {
        int batchCount = input.batchCount();
        String parentWorkflowId = Workflow.getInfo().getWorkflowId();
        log.info(
                "Fanning out {} records into {} child workflows of up to {} records each",
                input.totalRecords(),
                batchCount,
                input.batchSize());

        List<Promise<Integer>> pending = new ArrayList<>(batchCount);
        for (int batch = 0; batch < batchCount; batch++) {
            int startIndex = batch * input.batchSize();
            int size = Math.min(input.batchSize(), input.totalRecords() - startIndex);

            // A deterministic child id derived from the parent's makes each batch addressable in the
            // UI and in `temporal workflow describe`, and it is stable across replay.
            BatchWorkflow child =
                    Workflow.newChildWorkflowStub(
                            BatchWorkflow.class,
                            ChildWorkflowOptions.newBuilder()
                                    .setWorkflowId(parentWorkflowId + "/batch-" + batch)
                                    .build());

            // Async.function returns as soon as the child is *requested*, so the loop starts every
            // child within a single workflow task instead of one per round trip.
            pending.add(Async.function(child::processBatch, new BatchInput(startIndex, size)));
        }

        // Fail fast: if any child fails, allOf propagates it here rather than after every other
        // child has been awaited in turn.
        Promise.allOf(pending.toArray(new Promise<?>[0])).get();

        int totalIngested = 0;
        for (Promise<Integer> batchResult : pending) {
            totalIngested += batchResult.get();
        }
        log.info("Fan-out complete: {} records ingested", totalIngested);
        return totalIngested;
    }
}
