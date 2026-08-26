package io.temporal.workshop.batchprocessing.pipeline;

import io.temporal.workflow.QueryMethod;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;

/**
 * The Batch Iterator: one execution walks the whole range, but only ever a batch at a time, calling
 * {@code Workflow.continueAsNew()} between batches so no single run's history grows with the range.
 *
 * <p>To a caller this looks exactly like {@link NaivePipelineWorkflow} — start it once, wait once,
 * get one total back. The chain of runs underneath is an implementation detail the SDK hides:
 * {@code WorkflowStub.getResult()} follows continue-as-new links to the end and returns the last
 * run's result.
 *
 * @see BatchIteratorWorkflowImpl
 */
@WorkflowInterface
public interface BatchIteratorWorkflow {

    /**
     * Ingests the records described by {@code input}, continuing as new after each batch.
     *
     * @return the number of records the whole chain ingested — not just this run's batch
     */
    @WorkflowMethod
    int processRecords(BatchIteratorInput input);

    /**
     * Progress across the whole chain, not just the run that answers.
     *
     * <p>A query is served by whichever run is current, and that run's history goes back no further
     * than its own start. It can report the total only because {@code processedSoFar} rode across in
     * {@link BatchIteratorInput} — the same reason the final run can return a meaningful result.
     *
     * @return records ingested so far by this run and every run before it
     */
    @QueryMethod
    int getProcessedCount();
}
