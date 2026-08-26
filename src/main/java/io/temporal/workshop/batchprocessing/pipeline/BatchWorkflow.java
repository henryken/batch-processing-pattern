package io.temporal.workshop.batchprocessing.pipeline;

import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;

/** Child of {@link PipelineWorkflow}: ingests one contiguous slice of the record range. */
@WorkflowInterface
public interface BatchWorkflow {

    /**
     * Ingests every record in the batch.
     *
     * @return the number of records this batch ingested, so the parent can sum the results
     */
    @WorkflowMethod
    int processBatch(BatchInput input);
}
