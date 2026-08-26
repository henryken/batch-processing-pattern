package io.temporal.workshop.batchprocessing.pipeline;

import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;

/**
 * Parent of the data pipeline: splits the record range into batches and fans out to one
 * {@link BatchWorkflow} child per batch.
 *
 * @see PipelineWorkflowImpl for why this shape is the workshop's starting point rather than its
 *     finish line
 */
@WorkflowInterface
public interface PipelineWorkflow {

    /**
     * Ingests every record described by {@code input}.
     *
     * @return the number of records the children reported ingesting, aggregated
     */
    @WorkflowMethod
    int processRecords(PipelineInput input);
}
