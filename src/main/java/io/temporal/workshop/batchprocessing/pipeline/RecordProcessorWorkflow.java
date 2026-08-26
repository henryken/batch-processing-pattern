package io.temporal.workshop.batchprocessing.pipeline;

import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;

/**
 * One record, one workflow execution. The unit the sliding window slides over.
 *
 * <p>This is a much smaller thing than {@link BatchWorkflow}, which fan-out hands a whole batch to.
 * A batch child exists to move events off the parent; this one exists so that a single record has an
 * addressable, independently retryable, independently observable execution of its own — and so the
 * parent has something whose start it can count and whose completion it can be told about.
 *
 * @see RecordProcessorWorkflowImpl
 */
@WorkflowInterface
public interface RecordProcessorWorkflow {

    @WorkflowMethod
    void processRecord(String recordId);
}
