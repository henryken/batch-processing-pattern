package io.temporal.workshop.batchprocessing.pipeline;

import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;

/**
 * The starting point: one workflow, one activity per record, no structure of any kind.
 *
 * <p>It takes a bare count rather than a {@link FanOutInput} because there is nothing to configure
 * — no batches, no children, no window. That absence is the lesson.
 *
 * @see NaiveWorkflowImpl
 */
@WorkflowInterface
public interface NaiveWorkflow {

    /**
     * Ingests {@code totalRecords} records.
     *
     * @return the number of records ingested
     */
    @WorkflowMethod
    int processRecords(int totalRecords);
}
