package io.temporal.workshop.batchprocessing.pipeline;

import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;

/**
 * One record, one workflow execution — the tree's only contact with the warehouse.
 *
 * <p>Structurally the twin of {@link RecordProcessorWorkflow}, and deliberately a separate type
 * anyway. Sprint 2's per-record child exists because a continue-as-new chain cannot inherit promises,
 * so a record's completion has to be able to outlive the run that started it; this one exists because
 * the MapReduce Tree puts every side effect in a leaf, so that a Node — which may be retried — never
 * writes anything. Same shape, different reason, and each sprint reads on its own.
 *
 * @see LeafWorkflowImpl
 */
@WorkflowInterface
public interface LeafWorkflow {

    /**
     * Ingests one record, then signals the result to the Node that started it.
     *
     * @param recordId the record to ingest
     * @param parentWorkflowId the Node to report to, passed explicitly as the pattern specifies
     */
    @WorkflowMethod
    void processRecord(String recordId, String parentWorkflowId);
}
