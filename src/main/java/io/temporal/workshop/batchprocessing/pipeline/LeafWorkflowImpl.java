package io.temporal.workshop.batchprocessing.pipeline;

import io.temporal.activity.ActivityOptions;
import io.temporal.common.RetryOptions;
import io.temporal.spring.boot.WorkflowImpl;
import io.temporal.workflow.Workflow;
import io.temporal.workshop.batchprocessing.TaskQueues;
import java.time.Duration;

/**
 * The map half of MapReduce, one record at a time.
 *
 * <p>Three lines of work and one line of protocol. The activity is the only thing in the whole tree
 * that touches the warehouse, which is what makes the Node retry-safe: a Node that is replayed or
 * retried starts children again by deterministic id, and starting an existing child workflow id is a
 * no-op rather than a second write.
 *
 * <p>The signal at the end is the reduce path's first step. It goes to the parent by workflow id
 * rather than as a return value — see {@link MapReduceWorkflow#nodeResult} for why the pattern is
 * defined that way.
 */
@WorkflowImpl(taskQueues = TaskQueues.PIPELINE)
public class LeafWorkflowImpl implements LeafWorkflow {

    private final PipelineActivities activities =
            Workflow.newActivityStub(
                    PipelineActivities.class,
                    ActivityOptions.newBuilder()
                            .setStartToCloseTimeout(Duration.ofSeconds(30))
                            .setRetryOptions(
                                    RetryOptions.newBuilder().setMaximumAttempts(3).build())
                            .build());

    @Override
    public void processRecord(String recordId, String parentWorkflowId) {
        activities.ingestRecord(recordId);

        // A typed external stub, so the signal's name and argument types are checked at compile time
        // rather than spelled out as strings. The parent id was handed down in the input; a leaf does
        // not go looking for it, which is what would make this work just as well for an abandoned
        // child that has outlived its parent's run.
        MapReduceWorkflow parent =
                Workflow.newExternalWorkflowStub(MapReduceWorkflow.class, parentWorkflowId);
        parent.nodeResult(Workflow.getInfo().getWorkflowId(), 1);
    }
}
