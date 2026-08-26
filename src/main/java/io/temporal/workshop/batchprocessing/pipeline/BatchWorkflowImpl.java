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

/**
 * The leaf of the fan-out: one activity per record in the batch, all started at once.
 *
 * <p>This is where the baseline's cost actually lives. A 500-record batch schedules 500 activities
 * from a single workflow task, which is ~1,500 history events in this child alone, and hands the
 * worker 500 runnable tasks with no notion of how much the warehouse downstream can take.
 */
@WorkflowImpl(taskQueues = TaskQueues.PIPELINE)
public class BatchWorkflowImpl implements BatchWorkflow {

    private final PipelineActivities activities =
            Workflow.newActivityStub(
                    PipelineActivities.class,
                    ActivityOptions.newBuilder()
                            .setStartToCloseTimeout(Duration.ofSeconds(30))
                            .setRetryOptions(
                                    RetryOptions.newBuilder().setMaximumAttempts(3).build())
                            .build());

    @Override
    public int processBatch(BatchInput input) {
        List<Promise<Void>> pending = new ArrayList<>(input.size());
        for (int offset = 0; offset < input.size(); offset++) {
            String recordId = RecordIds.of(input.startIndex() + offset);
            pending.add(Async.procedure(activities::ingestRecord, recordId));
        }
        Promise.allOf(pending.toArray(new Promise<?>[0])).get();

        // Every promise resolved without failing, so the whole batch made it in.
        return input.size();
    }
}
