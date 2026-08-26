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
 * "Start everything, then wait for everything." The obvious first implementation, and the one that
 * runs into every limit this module is about at once.
 *
 * <p>The loop below is correct — it ingests every record exactly once and returns the right total —
 * which is precisely why it is a trap. Nothing fails, nothing warns; the code simply stops being
 * able to run at scale, for three separate reasons:
 *
 * <ul>
 *   <li><b>History size.</b> Every activity contributes roughly three events, so 10,000 records
 *       means ~30,000 events in <em>this one</em> execution. Temporal warns at 10,000 events and
 *       hard-limits at 50,000, and a history that large is slow to replay on every workflow task.
 *   <li><b>Unbounded concurrency.</b> All 10,000 activities become runnable at once, so how hard the
 *       warehouse gets hit is decided by the worker's thread pool rather than by anything the
 *       pipeline chose.
 *   <li><b>Pending activities.</b> A real server caps the activities one execution may have
 *       scheduled-but-not-closed. Unlike the two limits above, this one does not degrade — it stops
 *       the run outright. Verified against {@code temporal server start-dev} at 10,000 records:
 *       <pre>
 *       INVALID_ARGUMENT: PendingActivitiesLimitExceeded: the number of pending activities,
 *       2000, has reached the per-workflow limit of 2000
 *       </pre>
 *       The workflow task is rejected, the SDK retries it, it is rejected again, and the execution
 *       sits at RUNNING having made no progress until its execution timeout expires. Roughly 1,500
 *       records is the largest naive run a default server will actually complete.
 * </ul>
 *
 * <p><b>Note for the workshop:</b> {@code TestWorkflowEnvironment} does <em>not</em> enforce that
 * limit, so {@code DataPipelineBenchmarkTest} runs this to completion at 10,000 records and scores
 * it on history and concurrency alone. Passing tests and a stalled production workflow is itself the
 * point worth making.
 *
 * <p>Every later sprint is a different answer to the same question: what bounds this loop?
 */
@WorkflowImpl(taskQueues = TaskQueues.PIPELINE)
public class NaivePipelineWorkflowImpl implements NaivePipelineWorkflow {

    private static final Logger log = Workflow.getLogger(NaivePipelineWorkflowImpl.class);

    private final PipelineActivities activities =
            Workflow.newActivityStub(
                    PipelineActivities.class,
                    ActivityOptions.newBuilder()
                            .setStartToCloseTimeout(Duration.ofSeconds(30))
                            .setRetryOptions(
                                    RetryOptions.newBuilder().setMaximumAttempts(3).build())
                            .build());

    @Override
    public int processRecords(int totalRecords) {
        log.info("Scheduling {} activities from a single workflow execution", totalRecords);

        List<Promise<Void>> pending = new ArrayList<>(totalRecords);
        for (int index = 0; index < totalRecords; index++) {
            // Async.procedure only *requests* the activity, so the whole loop is one workflow task
            // that emits one ScheduleActivityTask command per record.
            pending.add(Async.procedure(activities::ingestRecord, RecordIds.of(index)));
        }
        Promise.allOf(pending.toArray(new Promise<?>[0])).get();

        log.info("Ingested {} records", totalRecords);
        return totalRecords;
    }
}
