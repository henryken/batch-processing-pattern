package io.temporal.workshop.batchprocessing.pipeline;

import io.temporal.activity.ActivityOptions;
import io.temporal.common.RetryOptions;
import io.temporal.spring.boot.WorkflowImpl;
import io.temporal.workflow.ExternalWorkflowStub;
import io.temporal.workflow.Workflow;
import io.temporal.workshop.batchprocessing.TaskQueues;
import java.time.Duration;
import java.util.Locale;
import org.slf4j.Logger;

/**
 * Ingests its one record, then tells the parent it is done.
 *
 * <p>The second half is the interesting half, and it is the reason this pattern needs a child
 * workflow rather than an activity at all. A parent can normally wait on a child directly — the
 * promise from {@code Async.function} resolves when the child completes. But this parent continues as
 * new while its children are still running, and <b>a workflow inherits no promises from its
 * predecessor</b>. The successor never issued the commands that started these children, so it will
 * never be handed their {@code ChildWorkflowExecutionCompleted} events; from its point of view they
 * do not exist.
 *
 * <p>So the child reports in by hand, with a signal. Two details make that reach the right place:
 *
 * <ul>
 *   <li><b>The parent id comes from workflow metadata, not from an argument.</b> Continue-as-new
 *       preserves the workflow id and replaces only the run id, so the id this child was born
 *       knowing still names the chain after the parent has moved on.
 *   <li><b>The signal is addressed by workflow id with no run id</b>, which the server resolves to
 *       whichever run is current. A child started by run 7 and finishing during run 9 signals run 9
 *       without knowing that either number exists.
 * </ul>
 *
 * <p><b>And it must be prepared to try again</b>, which is the part that is easy to leave out and
 * fatal to leave out. See {@link #reportCompletion}.
 */
@WorkflowImpl(taskQueues = TaskQueues.PIPELINE)
public class RecordProcessorWorkflowImpl implements RecordProcessorWorkflow {

    private static final Logger log = Workflow.getLogger(RecordProcessorWorkflowImpl.class);

    /**
     * How many times to try to hand the completion over before concluding the parent is really gone.
     *
     * <p>Ten attempts with the backoff below spans several seconds, which is orders of magnitude
     * longer than the handover it is there to ride out. Generous on purpose: retrying a signal that
     * was going to work anyway costs a timer, whereas giving up too early costs a record.
     */
    private static final int COMPLETION_ATTEMPTS = 10;

    private static final Duration COMPLETION_RETRY_BACKOFF = Duration.ofMillis(100);

    private final PipelineActivities activities =
            Workflow.newActivityStub(
                    PipelineActivities.class,
                    ActivityOptions.newBuilder()
                            .setStartToCloseTimeout(Duration.ofSeconds(30))
                            .setRetryOptions(
                                    RetryOptions.newBuilder().setMaximumAttempts(3).build())
                            .build());

    @Override
    public void processRecord(String recordId) {
        activities.ingestRecord(recordId);
        reportCompletion(recordId);
    }

    /**
     * Signals the parent that this record is done, retrying through the parent's handover.
     *
     * <p>The naive version of this method — signal once, ignore "not found" because the parent's last
     * run may already have finished — <b>loses records</b>, and this module is a good place to see it
     * happen rather than take it on trust. Measured on a 10,000-record run: five children failed with
     *
     * <pre>
     * SignalExternalWorkflowExecution failed with NOT_FOUND. WorkflowId=data-pipeline-sliding-window, runId=
     * </pre>
     *
     * and the parent hung forever on {@code Workflow.await(() -> active == 0)} waiting for exactly
     * those five. A second run reproduced it with sixteen.
     *
     * <p>The cause is a race, and not the one the "parent already finished" reasoning describes.
     * Those children were mid-chain, around record 893 of 10,000 — the parent had a hundred and
     * eighty runs still to go. Continue-as-new is not instantaneous: there is a narrow window in
     * which the outgoing run is closed and the incoming one is not yet resolvable, and a signal
     * addressed by workflow id that arrives inside that window finds nothing there. The parent is not
     * gone. It is between runs. Since a 50-wide window signals the parent ten thousand times while it
     * continues as new two hundred times, something is eventually going to arrive at exactly the
     * wrong moment — and a lost signal is not a lost log line, it is a slot the window never gets
     * back and a pipeline that stops.
     *
     * <p>So NOT_FOUND is treated as "try again shortly" rather than "give up", using
     * {@link Workflow#sleep} — a durable timer, so the wait survives worker restarts and replays
     * deterministically. Only after the parent has stayed missing across every attempt is it presumed
     * genuinely gone, and then there is nobody left to tell: the record <em>is</em> ingested, the
     * activity saw to that before this method was called, so the right move is to log and exit rather
     * than fail and be retried against a workflow that is never coming back.
     */
    private void reportCompletion(String recordId) {
        String parentWorkflowId =
                Workflow.getInfo()
                        .getParentWorkflowId()
                        .orElseThrow(
                                () ->
                                        new IllegalStateException(
                                                "RecordProcessorWorkflow has no parent to report to;"
                                                        + " it must be started as a child of"
                                                        + " SlidingWindowWorkflow"));

        // Untyped, and addressed by workflow id alone. A typed external stub would work equally
        // well; untyped keeps the child from having to know the parent's interface at all, which
        // suits a child whose only relationship to the parent is "tell it I finished".
        ExternalWorkflowStub parent = Workflow.newUntypedExternalWorkflowStub(parentWorkflowId);

        for (int attempt = 1; ; attempt++) {
            try {
                parent.signal(SlidingWindowWorkflow.COMPLETION_SIGNAL, recordId);
                return;
            } catch (RuntimeException e) {
                if (!isNotFound(e)) {
                    throw e;
                }
                if (attempt >= COMPLETION_ATTEMPTS) {
                    log.warn(
                            "Parent {} still missing after {} attempts; completion of {} goes"
                                    + " unreported",
                            parentWorkflowId,
                            attempt,
                            recordId);
                    return;
                }
                // Linear backoff: the handover takes milliseconds, so the first retry almost always
                // lands. Multiplying by the attempt keeps a genuinely absent parent from being
                // hammered ten times in a row.
                Workflow.sleep(COMPLETION_RETRY_BACKOFF.multipliedBy(attempt));
            }
        }
    }

    /**
     * Whether a signal failure means "no such workflow right now".
     *
     * <p>Matched on the message because that is what the SDK gives us here, and matched loosely: the
     * server says {@code NOT_FOUND} while other layers say {@code not found}, so underscores are
     * folded to spaces before comparing. Checking for the literal {@code "not found"} — the obvious
     * spelling — silently matches nothing against the real message, which is how the bug described
     * in {@link #reportCompletion} survived its first fix. The cause chain is walked because the
     * failure may arrive wrapped.
     */
    private static boolean isNotFound(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            String message = cause.getMessage();
            if (message != null
                    && message.toLowerCase(Locale.ROOT).replace('_', ' ').contains("not found")) {
                return true;
            }
        }
        return false;
    }
}
