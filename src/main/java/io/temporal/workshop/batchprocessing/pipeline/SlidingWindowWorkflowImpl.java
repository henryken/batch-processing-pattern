package io.temporal.workshop.batchprocessing.pipeline;

import io.temporal.api.enums.v1.ParentClosePolicy;
import io.temporal.spring.boot.WorkflowImpl;
import io.temporal.workflow.Async;
import io.temporal.workflow.ChildWorkflowOptions;
import io.temporal.workflow.Workflow;
import io.temporal.workshop.batchprocessing.TaskQueues;
import org.slf4j.Logger;

/**
 * Sprint 2. Sprint 1 answered "what bounds this loop?" with "the batch", and got away with it for
 * history but not for load — a batch is a size, and load is a rate. Its 200-record runs each put 200
 * requests in front of the warehouse at once, so batching turned the naive workflow's long ragged
 * trickle into fifty tight bursts and made rule 4 <em>worse</em>. This sprint bounds the rate directly:
 * keep exactly {@code windowSize} records in flight, and start a replacement the instant one finishes.
 *
 * <p>The unit in flight is a <b>child workflow per record</b>, not an activity. That looks like
 * overkill for a 10ms write and it is worth being clear about why the pattern is built this way, since
 * the cheaper-looking version does not work:
 *
 * <ol>
 *   <li>The parent must continue as new to keep its history bounded, and it must do so while records
 *       are still in flight — waiting for the window to empty first would reintroduce exactly the
 *       barrier the window exists to remove.
 *   <li>A workflow inherits no promises from its predecessor. Whatever was outstanding at the moment
 *       of continue-as-new is, to the successor, invisible: it never issued those commands, so it will
 *       never be handed their results. An activity started by the previous run is simply lost.
 *   <li>A child workflow, started with {@link ParentClosePolicy#PARENT_CLOSE_POLICY_ABANDON}, survives
 *       its parent's handover — and being a workflow, it can reach back. It signals the parent by
 *       workflow id, which resolves to whichever run is current.
 * </ol>
 *
 * <p>So the child workflow is not there to do the work — the activity inside it does that. It is there
 * to <b>outlive the run that started it and still be able to report</b>. That is the pattern's whole
 * reason for existing, and it is why completion arrives as a signal instead of a resolved promise. The
 * loop below is a protocol, not a fan-out.
 *
 * <p>What that does to the four rules, all measured at 10,000 records:
 *
 * <ul>
 *   <li><b>Rule 4 (throttling) — fixed, and worth reading carefully, because the measurement is not
 *       the one you would predict.</b> Peak concurrency measures <b>15 to 33</b> across runs against a
 *       window of 50 — never the 50 itself. The window is a <em>ceiling</em>, and at this workload's
 *       granularity the pipeline never reaches it: starting a child workflow — a start command, a round trip to confirm it, a
 *       workflow task, a signal back — costs several times the 10ms of work the child exists to do, so
 *       the parent cannot dispatch fast enough to keep 50 of them alive at once. The handover log
 *       tells the story plainly; it reports 0 to 6 children in flight where a full window would read
 *       50.
 *       <p>Rule 4 passes, then, but the window is not what is binding it — the parent's dispatch rate
 *       is. Do not mistake that for the rule being satisfied by accident. The 50 is an upper bound the
 *       pipeline <em>cannot</em> exceed, whatever the worker is doing, because the loop simply will
 *       not issue a 51st start command; the observed 15-to-33 is where a dispatch-bound parent happens
 *       to land underneath it. Compare the earlier strategies, whose peaks were the worker's
 *       {@code maxConcurrentActivityExecutionSize} showing through and so were not bounds at all:
 *       sprint 1 measured 200 twice over, and naive could not manage a stable number — 91, 100 and 144
 *       across three runs of the same benchmark. A noisy number that follows your worker config is a
 *       different kind of thing from a guarantee you wrote down.
 *   <li><b>Rule 3 (history) — fixed, and by a wider margin than any earlier strategy.</b> Measured:
 *       <b>391-406 events</b> per parent run. The parent holds two events per child it starts plus one
 *       signal per completion, and it hands over after starting {@code windowSize} children, so that
 *       figure is the same whether the range is 10,000 records or 10,000,000 — the range only decides
 *       how many runs there are. Every per-record activity event has left the parent entirely.
 *   <li><b>Rules 1 and 2</b> — every record gets exactly one child, and {@code processed} counts
 *       exactly the signals that came back. Both measured at 10,000; getting there took a real bug
 *       fix, described in {@link RecordProcessorWorkflowImpl}.
 * </ul>
 *
 * <p><b>What it costs, measured.</b> The parent is cheap — 391 events a run — but the events did not
 * evaporate; they went into <b>10,000 separate child executions of 16 events each</b>, about 160,000
 * events all told, against the naive workflow's 32,768 in one history. The whole 10,000-record run
 * takes <b>49 seconds run alone, 88 seconds as part of the suite</b>, where sprint 1's took two. That is the trade, and it is the exact inverse
 * of sprint 1's: sprint 1 bought a small history by saturating the warehouse, this buys a protected
 * warehouse and a tiny parent by spending an entire workflow execution — a history, a visibility
 * record, several round trips — on a 10ms write.
 *
 * <p>Which is a poor deal <em>at this granularity</em>, and the honest thing to say so. Per-record
 * child workflows earn their keep when a record's own processing is substantial: several activities,
 * its own retry policy, its own timers, its own failure worth inspecting in the UI. The measurement
 * above is what tells you which situation you are in — a window that cannot fill is the pipeline
 * saying the unit of work is smaller than the machinery around it. Running all four strategies against
 * one scoreboard is how that becomes visible instead of assumed.
 *
 * <p><b>What sprint 2 does not fix.</b> One chain, one window, one parent dispatching serially — and
 * as the 33-against-50 measurement shows, that parent is the bottleneck, not the warehouse. Widening
 * the window will not help, because the window is not full; and it is what rule 4 forbids anyway.
 * What helps is more parents. Sprint 3 runs several of these chains in parallel over disjoint
 * partitions — more lanes, each still throttled — which is exactly how the pattern is documented to be
 * scaled, and it is also the fix for the {@code UnhandledCommand} chatter described below.
 *
 * <p><b>Expect a lot of {@code UnhandledCommand} in the log, and do not go chasing it.</b> A
 * 10,000-record run logs it around 500 times:
 *
 * <pre>
 * io.grpc.StatusRuntimeException: INVALID_ARGUMENT: UnhandledCommand
 * </pre>
 *
 * <p>It is the other half of the continue-as-new race, seen from the parent's side. The parent
 * finishes a workflow task with a continue-as-new command; in the meantime a child signalled; the
 * server refuses the completion because there is now an event the workflow has not seen. The SDK
 * retries the workflow task, the replay delivers the signal, and the handover proceeds with the
 * completion counted. <b>The rejection is the mechanism that keeps the signal from being lost</b>, so
 * a run that logs it is working correctly — which is also why the same run's log shows some lines
 * twice, since a retried task replays from the start.
 *
 * <p>It is noisy at this ratio because one parent continues as new 200 times while 10,000 signals
 * arrive at it, so collisions are frequent. More partitions means fewer signals per parent and less
 * chatter — the same fix as for throughput, and another reason the pattern is meant to be run several
 * chains wide.
 */
@WorkflowImpl(taskQueues = TaskQueues.PIPELINE)
public class SlidingWindowWorkflowImpl implements SlidingWindowWorkflow {

    private static final Logger log = Workflow.getLogger(SlidingWindowWorkflowImpl.class);

    /**
     * Children started and not yet reported: the live width of the window.
     *
     * <p>A field rather than a local in {@link #processRecords} because the signal handler is a
     * separate method, and because a signal can be delivered <em>before</em> the workflow method
     * begins — see the {@code +=} below.
     */
    private int active;

    /** Records confirmed complete across the whole chain. */
    private int processed;

    @Override
    public void recordCompleted(String recordId) {
        active--;
        processed++;
    }

    @Override
    public int processRecords(SlidingWindowInput input) {
        // += and not =. A child that finishes in the gap between the parent's continue-as-new and its
        // successor's first workflow task has its signal buffered and delivered to the handler above
        // before this line ever runs. Assigning would overwrite that decrement, leaking a slot the
        // window never gets back and eventually deadlocking the drain at the end.
        active += input.active();
        processed += input.processedSoFar();

        int windowSize = input.windowSize();
        String parentId = Workflow.getInfo().getWorkflowId();
        int nextIndex = input.nextIndex();

        // Children started by *this* run. Once it reaches windowSize the run has done its share and
        // hands over, which is what keeps history flat.
        int dispatched = 0;

        log.info(
                "Run {} of ~{}: resuming at record {} with {} children already in flight, {} done",
                input.nextIndex() / windowSize + 1,
                input.approximateRunCount(),
                nextIndex,
                active,
                processed);

        while (nextIndex < input.totalRecords()) {
            // Backpressure, and the only thing that bounds this pipeline. On the first run this
            // returns immediately windowSize times over; from then on each pass waits for a child to
            // signal in. Note that it is a condition on `active`, which counts children from earlier
            // runs too — the window is a property of the chain, not of the run.
            Workflow.await(() -> active < windowSize);

            String recordId = RecordIds.of(nextIndex);
            RecordProcessorWorkflow child =
                    Workflow.newChildWorkflowStub(
                            RecordProcessorWorkflow.class,
                            ChildWorkflowOptions.newBuilder()
                                    // Derived from the parent's id and the record, so it is stable
                                    // across replay, unique across the chain, and addressable in the
                                    // UI. The parent id is preserved by continue-as-new, so ids stay
                                    // consistent across runs.
                                    .setWorkflowId(parentId + "/" + recordId)
                                    .setTaskQueue(TaskQueues.PIPELINE)
                                    // The whole reason a child works here: ABANDON lets it outlive the
                                    // run that started it. The default would close it when the parent
                                    // continues as new, which is every run.
                                    .setParentClosePolicy(
                                            ParentClosePolicy.PARENT_CLOSE_POLICY_ABANDON)
                                    .build());

            Async.procedure(child::processRecord, recordId);

            // Block until the child has actually started. This is not bookkeeping pedantry: without
            // it, a run that dispatches its last child and immediately continues as new can close
            // before the StartChildWorkflowExecution command is committed, and that record is simply
            // never processed. Waiting for the execution to exist makes the handover safe.
            Workflow.getWorkflowExecution(child).get();

            nextIndex++;
            dispatched++;
            active++;

            if (dispatched >= windowSize) {
                log.info(
                        "Started {} children this run, handing over at record {} with {} in flight",
                        dispatched,
                        nextIndex,
                        active);
                // Carries `active` forward — the successor cannot see these children any other way.
                Workflow.continueAsNew(input.advance(dispatched, active, processed));
                throw new IllegalStateException("unreachable: continueAsNew never returns normally");
            }
        }

        // The range is exhausted but the window is not empty. Only the final run reaches here, and
        // only it waits for a drain — every earlier run handed its in-flight children to a successor
        // instead, which is precisely why there is no barrier in the middle of the pipeline.
        log.info("All {} children started; draining the last {}", input.totalRecords(), active);
        Workflow.await(() -> active == 0);

        log.info(
                "Window closed: {} records ingested, never more than {} in flight",
                processed,
                windowSize);
        return processed;
    }

    @Override
    public int getProcessedCount() {
        return processed;
    }

    @Override
    public int getInFlightCount() {
        return active;
    }
}
