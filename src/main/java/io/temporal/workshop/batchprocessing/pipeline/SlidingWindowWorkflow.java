package io.temporal.workshop.batchprocessing.pipeline;

import io.temporal.workflow.QueryMethod;
import io.temporal.workflow.SignalMethod;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;

/**
 * The Sliding Window: keep exactly {@code windowSize} child workflows running at all times, starting
 * a replacement the moment one reports in.
 *
 * <p>Where {@link BatchIteratorWorkflow} processes a page at a time and is therefore limited by the
 * slowest record in each page, and {@link FanOutWorkflow} starts everything at once and is limited by
 * what the downstream system can survive, this holds a constant number in flight: bounded
 * concurrency, but full throughput within that bound, and no barrier anywhere.
 *
 * @see SlidingWindowWorkflowImpl
 * @see RecordProcessorWorkflow
 */
@WorkflowInterface
public interface SlidingWindowWorkflow {

    /**
     * Name of the completion signal, shared with the child that sends it.
     *
     * <p>Spelled out as a constant rather than left to {@code @SignalMethod}'s default because
     * {@link RecordProcessorWorkflowImpl} signals through an <em>untyped</em> stub, so this string —
     * not the Java method — is the actual contract between the two workflows. A rename of
     * {@link #recordCompleted} alone would compile perfectly and silently strand every child's report.
     */
    String COMPLETION_SIGNAL = "recordCompleted";

    /**
     * Ingests the records described by {@code input}, holding the window full throughout.
     *
     * @return the number of records the whole chain ingested — not just the runs this one saw
     */
    @WorkflowMethod
    int processRecords(SlidingWindowInput input);

    /**
     * A child reporting that its record is done, which frees the slot that lets the next one start.
     *
     * <p>This exists because the parent cannot wait for its own children. Continuing as new while
     * children are still running means the successor holds no promises for them — see
     * {@link RecordProcessorWorkflowImpl} — so completion has to arrive as a message rather than as
     * a resolved promise. That single constraint is what turns the sliding window from a loop into a
     * protocol.
     *
     * @param recordId the record that finished; carried for logging and traceability, not needed for
     *     the bookkeeping, which only counts
     */
    @SignalMethod(name = COMPLETION_SIGNAL)
    void recordCompleted(String recordId);

    /**
     * Records ingested so far across the whole chain.
     *
     * <p>Unlike the other strategies' equivalents this is genuinely live rather than a total assembled
     * at the end: it is driven by children signalling in, so querying it repeatedly during a run
     * watches the batch actually progress.
     */
    @QueryMethod
    int getProcessedCount();

    /**
     * Children running right now — the window itself, observable from outside.
     *
     * <pre>{@code
     * temporal workflow query --workflow-id sliding-window-pipeline-... --type getInFlightCount
     * }</pre>
     *
     * <p>Read it as a ceiling being respected, not a target being hit. Against this module's 10ms
     * writes it hovers well below {@code windowSize} — the parent cannot start children as fast as
     * they finish — and the benchmark's peak lands between 15 and 33 against a window of 50. A reading that
     * <em>exceeds</em> {@code windowSize} would mean the loop has lost a slot; a reading below it
     * usually means the unit of work is smaller than the cost of the child wrapped around it.
     */
    @QueryMethod
    int getInFlightCount();
}
