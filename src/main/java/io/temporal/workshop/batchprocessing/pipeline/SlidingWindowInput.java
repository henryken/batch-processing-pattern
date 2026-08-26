package io.temporal.workshop.batchprocessing.pipeline;

/**
 * Everything the next run of the window needs to know, and nothing else.
 *
 * <p>Three of these five fields are the ordinary continue-as-new cursor, already familiar from
 * {@link BatchIteratorInput}: how big the range is, where to resume, how much is done. The fourth is
 * the one this pattern could not work without.
 *
 * <p><b>{@code active} is the handover.</b> When the parent continues as new it has {@code
 * windowSize} children still running, started by a run that no longer exists. The successor holds no
 * promises for them and will never see their completion events; all it will ever get is a signal
 * apiece. So it has to be <em>told</em> how many such signals are still owed to it, or it cannot tell
 * "the window is full, wait" from "the window is empty, start more" — and it would either stall
 * forever waiting for children it does not know about, or blow straight past the window by refilling
 * slots that were never free. Carrying {@code active} is what makes the window slide across the run
 * boundary rather than resetting at it.
 *
 * <p><b>What is deliberately not here: the record ids.</b> The pattern as documented carries a
 * {@code List<String> recordIds} through every run. At this module's scale that list is 10,000
 * strings, re-serialised into the input of all ~200 runs in the chain, which is precisely the cost
 * continue-as-new exists to avoid — and the pattern's own guidance says to keep the payload minimal.
 * So the range is described by two integers and each id is derived on demand with
 * {@link RecordIds#of(int)}, deterministically and identically on every replay. A real pipeline whose
 * ids come out of a database rather than a formula would page them in with an activity per run, and
 * still not carry them in the input.
 *
 * @param totalRecords size of the whole range, constant for the lifetime of the chain
 * @param windowSize how many children may be running at once — the throttle
 * @param nextIndex index of the first record no child has been started for yet
 * @param active children already running that this run must expect signals from
 * @param processedSoFar how many records had been confirmed complete when this run began
 */
public record SlidingWindowInput(
        int totalRecords, int windowSize, int nextIndex, int active, int processedSoFar) {

    /**
     * Children in flight at once — the one dial this pattern has.
     *
     * <p>This is rule 4's threshold, verbatim: the rule says the warehouse must never see more than
     * 50 concurrent requests, one child holds one activity, so 50 children can be at most 50 requests.
     * Note "at most" — this is a ceiling the pipeline cannot breach, not a level it will sit at. The
     * benchmark actually measures a peak of 15 to 33, because starting a child costs more than the
     * 10ms of work inside it and the parent never manages to keep 50 alive at once; see
     * {@link SlidingWindowWorkflowImpl}. The earlier strategies' peaks were never chosen at all —
     * they were the worker's {@code maxConcurrentActivityExecutionSize} showing through, which is why
     * they moved between runs and why they moved when the worker moved.
     *
     * <p>The pattern's guidance suggests 50-200 as a starting range, and notes the real ceiling: every
     * running child counts against the parent's 2,000 pending-child limit, the same class of limit
     * that stops {@link NaiveWorkflowImpl} outright. A window is not just polite to the warehouse, it
     * is what keeps the parent inside the server's own bounds.
     */
    public static final int DEFAULT_WINDOW_SIZE = 50;

    public SlidingWindowInput {
        if (totalRecords < 0) {
            throw new IllegalArgumentException("totalRecords must not be negative: " + totalRecords);
        }
        if (windowSize < 1) {
            throw new IllegalArgumentException("windowSize must be at least 1: " + windowSize);
        }
        if (nextIndex < 0 || nextIndex > totalRecords) {
            throw new IllegalArgumentException(
                    "nextIndex must be within [0, " + totalRecords + "]: " + nextIndex);
        }
        if (active < 0) {
            throw new IllegalArgumentException("active must not be negative: " + active);
        }
        if (processedSoFar < 0) {
            throw new IllegalArgumentException(
                    "processedSoFar must not be negative: " + processedSoFar);
        }
    }

    /** Cursor for a fresh chain over {@code totalRecords} records, using the default window. */
    public static SlidingWindowInput of(int totalRecords) {
        return of(totalRecords, DEFAULT_WINDOW_SIZE);
    }

    /** Cursor for a fresh chain with the window set explicitly. */
    public static SlidingWindowInput of(int totalRecords, int windowSize) {
        return new SlidingWindowInput(totalRecords, windowSize, 0, 0, 0);
    }

    /** Whether any record still has no child started for it. */
    public boolean hasMore() {
        return nextIndex < totalRecords;
    }

    /**
     * The cursor to continue as new with: {@code dispatched} more children started, {@code
     * stillRunning} of them (plus any strays from earlier runs) yet to report, {@code confirmed}
     * records done.
     */
    public SlidingWindowInput advance(int dispatched, int stillRunning, int confirmed) {
        return new SlidingWindowInput(
                totalRecords, windowSize, nextIndex + dispatched, stillRunning, confirmed);
    }

    /**
     * How many runs the chain will take, give or take.
     *
     * <p>Approximate on purpose: a run ends after it has <em>started</em> {@code windowSize} children,
     * so the arithmetic is exact for every run but the last, which stops when the range runs out and
     * then waits for the window to drain. Logging only; never control flow.
     */
    public int approximateRunCount() {
        return (totalRecords + windowSize - 1) / windowSize;
    }
}
