package io.temporal.workshop.batchprocessing.pipeline;

/**
 * The iterator's cursor: where the next batch starts, and how much has been ingested so far.
 *
 * <p>This record <em>is</em> the pattern. A workflow that continues-as-new keeps nothing but its
 * input across runs — no fields, no local variables, no history — so every piece of state the next
 * run needs has to be written down here and handed forward. Two of the four components exist purely
 * for that reason:
 *
 * <ul>
 *   <li>{@code nextIndex} is the cursor. Run <i>n</i> processes {@code [nextIndex, nextIndex +
 *       batchSize)} and hands its successor the index just past the end.
 *   <li>{@code processedSoFar} is the running total. The final run returns it, so the workflow's
 *       result covers the whole range and not just the last batch.
 * </ul>
 *
 * <p>It is also small on purpose: it stays a handful of integers regardless of how many records the
 * run covers, so the {@code WorkflowExecutionContinuedAsNew} event that carries it costs the same at
 * 10,000 records as at 10. Shipping the batch's record ids in here instead would put a list in every
 * run's history — the cost the pattern exists to avoid.
 *
 * @param totalRecords size of the whole range, constant for the lifetime of the chain
 * @param batchSize how many records one run handles before continuing as new
 * @param nextIndex index of the first record this run should ingest
 * @param processedSoFar how many records every <em>earlier</em> run ingested between them
 */
public record BatchIteratorInput(
        int totalRecords, int batchSize, int nextIndex, int processedSoFar) {

    /**
     * Records per run.
     *
     * <p>Chosen against the module's 1,000-event budget rather than by taste: one activity costs
     * about three history events (scheduled, started, completed), and the workflow tasks that drive
     * them add some more, so a run of 200 lands comfortably under the limit with room for the
     * bookkeeping. Raise it towards 500 and rule 3 starts failing again — the batch size is the
     * dial the pattern gives you, and it is worth turning in the workshop to see where it breaks.
     */
    public static final int DEFAULT_BATCH_SIZE = 200;

    public BatchIteratorInput {
        if (totalRecords < 0) {
            throw new IllegalArgumentException("totalRecords must not be negative: " + totalRecords);
        }
        if (batchSize < 1) {
            throw new IllegalArgumentException("batchSize must be at least 1: " + batchSize);
        }
        if (nextIndex < 0 || nextIndex > totalRecords) {
            throw new IllegalArgumentException(
                    "nextIndex must be within [0, " + totalRecords + "]: " + nextIndex);
        }
        if (processedSoFar < 0) {
            throw new IllegalArgumentException(
                    "processedSoFar must not be negative: " + processedSoFar);
        }
    }

    /** Cursor for a fresh run over {@code totalRecords} records, using the default batch size. */
    public static BatchIteratorInput of(int totalRecords) {
        return of(totalRecords, DEFAULT_BATCH_SIZE);
    }

    /** Cursor for a fresh run over {@code totalRecords} records, {@code batchSize} at a time. */
    public static BatchIteratorInput of(int totalRecords, int batchSize) {
        return new BatchIteratorInput(totalRecords, batchSize, 0, 0);
    }

    /** How many records are still unclaimed at this cursor. */
    public int remaining() {
        return totalRecords - nextIndex;
    }

    /** Size of the batch starting here — a full one, or whatever is left of the range. */
    public int currentBatchSize() {
        return Math.min(batchSize, remaining());
    }

    /** Whether there is anything left for a run to do; false is the chain's exit condition. */
    public boolean hasMore() {
        return remaining() > 0;
    }

    /** The cursor to continue as new with, once this run has ingested {@code ingested} records. */
    public BatchIteratorInput advance(int ingested) {
        return new BatchIteratorInput(
                totalRecords, batchSize, nextIndex + ingested, processedSoFar + ingested);
    }

    /** Zero-based position of this run in the chain. Useful in logs; never used for control flow. */
    public int runIndex() {
        return nextIndex / batchSize;
    }

    /** How many runs the whole chain will take. */
    public int runCount() {
        return (totalRecords + batchSize - 1) / batchSize;
    }
}
