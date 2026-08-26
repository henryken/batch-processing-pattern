package io.temporal.workshop.batchprocessing.pipeline;

/**
 * Input to {@link PipelineWorkflow}.
 *
 * @param totalRecords how many records the run should ingest
 * @param batchSize how many records each child workflow is handed; this is the single knob that
 *     decides the parent's fan-out width, so {@code batchSize = 1} degenerates into "one child
 *     workflow per record" and buries the parent's history under 10,000 child executions
 */
public record PipelineInput(int totalRecords, int batchSize) {

    /** Batch size used by the workshop baseline: 10,000 records become 20 child workflows. */
    public static final int DEFAULT_BATCH_SIZE = 500;

    public PipelineInput {
        if (totalRecords < 0) {
            throw new IllegalArgumentException("totalRecords must not be negative: " + totalRecords);
        }
        if (batchSize < 1) {
            throw new IllegalArgumentException("batchSize must be at least 1: " + batchSize);
        }
    }

    public static PipelineInput of(int totalRecords) {
        return new PipelineInput(totalRecords, DEFAULT_BATCH_SIZE);
    }

    /** Number of child workflows the parent will fan out to. */
    public int batchCount() {
        return (totalRecords + batchSize - 1) / batchSize;
    }
}
