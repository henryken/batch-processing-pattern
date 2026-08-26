package io.temporal.workshop.batchprocessing.pipeline;

/**
 * Input to {@link BatchWorkflow}: a half-open slice {@code [startIndex, startIndex + size)} of the
 * parent's record range.
 *
 * @param startIndex index of the first record in this batch
 * @param size how many records this batch covers
 */
public record BatchInput(int startIndex, int size) {

    public BatchInput {
        if (startIndex < 0) {
            throw new IllegalArgumentException("startIndex must not be negative: " + startIndex);
        }
        if (size < 0) {
            throw new IllegalArgumentException("size must not be negative: " + size);
        }
    }
}
