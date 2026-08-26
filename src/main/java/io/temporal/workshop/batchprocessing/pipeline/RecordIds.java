package io.temporal.workshop.batchprocessing.pipeline;

/**
 * Turns a record's ordinal position in the run into its identifier.
 *
 * <p>Deriving ids from an index rather than shipping a {@code List<String>} of 10,000 of them keeps
 * workflow inputs — and therefore history payloads — tiny. It is also deterministic, so it is safe
 * to call from workflow code during replay.
 */
public final class RecordIds {

    public static String of(int index) {
        return String.format("record-%06d", index);
    }

    private RecordIds() {}
}
