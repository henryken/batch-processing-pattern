package io.temporal.workshop.batchprocessing;

/**
 * Task queue names shared between the workflow/activity implementations and the tests.
 *
 * <p>These must be compile-time constants so they can be referenced from the {@code @WorkflowImpl}
 * and {@code @ActivityImpl} annotations that the Spring starter scans for.
 */
public final class TaskQueues {

    /** Everything in the data pipeline module — parent, children and activities — shares one queue. */
    public static final String PIPELINE = "data-pipeline";

    private TaskQueues() {}
}
