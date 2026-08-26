package io.temporal.workshop.batchprocessing.logging;

import ch.qos.logback.classic.pattern.ClassicConverter;
import ch.qos.logback.classic.spi.ILoggingEvent;
import java.util.Map;
import org.springframework.boot.ansi.AnsiColor;
import org.springframework.boot.ansi.AnsiOutput;

/**
 * Logback converter that prefixes each log line with the Temporal execution it came from, colour
 * coded so a workshop audience can tell the three kinds of line apart at a glance:
 *
 * <pre>
 *   cyan     [wf transfer-1]              workflow code
 *   green    [act Deposit transfer-1]     an activity, first attempt
 *   yellow   [act Deposit #3 transfer-1]  an activity being retried — the interesting one
 * </pre>
 *
 * <p>Nothing is printed for lines with no Temporal context (Spring startup, HTTP requests), so the
 * tag itself marks out the parts of the log the workshop is about.
 *
 * <p>The values come from MDC, which the SDK populates around every workflow task and activity task
 * — see {@code io.temporal.internal.logging.LoggerTag}. Registered as {@code %temporalContext} in
 * {@code logback-spring.xml}.
 */
public class TemporalContextConverter extends ClassicConverter {

    /** MDC keys set by the SDK's workflow and activity workers. */
    private static final String WORKFLOW_ID = "WorkflowId";

    private static final String ACTIVITY_TYPE = "ActivityType";
    private static final String ATTEMPT = "Attempt";

    /** Workflow ids are long enough to wreck a log line; keep the readable head. */
    private static final int MAX_ID_LENGTH = 24;

    @Override
    public String convert(ILoggingEvent event) {
        Map<String, String> mdc = event.getMDCPropertyMap();
        String workflowId = mdc.get(WORKFLOW_ID);
        if (workflowId == null || workflowId.isBlank()) {
            return "";
        }

        String id = shorten(workflowId);
        String activityType = mdc.get(ACTIVITY_TYPE);
        if (activityType == null) {
            return tag(AnsiColor.CYAN, "wf " + id);
        }

        int attempt = attempt(mdc.get(ATTEMPT));
        String retry = attempt > 1 ? " #" + attempt : "";
        // A retry is the thing you want to spot from the back of the room.
        return tag(attempt > 1 ? AnsiColor.YELLOW : AnsiColor.GREEN, "act " + activityType + retry + " " + id);
    }

    /** Leading space lives here so the pattern stays clean when there is no context to print. */
    private static String tag(AnsiColor colour, String text) {
        // AnsiOutput honours spring.output.ansi.enabled, so piping to a file stays readable.
        return " " + AnsiOutput.toString(colour, "[" + text + "]");
    }

    private static String shorten(String workflowId) {
        return workflowId.length() <= MAX_ID_LENGTH
                ? workflowId
                : workflowId.substring(0, MAX_ID_LENGTH - 1) + "…";
    }

    private static int attempt(String value) {
        if (value == null) {
            return 1;
        }
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException e) {
            return 1;
        }
    }
}
