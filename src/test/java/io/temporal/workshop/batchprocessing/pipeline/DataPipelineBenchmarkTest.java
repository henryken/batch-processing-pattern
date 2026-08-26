package io.temporal.workshop.batchprocessing.pipeline;

import com.google.protobuf.ByteString;
import io.temporal.api.common.v1.WorkflowExecution;
import io.temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryRequest;
import io.temporal.api.workflowservice.v1.GetWorkflowExecutionHistoryResponse;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowOptions;
import io.temporal.client.WorkflowStub;
import io.temporal.workshop.batchprocessing.TaskQueues;
import io.temporal.workshop.batchprocessing.warehouse.FakeDataWarehouse;
import java.time.Duration;
import org.assertj.core.api.SoftAssertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

/**
 * The workshop scoreboard. Each strategy ingests 10,000 records and is scored against four rules:
 *
 * <ol>
 *   <li><b>Data integrity</b> — every record reached the warehouse exactly once;
 *   <li><b>Aggregation</b> — the workflow's return value agrees with what the warehouse saw;
 *   <li><b>History limit</b> — the started execution stays under 1,000 history events;
 *   <li><b>Throttling</b> — the warehouse never saw more than 50 concurrent requests.
 * </ol>
 *
 * <p>Rules are scored softly, so a run reports every rule it broke rather than stopping at the
 * first. Both strategies here are expected to break rules — that is what the later sprints fix:
 *
 * <ul>
 *   <li>{@link NaivePipelineWorkflow} breaks rules 3 and 4;
 *   <li>{@link PipelineWorkflow} (fan-out to children) breaks rule 4, and only passes rule 3
 *       because the events moved into its children rather than going away;
 *   <li>{@link BatchIteratorWorkflow} (continue-as-new per batch) breaks only rule 4, and passes
 *       rule 3 outright — its events are not somewhere else, they are in a different run.
 * </ul>
 */
@SpringBootTest
@ActiveProfiles("test")
class DataPipelineBenchmarkTest {

    private static final Logger log = LoggerFactory.getLogger(DataPipelineBenchmarkTest.class);

    private static final int TOTAL_RECORDS = 10_000;
    private static final int MAX_HISTORY_EVENTS = 1_000;
    private static final int MAX_CONCURRENCY = 50;

    @Autowired
    private WorkflowClient workflowClient;

    @Autowired
    private FakeDataWarehouse dataWarehouse;

    @BeforeEach
    void resetWarehouse() {
        dataWarehouse.reset();
    }

    /** Baseline: one workflow, one activity per record, nothing bounding the loop. */
    @Test
    void naiveOneActivityPerRecord() {
        NaivePipelineWorkflow pipeline =
                workflowClient.newWorkflowStub(
                        NaivePipelineWorkflow.class, options("data-pipeline-naive"));

        long startedAt = System.nanoTime();
        WorkflowExecution execution = WorkflowClient.start(pipeline::processRecords, TOTAL_RECORDS);
        int reportedTotal = WorkflowStub.fromTyped(pipeline).getResult(Integer.class);

        score("naive (one activity per record)", execution, reportedTotal, since(startedAt));
    }

    /** Fan-out: the parent delegates batches to child workflows and sums what they report. */
    @Test
    void fanOutWithChildWorkflows() {
        PipelineInput input = PipelineInput.of(TOTAL_RECORDS);
        PipelineWorkflow pipeline =
                workflowClient.newWorkflowStub(
                        PipelineWorkflow.class, options("data-pipeline-fan-out"));

        long startedAt = System.nanoTime();
        WorkflowExecution execution = WorkflowClient.start(pipeline::processRecords, input);
        int reportedTotal = WorkflowStub.fromTyped(pipeline).getResult(Integer.class);

        Duration elapsed = since(startedAt);

        // Logged before scoring, because score() throws once the soft assertions are evaluated:
        // Rule 3 passing there is not the whole story, since the events did not disappear, they moved.
        log.info(
                "  diagnostic: one child's history = {} events — the parent is only small because"
                        + " the events moved down here, not away",
                countHistoryEvents(
                        WorkflowExecution.newBuilder()
                                .setWorkflowId(execution.getWorkflowId() + "/batch-0")
                                .build()));

        score("fan-out (" + input.batchCount() + " child workflows)", execution, reportedTotal, elapsed);
    }

    /** Batch Iterator: one batch per run, continuing as new until the range is exhausted. */
    @Test
    void batchIteratorWithContinueAsNew() {
        BatchIteratorInput input = BatchIteratorInput.of(TOTAL_RECORDS);
        BatchIteratorWorkflow pipeline =
                workflowClient.newWorkflowStub(
                        BatchIteratorWorkflow.class, options("data-pipeline-iterator"));

        long startedAt = System.nanoTime();
        WorkflowExecution execution = WorkflowClient.start(pipeline::processRecords, input);

        // getResult follows the continue-as-new chain to its end, so this one call spans every run
        // and hands back the last one's total. The caller never learns the chain existed.
        int reportedTotal = WorkflowStub.fromTyped(pipeline).getResult(Integer.class);

        Duration elapsed = since(startedAt);

        // `execution` still carries the *first* run's id, so rule 3 below scores that run alone.
        // Unlike the fan-out diagnostic above, that is the whole story: the events rule 3 does not
        // see belong to later runs that cost exactly the same, not to a child hiding the total.
        log.info(
                "  diagnostic: {} runs of {} records — the range decides how many runs there are,"
                        + " never how large one gets",
                input.runCount(),
                input.batchSize());

        score(
                "batch iterator (" + input.runCount() + " continue-as-new runs)",
                execution,
                reportedTotal,
                elapsed);
    }

    /** Logs the four measurements, then asserts all four rules softly. */
    private void score(
            String strategy, WorkflowExecution execution, int reportedTotal, Duration elapsed) {
        int historyEvents = countHistoryEvents(execution);
        int ingested = dataWarehouse.getTotalProcessed();
        int peakConcurrency = dataWarehouse.getPeakConcurrency();

        log.info(
                """
                {}: {} records in {}
                  Rule 1 (integrity)   ingested         = {} (want {})
                  Rule 2 (aggregation) workflow said    = {} (want {})
                  Rule 3 (history)     events           = {} (want < {})
                  Rule 4 (throttling)  peak concurrency = {} (want <= {})""",
                strategy,
                TOTAL_RECORDS,
                elapsed,
                ingested,
                TOTAL_RECORDS,
                reportedTotal,
                ingested,
                historyEvents,
                MAX_HISTORY_EVENTS,
                peakConcurrency,
                MAX_CONCURRENCY);

        SoftAssertions.assertSoftly(
                rules -> {
                    rules.assertThat(ingested)
                            .as("Rule 1 (data integrity): every record ingested exactly once")
                            .isEqualTo(TOTAL_RECORDS);
                    rules.assertThat(reportedTotal)
                            .as("Rule 2 (aggregation): workflow result matches the warehouse")
                            .isEqualTo(ingested);
                    rules.assertThat(historyEvents)
                            .as("Rule 3 (history limit): history stays small")
                            .isLessThan(MAX_HISTORY_EVENTS);
                    rules.assertThat(peakConcurrency)
                            .as("Rule 4 (throttling): warehouse never overwhelmed")
                            .isLessThanOrEqualTo(MAX_CONCURRENCY);
                });
    }

    private WorkflowOptions options(String workflowId) {
        return WorkflowOptions.newBuilder()
                .setTaskQueue(TaskQueues.PIPELINE)
                .setWorkflowId(workflowId)
                .setWorkflowExecutionTimeout(Duration.ofMinutes(15))
                .build();
    }

    private static Duration since(long startedAtNanos) {
        return Duration.ofNanos(System.nanoTime() - startedAtNanos);
    }

    /**
     * Counts every event in an execution's history, following {@code nextPageToken} to the end.
     *
     * <p>Paging matters here: a single response caps out well below the histories this module is
     * about, so counting one page would flatter exactly the runs the module is trying to catch.
     */
    private int countHistoryEvents(WorkflowExecution execution) {
        String namespace = workflowClient.getOptions().getNamespace();
        ByteString pageToken = ByteString.EMPTY;
        int events = 0;
        do {
            GetWorkflowExecutionHistoryResponse response =
                    workflowClient
                            .getWorkflowServiceStubs()
                            .blockingStub()
                            .getWorkflowExecutionHistory(
                                    GetWorkflowExecutionHistoryRequest.newBuilder()
                                            .setNamespace(namespace)
                                            .setExecution(execution)
                                            .setNextPageToken(pageToken)
                                            .build());
            events += response.getHistory().getEventsCount();
            pageToken = response.getNextPageToken();
        } while (!pageToken.isEmpty());
        return events;
    }
}
