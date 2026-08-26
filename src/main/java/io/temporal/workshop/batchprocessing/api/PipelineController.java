package io.temporal.workshop.batchprocessing.api;

import io.temporal.api.common.v1.WorkflowExecution;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowOptions;
import io.temporal.client.WorkflowStub;
import io.temporal.workshop.batchprocessing.TaskQueues;
import io.temporal.workshop.batchprocessing.pipeline.BatchIteratorInput;
import io.temporal.workshop.batchprocessing.pipeline.BatchIteratorWorkflow;
import io.temporal.workshop.batchprocessing.pipeline.MapReduceInput;
import io.temporal.workshop.batchprocessing.pipeline.MapReduceWorkflow;
import io.temporal.workshop.batchprocessing.pipeline.NaiveWorkflow;
import io.temporal.workshop.batchprocessing.pipeline.SlidingWindowInput;
import io.temporal.workshop.batchprocessing.pipeline.SlidingWindowWorkflow;
import io.temporal.workshop.batchprocessing.pipeline.FanOutInput;
import io.temporal.workshop.batchprocessing.pipeline.FanOutWorkflow;
import io.temporal.workshop.batchprocessing.warehouse.FakeDataWarehouse;
import jakarta.validation.constraints.Min;
import java.time.Duration;
import org.springframework.http.HttpStatus;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/**
 * Starts pipeline runs by hand, so the fan-out can be watched in the Temporal UI rather than only
 * asserted on in {@code DataPipelineBenchmarkTest}.
 *
 * <p>No separate {@code main} is needed: {@code BatchProcessingApplication} already boots the worker
 * (via {@code spring.temporal.start-workers}) and the auto-configured {@code WorkflowClient} that
 * this controller starts workflows with. The same process is both worker and starter.
 *
 * <pre>{@code
 * temporal server start-dev          # terminal 1
 * ./gradlew bootRun                  # terminal 2 — worker + this endpoint
 * curl -X POST 'localhost:8080/pipeline/runs?records=10000&strategy=naive'
 * curl -X POST 'localhost:8080/pipeline/runs?records=10000&strategy=fan-out&batchSize=500'
 * curl -X POST 'localhost:8080/pipeline/runs?records=10000&strategy=iterator&batchSize=200'
 * curl -X POST 'localhost:8080/pipeline/runs?records=10000&strategy=sliding-window&window=50'
 * curl -X POST 'localhost:8080/pipeline/runs?records=10000&strategy=mapreduce&batchSize=100&window=50'
 * }</pre>
 */
@RestController
@RequestMapping("/pipeline")
@Validated
public class PipelineController {

    private final WorkflowClient workflowClient;
    private final FakeDataWarehouse dataWarehouse;

    PipelineController(WorkflowClient workflowClient, FakeDataWarehouse dataWarehouse) {
        this.workflowClient = workflowClient;
        this.dataWarehouse = dataWarehouse;
    }

    /**
     * Starts a run and returns immediately — a 10,000-record run takes a couple of seconds, and the
     * point is to go look at it while it happens.
     *
     * @param records how many records to ingest
     * @param batchSize records per segment; ignored by {@code naive}, which has no batches at all,
     *     and by {@code sliding-window}, whose runs are bounded by the window instead. Each strategy
     *     falls back to its own default when this is left out, because a batch
     *     that suits a child workflow is not the same as one that suits a continue-as-new run.
     *     Worth turning by hand: drop it towards 1 under {@code fan-out} to watch the parent's
     *     history explode, or raise it under {@code iterator} to find where one run stops fitting
     *     inside the event budget. Under {@code mapreduce} it is the leaf threshold — the same dial
     *     wearing a third hat, deciding how deep the tree has to be to hold the range.
     * @param window how many child workflows may run at once; only {@code sliding-window} and
     *     {@code mapreduce} have a dial for this at all — under every earlier strategy the number is
     *     whatever the worker's activity slots allow. Query {@code getInFlightCount} on a running
     *     execution to watch it hold. Under {@code mapreduce} it is a budget for the <em>whole
     *     tree</em>, divided among the nodes on the way down rather than granted to each of them.
     * @param strategy {@code naive} for one activity per record in a single execution,
     *     {@code fan-out} for one child workflow per batch, {@code iterator} for one
     *     continue-as-new run per batch, {@code sliding-window} for one child workflow per record
     *     with a fixed number of them running at any moment, or {@code mapreduce} for a tree of
     *     executions that splits until the pieces are small, maps at the leaves and sums on the way
     *     back up
     */
    @PostMapping("/runs")
    public RunStarted start(
            @RequestParam(defaultValue = "10000") @Min(0) int records,
            @RequestParam(required = false) @Min(1) Integer batchSize,
            @RequestParam(required = false) @Min(1) Integer window,
            @RequestParam(defaultValue = "fan-out") String strategy) {
        // Every run starts from a clean scoreboard so the reported peak belongs to this run.
        dataWarehouse.reset();

        WorkflowOptions options =
                WorkflowOptions.newBuilder()
                        .setTaskQueue(TaskQueues.PIPELINE)
                        .setWorkflowId(strategy + "-pipeline-" + System.currentTimeMillis())
                        .setWorkflowExecutionTimeout(Duration.ofMinutes(15))
                        .build();

        return switch (strategy) {
            case "naive" -> {
                NaiveWorkflow pipeline =
                        workflowClient.newWorkflowStub(NaiveWorkflow.class, options);
                WorkflowExecution execution =
                        WorkflowClient.start(pipeline::processRecords, records);
                yield new RunStarted(
                        execution.getWorkflowId(), execution.getRunId(), records, 0);
            }
            case "fan-out" -> {
                FanOutInput input =
                        new FanOutInput(
                                records,
                                batchSize == null ? FanOutInput.DEFAULT_BATCH_SIZE : batchSize);
                FanOutWorkflow pipeline =
                        workflowClient.newWorkflowStub(FanOutWorkflow.class, options);
                WorkflowExecution execution = WorkflowClient.start(pipeline::processRecords, input);
                yield new RunStarted(
                        execution.getWorkflowId(),
                        execution.getRunId(),
                        records,
                        input.batchCount());
            }
            case "iterator" -> {
                BatchIteratorInput input =
                        batchSize == null
                                ? BatchIteratorInput.of(records)
                                : BatchIteratorInput.of(records, batchSize);
                BatchIteratorWorkflow pipeline =
                        workflowClient.newWorkflowStub(BatchIteratorWorkflow.class, options);
                WorkflowExecution execution = WorkflowClient.start(pipeline::processRecords, input);
                // The run id below belongs to the first run only; the chain replaces it on every
                // continue-as-new. In the UI, it is this workflow id's run list that tells the story.
                yield new RunStarted(
                        execution.getWorkflowId(),
                        execution.getRunId(),
                        records,
                        input.runCount());
            }
            case "sliding-window" -> {
                SlidingWindowInput input =
                        SlidingWindowInput.of(
                                records,
                                window == null ? SlidingWindowInput.DEFAULT_WINDOW_SIZE : window);
                SlidingWindowWorkflow pipeline =
                        workflowClient.newWorkflowStub(SlidingWindowWorkflow.class, options);
                WorkflowExecution execution = WorkflowClient.start(pipeline::processRecords, input);
                // As with `iterator`, this run id belongs to the first run only. Unlike `iterator`,
                // this one is worth querying *while* it runs: getInFlightCount reports the window
                // and getProcessedCount climbs as children signal in, so rule 4 is observable from
                // outside instead of inferred afterwards. The children are in the UI too, one
                // execution per record, named `<workflowId>/record-000123`.
                yield new RunStarted(
                        execution.getWorkflowId(),
                        execution.getRunId(),
                        records,
                        input.approximateRunCount());
            }
            case "mapreduce" -> {
                MapReduceInput input =
                        MapReduceInput.of(
                                records,
                                batchSize == null
                                        ? MapReduceInput.DEFAULT_LEAF_THRESHOLD
                                        : batchSize,
                                MapReduceInput.DEFAULT_BRANCHING_FACTOR,
                                window == null
                                        ? MapReduceInput.DEFAULT_CONCURRENCY_LIMIT
                                        : window);
                MapReduceWorkflow pipeline =
                        workflowClient.newWorkflowStub(MapReduceWorkflow.class, options);
                WorkflowExecution execution = WorkflowClient.start(pipeline::processRange, input);
                // Worth watching in the UI rather than reading here: the root's child list, and each
                // child's child list, is the tree. `segments` below counts the root's children only,
                // which is the top level of it and not the interesting level.
                yield new RunStarted(
                        execution.getWorkflowId(),
                        execution.getRunId(),
                        records,
                        input.splits() ? input.childCount() : 0);
            }
            default ->
                    throw new ResponseStatusException(
                            HttpStatus.BAD_REQUEST,
                            "unknown strategy '"
                                    + strategy
                                    + "'; expected naive, fan-out, iterator, sliding-window or"
                                    + " mapreduce");
        };
    }

    /** Blocks until the run finishes, then reports it against the warehouse's own counters. */
    @GetMapping("/runs/{workflowId}")
    public RunResult result(@PathVariable String workflowId) {
        WorkflowStub stub = workflowClient.newUntypedWorkflowStub(workflowId);
        int reportedTotal = stub.getResult(Integer.class);
        return new RunResult(
                workflowId,
                reportedTotal,
                dataWarehouse.getTotalProcessed(),
                dataWarehouse.getPeakConcurrency());
    }

    /**
     * @param runId the execution's first run — the {@code iterator} strategy leaves it behind at the
     *     first continue-as-new, so it says where the chain started, not where it is now
     * @param segments how many pieces the work splits into: child workflows for {@code fan-out},
     *     continue-as-new runs for {@code iterator}, the root's immediate children for
     *     {@code mapreduce} — which says nothing about how many executions the tree below them comes
     *     to — and 0 for {@code naive}, which splits into none. Approximate for
     *     {@code sliding-window}, whose final run stops when the range runs out rather than when the
     *     window fills
     */
    public record RunStarted(String workflowId, String runId, int records, int segments) {}

    public record RunResult(
            String workflowId, int reportedTotal, int ingested, int peakConcurrency) {}
}
