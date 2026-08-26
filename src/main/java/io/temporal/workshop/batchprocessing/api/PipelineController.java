package io.temporal.workshop.batchprocessing.api;

import io.temporal.api.common.v1.WorkflowExecution;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowOptions;
import io.temporal.client.WorkflowStub;
import io.temporal.workshop.batchprocessing.TaskQueues;
import io.temporal.workshop.batchprocessing.pipeline.BatchIteratorInput;
import io.temporal.workshop.batchprocessing.pipeline.BatchIteratorWorkflow;
import io.temporal.workshop.batchprocessing.pipeline.NaivePipelineWorkflow;
import io.temporal.workshop.batchprocessing.pipeline.PipelineInput;
import io.temporal.workshop.batchprocessing.pipeline.PipelineWorkflow;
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
     * @param batchSize records per segment; ignored by the naive strategy, which has no batches at
     *     all. Each strategy falls back to its own default when this is left out, because a batch
     *     that suits a child workflow is not the same as one that suits a continue-as-new run.
     *     Worth turning by hand: drop it towards 1 under {@code fan-out} to watch the parent's
     *     history explode, or raise it under {@code iterator} to find where one run stops fitting
     *     inside the event budget.
     * @param strategy {@code naive} for one activity per record in a single execution,
     *     {@code fan-out} for one child workflow per batch, or {@code iterator} for one
     *     continue-as-new run per batch
     */
    @PostMapping("/runs")
    public RunStarted start(
            @RequestParam(defaultValue = "10000") @Min(0) int records,
            @RequestParam(required = false) @Min(1) Integer batchSize,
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
                NaivePipelineWorkflow pipeline =
                        workflowClient.newWorkflowStub(NaivePipelineWorkflow.class, options);
                WorkflowExecution execution =
                        WorkflowClient.start(pipeline::processRecords, records);
                yield new RunStarted(
                        execution.getWorkflowId(), execution.getRunId(), records, 0);
            }
            case "fan-out" -> {
                PipelineInput input =
                        new PipelineInput(
                                records,
                                batchSize == null ? PipelineInput.DEFAULT_BATCH_SIZE : batchSize);
                PipelineWorkflow pipeline =
                        workflowClient.newWorkflowStub(PipelineWorkflow.class, options);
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
            default ->
                    throw new ResponseStatusException(
                            HttpStatus.BAD_REQUEST,
                            "unknown strategy '"
                                    + strategy
                                    + "'; expected naive, fan-out or iterator");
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
     *     continue-as-new runs for {@code iterator}, and 0 for {@code naive}, which splits into none
     */
    public record RunStarted(String workflowId, String runId, int records, int segments) {}

    public record RunResult(
            String workflowId, int reportedTotal, int ingested, int peakConcurrency) {}
}
