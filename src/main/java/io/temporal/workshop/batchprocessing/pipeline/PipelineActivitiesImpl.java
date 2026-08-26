package io.temporal.workshop.batchprocessing.pipeline;

import io.temporal.activity.Activity;
import io.temporal.spring.boot.ActivityImpl;
import io.temporal.workshop.batchprocessing.TaskQueues;
import io.temporal.workshop.batchprocessing.warehouse.FakeDataWarehouse;
import org.springframework.stereotype.Component;

/**
 * Spring bean picked up by {@code workers-auto-discovery} and registered on the pipeline worker.
 *
 * <p>Because it is a bean, the activity can be constructor-injected with the warehouse — which is
 * also what lets the benchmark test read the counters back out afterwards.
 */
@Component
@ActivityImpl(taskQueues = TaskQueues.PIPELINE)
public class PipelineActivitiesImpl implements PipelineActivities {

    private final FakeDataWarehouse dataWarehouse;

    PipelineActivitiesImpl(FakeDataWarehouse dataWarehouse) {
        this.dataWarehouse = dataWarehouse;
    }

    @Override
    public void ingestRecord(String recordId) {
        try {
            dataWarehouse.ingestRecord(recordId);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw Activity.wrap(e);
        }
    }
}
