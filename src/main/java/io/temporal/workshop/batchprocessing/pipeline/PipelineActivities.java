package io.temporal.workshop.batchprocessing.pipeline;

import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityMethod;

/** The pipeline's only side effect: writing one record into the downstream warehouse. */
@ActivityInterface
public interface PipelineActivities {

    @ActivityMethod
    void ingestRecord(String recordId);
}
