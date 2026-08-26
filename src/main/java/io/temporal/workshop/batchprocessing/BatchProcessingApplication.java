package io.temporal.workshop.batchprocessing;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Entry point for the Batch Processing workshop.
 *
 * <p>The {@code temporal-spring-boot-starter} auto-configures the {@code WorkflowClient} and a
 * {@code WorkerFactory} from the {@code spring.temporal.*} properties in {@code application.yml}.
 * Workflow implementations annotated with {@code @WorkflowImpl} and activity beans annotated with
 * {@code @ActivityImpl} are discovered and registered on the workers automatically.
 */
@SpringBootApplication
public class BatchProcessingApplication {

    public static void main(String[] args) {
        SpringApplication.run(BatchProcessingApplication.class, args);
    }
}
