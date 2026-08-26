package io.temporal.workshop.batchprocessing;

import static org.assertj.core.api.Assertions.assertThat;

import io.temporal.client.WorkflowClient;
import io.temporal.testing.TestWorkflowEnvironment;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

/**
 * Smoke test: the Spring context comes up and the Temporal starter wires a client against the
 * in-process test server (see {@code src/test/resources/application-test.yml}).
 */
@SpringBootTest
@ActiveProfiles("test")
class BatchProcessingApplicationTest {

    @Autowired
    private WorkflowClient workflowClient;

    @Autowired
    private TestWorkflowEnvironment testWorkflowEnvironment;

    @Test
    void contextLoadsWithTemporalTestServer() {
        assertThat(workflowClient).isNotNull();
        assertThat(testWorkflowEnvironment).isNotNull();
        assertThat(workflowClient.getOptions().getNamespace()).isEqualTo("default");
    }
}
