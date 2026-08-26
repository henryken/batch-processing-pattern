package io.temporal.workshop.batchprocessing.warehouse;

import java.util.concurrent.atomic.AtomicInteger;
import org.springframework.stereotype.Service;

/**
 * Stand-in for the downstream system a data pipeline writes into.
 *
 * <p>It is deliberately instrumented rather than merely functional: besides counting the records it
 * ingested, it records the highest number of requests that were ever in flight at the same moment.
 * That peak is what turns "my pipeline hammers the warehouse" from a hand-wave into an assertion.
 *
 * <p>Activities run on the worker's thread pool, so every field here is touched concurrently.
 */
@Service
public class FakeDataWarehouse {

    private final AtomicInteger totalProcessed = new AtomicInteger(0);
    private final AtomicInteger currentConcurrentRequests = new AtomicInteger(0);
    private int peakConcurrency = 0;

    public void ingestRecord(String recordId) throws InterruptedException {
        int concurrent = currentConcurrentRequests.incrementAndGet();

        // Track the highest concurrency we ever hit.
        synchronized (this) {
            if (concurrent > peakConcurrency) {
                peakConcurrency = concurrent;
            }
        }

        // Simulate work.
        Thread.sleep(10);
        totalProcessed.incrementAndGet();
        currentConcurrentRequests.decrementAndGet();
    }

    public int getTotalProcessed() {
        return totalProcessed.get();
    }

    public synchronized int getPeakConcurrency() {
        return peakConcurrency;
    }

    public synchronized void reset() {
        totalProcessed.set(0);
        currentConcurrentRequests.set(0);
        peakConcurrency = 0;
    }
}
