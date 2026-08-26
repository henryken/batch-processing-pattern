package io.temporal.workshop.batchprocessing.pipeline;

import io.temporal.failure.ApplicationFailure;
import io.temporal.spring.boot.WorkflowImpl;
import io.temporal.workflow.Async;
import io.temporal.workflow.ChildWorkflowOptions;
import io.temporal.workflow.Promise;
import io.temporal.workflow.Workflow;
import io.temporal.workshop.batchprocessing.TaskQueues;
import java.util.ArrayList;
import java.util.List;
import org.slf4j.Logger;

/**
 * Sprint 3. Every earlier sprint answered "what bounds this loop?" with a number. This one answers
 * with a shape.
 *
 * <p>Sprint 2 arrived at a pipeline that passes all four rules and named its own remaining problem:
 * one chain, one window, fifty records in flight for the entire pipeline. Every completion is
 * funnelled through one execution's workflow tasks, so the window is a genuine throttle and also a
 * ceiling — widening it asks a single execution, driven by one worker at a time, to dispatch and be
 * signalled by more and more work. Sprint 2's closing note is this sprint's brief: run several
 * throttled lanes over disjoint partitions instead of one. A tree is that, generalised. The
 * partitions are the leaves, and the levels above them exist so that no execution has to know how
 * many there are.
 *
 * <h2>The two halves</h2>
 *
 * <p>A Node either splits or spends. If its range is larger than {@code leafThreshold} it starts Node
 * children of the same type; if not, it starts one {@link LeafWorkflow} per record. Which one happens
 * is decided by {@link MapReduceInput#splits()} and nothing else, so the tree builds itself: the root
 * splits because 10,000 records is more than a leaf threshold, each child splits again for the same
 * reason, and three levels down a node of ten records starts ten leaves. No level of the tree is
 * written down anywhere in this file.
 *
 * <p>Both kinds of child report the same way — a {@code nodeResult} signal carrying a count — so the
 * loop below does not branch on which it started. That is the reduce half, and it is why the tree can
 * be arbitrarily deep without the aggregation code knowing.
 *
 * <h2>Following the pattern, and the one place this departs from it</h2>
 *
 * <p>This is the canonical MapReduce Tree: recursive Node split, one Leaf workflow per record, all
 * side effects in the leaves so that a retried Node cannot write twice, results signalled up rather
 * than returned, and a {@link MapReduceInput#MAX_DEPTH} guard against runaway fan-out.
 *
 * <p>The departure is <b>rule 4</b>. The pattern as published is explicitly a maximum-throughput one
 * with no rate control, and its own notes warn about the thundering herd: at 10,000 records every
 * leaf activity would start at nearly the same moment. That is exactly what this module's fourth rule
 * forbids, so a concurrency budget is added at the root and <em>divided</em> — not copied — as it
 * descends. Copying it would be the bug worth understanding: fifty per node across a thousand
 * leaf-parents is fifty thousand in flight, not fifty. The arithmetic that keeps this honest is one
 * line, and it is proved rather than measured in {@code MapReduceInputTest}.
 *
 * <h2>Against the four rules</h2>
 *
 * <ul>
 *   <li><b>Rule 3 (history) — fixed everywhere, not just where the rule looks.</b> Measured at 10,000
 *       records, walking the tree from the root to a leaf: <b>101 → 113 → 125 → 110 → 16 events</b>.
 *       That flatness is the whole claim. Compare {@link FanOutWorkflowImpl}, which also produced a
 *       small parent — 128 events — and whose benchmark then had to admit, by counting a child at
 *       1,808, that the events had merely moved. Here there is nowhere for them to hide: a Node's
 *       history holds a couple of events per child it starts plus one signal per child that reports,
 *       and no node has more than {@code branchingFactor} or {@code leafThreshold} children.
 *   <li><b>Rule 4 (throttling) — held by construction, and with room to spare.</b> Measured peak: 26
 *       against a budget of 50. The budget bounds <em>leaves in flight</em>, and a leaf is a whole
 *       workflow execution of which the activity is only a slice — so the warehouse sees at most the
 *       budget and in practice rather less, the gap being start-up and the signal's trip home. Note
 *       which direction that error runs: sprint 2's tight chain lands on exactly 50, and this tree
 *       comes in under it, because each replacement leaf has to be triggered by a signal climbing one
 *       level and a start descending one. Depth costs utilisation. It is the ceiling that is
 *       guaranteed, never the floor.
 *   <li><b>Rules 1 and 2</b> — every record gets exactly one leaf, every leaf signals exactly once,
 *       and a node returns what it was signalled. Aggregation is not bolted on here the way it is in
 *       a flat fan-out; it is the reduce path.
 * </ul>
 *
 * <h2>What it costs</h2>
 *
 * <p>Eleven thousand workflow executions for ten thousand records. That is the pattern's real price
 * and it is the same trade sprint 2 made, one level up: a leaf per record buys per-record retries,
 * per-record history and per-record visibility, and costs a whole execution for a 10ms write. The
 * pattern's own guidance is to call the activity from the Node instead when those properties are not
 * needed — which would collapse this tree to about a hundred executions and is worth doing in the
 * workshop to see the difference. It is kept per-record here because that is the pattern as
 * published, and because running all four strategies against one scoreboard is more useful than
 * running the cheapest version of each.
 *
 * <p>Nor is it faster at a fixed budget — it is markedly slower. Measured: <b>75 seconds</b> for
 * 10,000 records, against sprint 2's few, for the reason above: eleven thousand executions and a
 * signal path four levels long, all spending a budget of 50 that the arrangement cannot even keep
 * full. Benchmarking the tree at a fixed budget and concluding it was pointless is the trap, because
 * the budget is the independent variable, not the constant. Sprint 2 at a window of 500 asks one
 * execution to absorb 500 signals, and one execution is one task lane; the tree at 500 spreads them
 * over a thousand leaf-parents with a lane each. The tree is what makes the number raisable, and this
 * benchmark deliberately does not raise it — every strategy is scored at the same 50 so that the
 * scoreboard compares shapes rather than settings.
 *
 * <p>All the figures above come from running this test on its own. Run inside the full suite it comes
 * out at three minutes with a peak of 5, because eleven thousand live executions compete for the
 * worker's workflow cache with whatever the previous strategies left behind. Both numbers are real
 * and the difference is the point: this is the strategy most sensitive to how much worker it is given,
 * which is the flip side of being the one that can use the most.
 */
@WorkflowImpl(taskQueues = TaskQueues.PIPELINE)
public class MapReduceWorkflowImpl implements MapReduceWorkflow {

    private static final Logger log = Workflow.getLogger(MapReduceWorkflowImpl.class);

    /** Records this node's subtree has confirmed, summed from the signals its children sent. */
    private int processed;

    /** Children that have reported. The loop's exit condition, and half of its backpressure. */
    private int reported;

    @Override
    public int processRange(MapReduceInput input) {
        if (input.depth() > MapReduceInput.MAX_DEPTH) {
            // Non-retryable on purpose: a depth this large means the split arithmetic stopped making
            // progress, and retrying would fan out further rather than recover.
            throw ApplicationFailure.newNonRetryableFailure(
                    "tree depth exceeded " + MapReduceInput.MAX_DEPTH, "MapReduceTreeTooDeep");
        }

        String myId = Workflow.getInfo().getWorkflowId();
        int childCount = input.childCount();
        int childrenInFlight = input.childrenInFlight();
        log.info(
                "d{} [{}, {}): {} records into {} {}, {} at a time",
                input.depth(),
                input.startIndex(),
                input.startIndex() + input.size(),
                input.size(),
                childCount,
                input.splits() ? "node children" : "leaves",
                childrenInFlight);

        // Kept only so a failed child fails this node. The pattern's reference implementation
        // discards these, which leaves a node waiting forever on a signal that will never arrive;
        // the results still come by signal, but a failure has no other way home.
        List<Promise<?>> started = new ArrayList<>(childrenInFlight);

        int expected = 0;
        for (int child = 0; child < childCount; child++) {
            // Backpressure, and the only thing bounding this pipeline. `reported` is a field the
            // signal handler updates, so this condition re-evaluates as children come home.
            int dispatched = expected;
            Workflow.await(() -> dispatched - reported < childrenInFlight || anyFailed(started));
            failFastIfChildFailed(started);

            Promise<?> childPromise =
                    input.splits() ? startNode(input, myId, child) : startLeaf(input, myId, child);
            if (childPromise == null) {
                // The range divided exactly and the rounding in childNodeSize() ran past the end.
                continue;
            }
            started.add(childPromise);
            expected++;
        }

        int allChildren = expected;
        Workflow.await(() -> reported >= allChildren || anyFailed(started));
        failFastIfChildFailed(started);

        if (!input.parentWorkflowId().isEmpty()) {
            // Reduce: hand this subtree's total to the node above, which cannot tell whether it came
            // from a leaf or from a thousand of them.
            Workflow.newExternalWorkflowStub(MapReduceWorkflow.class, input.parentWorkflowId())
                    .nodeResult(myId, processed);
        }

        log.info("d{} reduced {} records from {} children", input.depth(), processed, allChildren);
        return processed;
    }

    /** Starts one Node child, or returns null if this slice of the range turned out to be empty. */
    private Promise<?> startNode(MapReduceInput input, String myId, int child) {
        MapReduceInput childInput = input.childAt(child, myId);
        if (childInput.size() == 0) {
            return null;
        }
        // Ids that spell out the path from the root, as the pattern specifies: stable across replay,
        // unique in the tree, and navigable in the UI.
        MapReduceWorkflow node =
                Workflow.newChildWorkflowStub(
                        MapReduceWorkflow.class,
                        ChildWorkflowOptions.newBuilder()
                                .setWorkflowId(
                                        myId + "/node-d" + (input.depth() + 1) + "-" + child)
                                .setTaskQueue(TaskQueues.PIPELINE)
                                .build());
        return Async.function(node::processRange, childInput);
    }

    /** Starts one Leaf child for the {@code record}-th record of this leaf-parent's range. */
    private Promise<?> startLeaf(MapReduceInput input, String myId, int record) {
        String recordId = input.leafRecordId(record);
        LeafWorkflow leaf =
                Workflow.newChildWorkflowStub(
                        LeafWorkflow.class,
                        ChildWorkflowOptions.newBuilder()
                                .setWorkflowId(myId + "/leaf-" + recordId)
                                .setTaskQueue(TaskQueues.PIPELINE)
                                .build());
        return Async.procedure(leaf::processRecord, recordId, myId);
    }

    private static boolean anyFailed(List<Promise<?>> started) {
        for (Promise<?> child : started) {
            if (child.isCompleted() && child.getFailure() != null) {
                return true;
            }
        }
        return false;
    }

    /** Rethrows the first child failure, so it propagates up the tree instead of stalling it. */
    private static void failFastIfChildFailed(List<Promise<?>> started) {
        for (Promise<?> child : started) {
            if (child.isCompleted()) {
                child.get();
            }
        }
    }

    @Override
    public void nodeResult(String childWorkflowId, int recordsProcessed) {
        processed += recordsProcessed;
        reported++;
    }

    @Override
    public int getProcessedCount() {
        return processed;
    }
}
