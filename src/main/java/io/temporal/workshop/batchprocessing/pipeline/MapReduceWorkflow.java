package io.temporal.workshop.batchprocessing.pipeline;

import io.temporal.workflow.QueryMethod;
import io.temporal.workflow.SignalMethod;
import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;

/**
 * The MapReduce Tree's Node: the root, and every branch below it, are executions of this one type.
 *
 * <p>A Node never touches the warehouse. It splits its range and starts Node children, or — once the
 * range is small enough — starts one {@link LeafWorkflow} per record, and then does nothing but add
 * up what its children signal back. That division of labour is the pattern's own rule and it is there
 * for a reason worth stating: a Node can be retried, and anything a Node wrote would be written
 * again. Every side effect in this strategy lives in a Leaf.
 *
 * <p>Being a single recursive type is not a shortcut — it is the pattern. "Split until small enough,
 * spend the remainder on leaves, sum on the way back up" is written once and holds at every level, so
 * the tree's depth is a consequence of the numbers rather than something the code enumerates. Send it
 * 10,000 records and the tree is four levels deep; send it 10,000,000 and the same code is seven,
 * with no execution anywhere in it any larger.
 *
 * <p>To a caller it is the same as every other strategy in this module: start it once, wait once, get
 * one total back. The eleven thousand executions underneath are visible only in the UI, where the
 * child ids spell out the path down the tree — {@code .../node-d1-3}, {@code .../leaf-record-000042}.
 *
 * @see MapReduceWorkflowImpl
 */
@WorkflowInterface
public interface MapReduceWorkflow {

    /**
     * Processes every record in this node's range, by splitting it or by spending it on leaves.
     *
     * @return the number of records this node's whole subtree processed
     */
    @WorkflowMethod
    int processRange(MapReduceInput input);

    /**
     * A child reporting what it processed — the reduce half of MapReduce, arriving as a signal.
     *
     * <p>Both kinds of child use it: a Leaf signals 1, a Node signals its subtree's total. The parent
     * cannot tell them apart, and does not need to.
     *
     * <p>Signals rather than return values is the canonical pattern's choice, and this module keeps
     * it. The reason given for it is that a parent cannot await a child it started in a previous
     * workflow run, which is what makes the mechanism survive continue-as-new — see
     * {@link SlidingWindowWorkflowImpl}, where that constraint is load-bearing. No node here
     * continues as new, so the mechanism is not strictly required at this scale; it is kept because
     * it is the shape the pattern is defined in, and because it is what lets the tree grow past the
     * point where a node could hold every child's promise at once.
     *
     * @param childWorkflowId which child is reporting; logged, never used for control flow
     * @param recordsProcessed how many records that child's subtree processed
     */
    @SignalMethod
    void nodeResult(String childWorkflowId, int recordsProcessed);

    /**
     * Records this node's subtree has confirmed so far.
     *
     * <p>Queryable at any node, and it means something different at each: at a leaf-parent it counts
     * leaves that have reported, at a branch it counts subtrees, and at the root it is the pipeline's
     * progress. Reducing is exactly the act of turning the first into the last.
     */
    @QueryMethod
    int getProcessedCount();
}
