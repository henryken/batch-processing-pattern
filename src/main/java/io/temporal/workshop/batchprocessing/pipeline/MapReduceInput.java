package io.temporal.workshop.batchprocessing.pipeline;

/**
 * One Node's slice of the tree. Every node in a MapReduce tree runs the same workflow type, so this
 * single record describes the root and every branch below it.
 *
 * <p>It follows the shape of the canonical pattern's node input — records, depth, parent id — with
 * one substitution the whole module makes: the range travels as {@code (startIndex, size)} rather
 * than as a {@code List<String>} of record ids. The reason is in {@link RecordIds}: shipping 10,000
 * ids down a tree would put them in every node's input, and therefore in every node's history, which
 * is the cost this module exists to avoid. Two integers say the same thing.
 *
 * <p>Two of its fields are settings, fixed at the root and copied unchanged into every descendant:
 * {@code leafThreshold} and {@code branchingFactor}. Two more are bookkeeping the tree needs to talk
 * to itself: {@code depth} and {@code parentWorkflowId}. The two worth reading closely are the ones
 * that <em>shrink</em> on the way down:
 *
 * <ul>
 *   <li>{@code size} shrinks because that is what splitting is. A node larger than
 *       {@code leafThreshold} hands each child a {@link #childNodeSize()} chunk of its range;
 *       recursion stops when a chunk is small enough to spend on leaves. This bounds <b>rule 3</b> at
 *       every level, not just the top.
 *   <li>{@code concurrencyLimit} shrinks because a node may not spend more of the downstream system
 *       than it was given. This bounds <b>rule 4</b>, and it is the pattern's one deliberate
 *       deviation — see the invariant below.
 * </ul>
 *
 * <h2>The invariant</h2>
 *
 * <p><b>At every instant, the number of records in flight across the whole tree is at most the root's
 * {@code concurrencyLimit}.</b> The proof is one line of arithmetic repeated at every node: a node
 * runs at most {@link #childrenInFlight()} children at once and gives each
 * {@link #childConcurrencyLimit()} = {@code concurrencyLimit / childrenInFlight()}, and since that
 * division floors, {@code childrenInFlight() × childConcurrencyLimit() ≤ concurrencyLimit}. The
 * children's budgets are disjoint shares of the parent's; a leaf-parent spends its budget on at most
 * that many concurrent leaves, and a leaf is one record. Induct up the tree.
 *
 * <p>The canonical pattern has no such thing — it is documented as "maximum speed, no rate control",
 * and its own notes warn about the thundering herd that follows. This module's rule 4 forbids that
 * herd, so the budget is added and divided. It is the only place Sprint 3 departs from the reference
 * implementation, and it is why the tree here is a throttled tree rather than an unbounded one.
 *
 * <h2>The shape the defaults produce</h2>
 *
 * <pre>
 *   root   10,000 records  → 10 Node children × 1,000   10 in flight, budget 5 each
 *   d1      1,000 records  → 10 Node children ×   100    5 in flight, budget 1 each
 *   d2        100 records  → 10 Node children ×    10    1 in flight, budget 1
 *   d3         10 records  → 10 Leaf children ×     1    1 in flight
 *
 *   1 + 10 + 100 + 1,000 = 1,111 Nodes, 10,000 Leaves, 50 records in flight.
 * </pre>
 *
 * @param startIndex index of the first record in this node's range
 * @param size how many records this node is responsible for, directly or through its children
 * @param leafThreshold largest range a node spends on leaves instead of splitting further
 * @param branchingFactor most Node children a node may split into; at least 2, so splitting always
 *     makes progress
 * @param concurrencyLimit records this node's subtree may have in flight at once
 * @param depth this node's distance from the root, checked against {@link #MAX_DEPTH}
 * @param parentWorkflowId the node to signal on completion; empty at the root, which returns instead
 */
public record MapReduceInput(
        int startIndex,
        int size,
        int leafThreshold,
        int branchingFactor,
        int concurrencyLimit,
        int depth,
        String parentWorkflowId) {

    /**
     * Records a node spends on leaves rather than splitting again. The canonical pattern calls for
     * 3–10 — small enough that leaves are genuinely parallel, large enough that the tree above them
     * does not outgrow the work below it.
     */
    public static final int DEFAULT_LEAF_THRESHOLD = 10;

    /**
     * Node children per split. The reference implementation splits in two; ten is used here because
     * a binary tree over 10,000 records is ten levels deep and 1,000 leaf-parents' worth of
     * intermediate nodes, where branching 10 reaches the same leaves in three.
     */
    public static final int DEFAULT_BRANCHING_FACTOR = 10;

    /**
     * Records in flight across the entire tree — rule 4's threshold, verbatim. Not part of the
     * canonical pattern; see the invariant above for why it is here and how it is enforced.
     */
    public static final int DEFAULT_CONCURRENCY_LIMIT = 50;

    /**
     * Runaway guard, as the pattern's best practices call for: fail rather than fan out forever if
     * the split arithmetic ever stops making progress.
     *
     * <p>The reference suggests sizing it to the job — {@code log(totalRecords / leafThreshold) + 2},
     * which at these defaults is 5. It is deliberately set far higher here, because a threshold tuned
     * to the expected shape rejects unexpected but perfectly valid shapes: a binary tree over 10,000
     * records with a leaf threshold of 1 is fourteen levels deep and entirely legitimate. Splitting
     * always at least halves a node's range, so no progressing tree over an {@code int}-sized range
     * can exceed 31 levels. Reaching 32 therefore cannot mean "the job was large" — it can only mean
     * a child was handed as much as its parent, which is the single failure this guard exists to
     * catch, and which {@code branchingFactor >= 2} is supposed to make impossible.
     */
    public static final int MAX_DEPTH = 32;

    public MapReduceInput {
        if (startIndex < 0) {
            throw new IllegalArgumentException("startIndex must not be negative: " + startIndex);
        }
        if (size < 0) {
            throw new IllegalArgumentException("size must not be negative: " + size);
        }
        if (leafThreshold < 1) {
            throw new IllegalArgumentException("leafThreshold must be at least 1: " + leafThreshold);
        }
        // A branching factor of 1 would hand a child the parent's entire range and recurse forever.
        if (branchingFactor < 2) {
            throw new IllegalArgumentException(
                    "branchingFactor must be at least 2: " + branchingFactor);
        }
        if (concurrencyLimit < 1) {
            throw new IllegalArgumentException(
                    "concurrencyLimit must be at least 1: " + concurrencyLimit);
        }
        if (depth < 0) {
            throw new IllegalArgumentException("depth must not be negative: " + depth);
        }
        if (parentWorkflowId == null) {
            throw new IllegalArgumentException("parentWorkflowId must not be null; use \"\" at root");
        }
    }

    /** Root of a tree over {@code totalRecords} records, using all three defaults. */
    public static MapReduceInput of(int totalRecords) {
        return of(
                totalRecords,
                DEFAULT_LEAF_THRESHOLD,
                DEFAULT_BRANCHING_FACTOR,
                DEFAULT_CONCURRENCY_LIMIT);
    }

    /** Root of a tree with every dial set explicitly. A root has depth 0 and no parent to signal. */
    public static MapReduceInput of(
            int totalRecords, int leafThreshold, int branchingFactor, int concurrencyLimit) {
        return new MapReduceInput(
                0, totalRecords, leafThreshold, branchingFactor, concurrencyLimit, 0, "");
    }

    /**
     * Whether this node splits into more Nodes rather than spending its range on Leaf workflows.
     *
     * <p><b>Not named {@code isLeaf()}, and the reason is a trap worth knowing about.</b> This record
     * crosses the wire as a workflow argument, and the SDK's default converter serialises it with
     * Jackson, which treats any {@code isX()} or {@code getX()} method as a property to write —
     * derived or not. An {@code isLeaf()} here would have put a {@code "leaf"} field in the payload
     * that the canonical constructor has no parameter for, and the workflow would have failed to
     * deserialise its own input on every attempt: a workflow task that fails, is retried, and fails
     * again, forever, with a history stuck at four events and the execution sitting at RUNNING.
     * Deriving values on a Temporal input type is fine; naming them like getters is not. The other
     * derived accessors here are safe for the same reason {@link BatchIteratorInput#hasMore()} is —
     * Jackson does not recognise the prefix. {@code MapReduceInputTest} pins this down.
     */
    public boolean splits() {
        return size > leafThreshold;
    }

    /**
     * How many children this node starts: Node children if it splits, otherwise one Leaf per record.
     *
     * <p>Both are children and both report by signal, so the loop that starts them does not care
     * which it is dealing with — only {@link #childAt} and the stub type differ.
     */
    public int childCount() {
        return splits() ? Math.min(branchingFactor, ceilDiv(size, leafThreshold)) : size;
    }

    /**
     * Records per Node child: the range divided evenly, then rounded up to a whole number of leaf
     * thresholds.
     *
     * <p>The rounding keeps the leaves uniform. Dividing 10,000 by 10 gives 1,000 either way, but
     * dividing into 3 gives 3,333.3, and a child of 3,334 eventually produces a ragged leaf-parent of
     * 4. Rounding to 3,340 pushes the raggedness into one short child at the end of the range.
     */
    public int childNodeSize() {
        return ceilDiv(ceilDiv(size, childCount()), leafThreshold) * leafThreshold;
    }

    /**
     * Children this node runs simultaneously: all of them, unless its budget is smaller — a node
     * cannot afford more live subtrees than it has records-in-flight to hand out.
     */
    public int childrenInFlight() {
        return Math.min(childCount(), concurrencyLimit);
    }

    /**
     * The budget each child gets. Floor division, which is what makes the invariant hold: the shares
     * handed out never add up to more than what was given, only sometimes to less.
     */
    public int childConcurrencyLimit() {
        return concurrencyLimit / childrenInFlight();
    }

    /**
     * The {@code child}-th Node child of this node, with its share of the budget and {@code myId} as
     * the parent it will signal.
     *
     * <p>The last child may come out short, or — when the range divided exactly and the rounding in
     * {@link #childNodeSize()} ran ahead of it — empty. Callers skip empty children rather than
     * starting an execution to process nothing.
     */
    public MapReduceInput childAt(int child, String myId) {
        int start = startIndex + child * childNodeSize();
        int remaining = Math.max(0, startIndex + size - start);
        return new MapReduceInput(
                start,
                Math.min(childNodeSize(), remaining),
                leafThreshold,
                branchingFactor,
                childConcurrencyLimit(),
                depth + 1,
                myId);
    }

    /** The id of the {@code record}-th record in this leaf-parent's range. */
    public String leafRecordId(int record) {
        return RecordIds.of(startIndex + record);
    }

    private static int ceilDiv(int dividend, int divisor) {
        return (dividend + divisor - 1) / divisor;
    }
}
