package io.temporal.workshop.batchprocessing.pipeline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.temporal.common.converter.DataConverter;
import io.temporal.common.converter.DefaultDataConverter;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * The tree's arithmetic, checked without a Temporal server.
 *
 * <p>{@link DataPipelineBenchmarkTest} measures what the tree does; this checks what it promises. The
 * benchmark's rule 4 is a single observation of one run on one machine — a peak of 50 there is
 * evidence, not proof, and a peak <em>below</em> 50, which the benchmark also sees when the worker is
 * loaded, is not even evidence. The concurrency invariant is what actually holds rule 4 up, and it is
 * the one thing Sprint 3 adds to the canonical pattern, so it is worth asserting exhaustively rather
 * than observing once.
 */
class MapReduceInputTest {

    /** The shape the workshop demonstrates: 10,000 records, leaf threshold 10, branching 10. */
    @Test
    void defaultShapeIsFourLevelsOfNodesOverTenThousandLeaves() {
        MapReduceInput root = MapReduceInput.of(10_000);

        assertThat(root.splits()).isTrue();
        assertThat(root.depth()).isZero();
        assertThat(root.parentWorkflowId()).isEmpty();
        assertThat(root.childCount()).isEqualTo(10);
        assertThat(root.childNodeSize()).isEqualTo(1_000);
        assertThat(root.childrenInFlight()).isEqualTo(10);
        assertThat(root.childConcurrencyLimit()).isEqualTo(5);

        MapReduceInput d1 = root.childAt(0, "root");
        assertThat(d1.parentWorkflowId()).isEqualTo("root");
        assertThat(d1.childNodeSize()).isEqualTo(100);
        assertThat(d1.childrenInFlight()).isEqualTo(5);
        assertThat(d1.childConcurrencyLimit()).isEqualTo(1);

        MapReduceInput d2 = d1.childAt(0, "d1");
        assertThat(d2.childNodeSize()).isEqualTo(10);
        assertThat(d2.childrenInFlight()).isEqualTo(1);

        MapReduceInput leafParent = d2.childAt(0, "d2");
        assertThat(leafParent.splits()).isFalse();
        assertThat(leafParent.depth()).isEqualTo(3);
        assertThat(leafParent.size()).isEqualTo(10);
        assertThat(leafParent.childCount()).isEqualTo(10); // one leaf workflow per record
        assertThat(leafParent.childrenInFlight()).isEqualTo(1);
        assertThat(leafParent.leafRecordId(0)).isEqualTo(RecordIds.of(0));

        assertThat(nodesOf(root)).hasSize(1_111);
        assertThat(leafParentsOf(root).stream().mapToInt(MapReduceInput::size).sum())
                .isEqualTo(10_000);
    }

    /** Every shape the module can produce stays inside the depth guard the pattern calls for. */
    @ParameterizedTest
    @CsvSource({"10000, 10, 10", "10000000, 10, 10", "10000, 10, 2", "10000, 1, 2"})
    void staysWithinTheDepthGuard(int totalRecords, int leafThreshold, int branchingFactor) {
        MapReduceInput root = MapReduceInput.of(totalRecords, leafThreshold, branchingFactor, 50);

        assertThat(nodesOf(root))
                .allSatisfy(node -> assertThat(node.depth()).isLessThanOrEqualTo(
                        MapReduceInput.MAX_DEPTH));
    }

    /**
     * The invariant, over shapes chosen to be awkward as well as tidy: <b>the records in flight
     * across the whole tree never exceed the root's budget.</b>
     *
     * <p>Summed the way the tree actually spends it — a node contributes what its simultaneous
     * children spend, and a leaf-parent contributes the leaves it runs at once, one record each — so
     * a shape that quietly handed out more than it was given would show up here as a total above the
     * budget. This is the guarantee that replaces the canonical pattern's thundering herd.
     */
    @ParameterizedTest
    @CsvSource({
        "10000, 10, 10, 50",
        "10000, 10, 10, 1",
        "10000, 10, 10, 500",
        "10000, 10, 2, 50",
        "10000, 1, 10, 50",
        "9999, 7, 7, 37",
        "1, 10, 10, 50",
        "0, 10, 10, 50",
        "1000000, 10, 10, 50",
    })
    void neverSpendsMoreConcurrencyThanTheRootWasGiven(
            int totalRecords, int leafThreshold, int branchingFactor, int concurrencyLimit) {
        MapReduceInput root =
                MapReduceInput.of(totalRecords, leafThreshold, branchingFactor, concurrencyLimit);

        assertThat(peakConcurrencyOf(root)).isLessThanOrEqualTo(concurrencyLimit);
    }

    /** However the range divides, every record lands under exactly one leaf-parent, in order. */
    @ParameterizedTest
    @CsvSource({
        "10000, 10, 10",
        "10000, 10, 2",
        "9999, 7, 7",
        "301, 10, 3",
        "11, 10, 10",
        "10, 10, 10",
        "1, 10, 10",
        "0, 10, 10",
    })
    void coversTheRangeExactlyOnce(int totalRecords, int leafThreshold, int branchingFactor) {
        MapReduceInput root = MapReduceInput.of(totalRecords, leafThreshold, branchingFactor, 50);

        List<MapReduceInput> leafParents = leafParentsOf(root);
        assertThat(leafParents).noneMatch(node -> node.size() == 0);
        assertThat(leafParents.stream().mapToInt(MapReduceInput::size).sum())
                .isEqualTo(totalRecords);

        int nextExpectedIndex = 0;
        for (MapReduceInput leafParent : leafParents) {
            assertThat(leafParent.startIndex()).isEqualTo(nextExpectedIndex);
            nextExpectedIndex += leafParent.size();
        }
    }

    /** A branching factor of 1 would hand a child the whole range and never terminate. */
    @Test
    void rejectsABranchingFactorThatCannotSplit() {
        assertThatThrownBy(() -> MapReduceInput.of(10_000, 10, 1, 50))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("branchingFactor");
    }

    /**
     * The trap that cost a debugging session: an accessor named {@code isX()} or {@code getX()} on a
     * workflow input becomes a Jackson property, is written into the payload, and then fails to
     * deserialise because the canonical constructor has no parameter for it — surfacing as a workflow
     * task that fails and retries forever. This asserts the record round-trips through the SDK's
     * default converter, which is the only thing that would catch such an accessor being added back.
     */
    @Test
    void roundTripsThroughTheDefaultPayloadConverter() {
        MapReduceInput input = MapReduceInput.of(10_000).childAt(3, "some-parent");
        DataConverter converter = DefaultDataConverter.STANDARD_INSTANCE;

        MapReduceInput roundTripped =
                converter.fromPayload(
                        converter.toPayload(input).orElseThrow(),
                        MapReduceInput.class,
                        MapReduceInput.class);

        assertThat(roundTripped).isEqualTo(input);
    }

    /** Every Node in the tree rooted at {@code root}, in the order the tree would create them. */
    private static List<MapReduceInput> nodesOf(MapReduceInput root) {
        List<MapReduceInput> nodes = new ArrayList<>();
        Deque<MapReduceInput> pending = new ArrayDeque<>(List.of(root));
        while (!pending.isEmpty()) {
            MapReduceInput node = pending.removeFirst();
            nodes.add(node);
            if (node.splits()) {
                for (int child = node.childCount() - 1; child >= 0; child--) {
                    MapReduceInput childInput = node.childAt(child, "n");
                    if (childInput.size() > 0) {
                        pending.addFirst(childInput);
                    }
                }
            }
        }
        return nodes;
    }

    /** The Nodes that start leaves rather than splitting — the bottom row of the tree. */
    private static List<MapReduceInput> leafParentsOf(MapReduceInput root) {
        return nodesOf(root).stream().filter(node -> !node.splits() && node.size() > 0).toList();
    }

    /**
     * The most records this subtree can have in flight at one moment: a leaf-parent runs
     * {@code childrenInFlight()} leaves of one record each, and a splitting node runs its most
     * expensive {@code childrenInFlight()} children together.
     */
    private static int peakConcurrencyOf(MapReduceInput node) {
        if (!node.splits()) {
            return node.size() == 0 ? 0 : node.childrenInFlight();
        }
        List<Integer> childPeaks = new ArrayList<>();
        for (int child = 0; child < node.childCount(); child++) {
            MapReduceInput childInput = node.childAt(child, "n");
            if (childInput.size() > 0) {
                childPeaks.add(peakConcurrencyOf(childInput));
            }
        }
        return childPeaks.stream()
                .sorted((left, right) -> Integer.compare(right, left))
                .limit(node.childrenInFlight())
                .mapToInt(Integer::intValue)
                .sum();
    }
}
