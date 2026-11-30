package tpf;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PlacementTest {
    @Test
    void selectionIsDeterministicAndHonoursCapacityAndExclusions() {
        List<Placement.Candidate> candidates = List.of(
                new Placement.Candidate("large", 2_000_000),
                new Placement.Candidate("small", Wire.MARGEM_BYTES),
                new Placement.Candidate("excluded", 2_000_000));

        List<Placement.Candidate> first =
                Placement.choose("a".repeat(64), 100, 2, candidates, Set.of("excluded"));
        List<Placement.Candidate> second =
                Placement.choose("a".repeat(64), 100, 2, candidates, Set.of("excluded"));

        assertEquals(first, second);
        assertEquals(List.of("large"), first.stream().map(Placement.Candidate::id).toList());
    }

    @Test
    void freeSpaceWeightsTheFirstPlacementApproximatelyAsSpecified() {
        List<Placement.Candidate> candidates = List.of(
                new Placement.Candidate("8mb", 8_000_000),
                new Placement.Candidate("2mb", 2_000_000),
                new Placement.Candidate("4mb", 4_000_000),
                new Placement.Candidate("6mb", 6_000_000));
        int first8Mb = 0;
        int first2Mb = 0;
        int trials = 10_000;

        for (int i = 0; i < trials; i++) {
            String chunkId = String.format("%064x", i);
            String selected = Placement.choose(chunkId, 1, 1, candidates, Set.of())
                    .get(0).id();
            if (selected.equals("8mb")) {
                first8Mb++;
            } else if (selected.equals("2mb")) {
                first2Mb++;
            }
        }

        double totalWeight = Math.pow(8, Wire.ALFA) + Math.pow(2, Wire.ALFA)
                + Math.pow(4, Wire.ALFA) + Math.pow(6, Wire.ALFA);
        double expected8Mb = Math.pow(8, Wire.ALFA) / totalWeight;
        double expected2Mb = Math.pow(2, Wire.ALFA) / totalWeight;
        assertTrue(Math.abs(first8Mb / (double) trials - expected8Mb) < 0.03);
        assertTrue(Math.abs(first2Mb / (double) trials - expected2Mb) < 0.03);
    }
}
