package tpf;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Weighted rendezvous placement, deterministic for a chunk and replica state.
 */
public final class Placement {
    private Placement() {
    }

    public static List<Candidate> choose(String chunkId, long size, int count,
                                         List<Candidate> candidates, Set<String> exclude) {
        Objects.requireNonNull(chunkId, "chunkId");
        Objects.requireNonNull(candidates, "candidates");
        Objects.requireNonNull(exclude, "exclude");
        if (size < 0 || count < 0) {
            throw new IllegalArgumentException("size e count não podem ser negativos");
        }
        if (size > Long.MAX_VALUE - Wire.MARGEM_BYTES) {
            return List.of();
        }

        long minimumFree = size + Wire.MARGEM_BYTES;
        List<ScoredCandidate> eligible = new ArrayList<>();
        for (Candidate candidate : candidates) {
            if (!exclude.contains(candidate.id()) && candidate.freeBytes() >= minimumFree) {
                eligible.add(new ScoredCandidate(candidate, score(chunkId, candidate)));
            }
        }
        eligible.sort(Comparator.comparingDouble(ScoredCandidate::score).reversed()
                .thenComparing(item -> item.candidate().id()));
        return eligible.stream().limit(count).map(ScoredCandidate::candidate).toList();
    }

    static double score(String chunkId, Candidate candidate) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(
                    (chunkId + "|" + candidate.id()).getBytes(StandardCharsets.UTF_8));
            long first53Bits = ByteBuffer.wrap(digest).getLong() >>> 11;
            double u = (first53Bits + 0.5) / 0x1.0p53;
            if (u >= 1.0) {
                u = Math.nextDown(1.0);
            }
            return Math.pow(candidate.freeBytes(), Wire.ALFA) / -Math.log(u);
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 indisponível", exception);
        }
    }

    public record Candidate(String id, long freeBytes) {
        public Candidate {
            if (id == null || id.isBlank() || freeBytes < 0) {
                throw new IllegalArgumentException("Candidato de colocação inválido");
            }
        }
    }

    private record ScoredCandidate(Candidate candidate, double score) {
    }
}
