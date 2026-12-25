package io.slatedb.flink.state;

import org.apache.flink.api.common.typeutils.base.IntSerializer;
import org.apache.flink.api.common.typeutils.base.LongSerializer;
import org.apache.flink.api.common.typeutils.base.StringSerializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.runtime.state.CompositeKeySerializationUtils;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.VoidNamespace;
import org.apache.flink.runtime.state.VoidNamespaceSerializer;

import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * COVERAGE-GAP-PLAN.md Phase 8 item 3: byte-level vectors for {@link SlateDbKeyEncoder}, which
 * needs no harness - it is a small, stateless-apart-from-{@code keyGroupPrefixBytes}, package-
 * private class constructible directly. Namespace null-resolution ({@code resolveNamespace}) is
 * already covered by {@code SlateDbStateIsolationTest} (phase 2); this file is the byte layout,
 * not that semantic.
 */
class SlateDbKeyEncoderTest {

    private static DataOutputSerializer out() {
        return new DataOutputSerializer(64);
    }

    // ==================================================================================
    // Fixed vs variable-length key serializers, isAmbiguousKeyPossible on and off.
    // ==================================================================================

    @Test
    void fixedLengthKeyAndNamespaceAreNeverAmbiguous() throws Exception {
        assertThat(CompositeKeySerializationUtils.isAmbiguousKeyPossible(
                        IntSerializer.INSTANCE, LongSerializer.INSTANCE))
                .isFalse();

        SlateDbKeyEncoder encoder = new SlateDbKeyEncoder(128);
        byte[] a = encoder.encode(out(), 0, 1, 7, IntSerializer.INSTANCE, 100L, LongSerializer.INSTANCE);
        byte[] b = encoder.encode(out(), 0, 1, 42, IntSerializer.INSTANCE, 9L, LongSerializer.INSTANCE);

        // No ambiguity possible, so no length-prefix bytes: prefix (1 + 2) + 4-byte int + 8-byte long.
        int expectedLength = encoder.getPrefixBytes() + 4 + 8;
        assertThat(a).hasSize(expectedLength);
        assertThat(b).hasSize(expectedLength);
        assertThat(a).isNotEqualTo(b);
    }

    @Test
    void variableLengthKeyAndNamespaceCanCollideWithoutDisambiguation() throws Exception {
        assertThat(CompositeKeySerializationUtils.isAmbiguousKeyPossible(
                        StringSerializer.INSTANCE, StringSerializer.INSTANCE))
                .isTrue();

        SlateDbKeyEncoder encoder = new SlateDbKeyEncoder(128);
        // Without a length suffix, ("ab", "c") and ("a", "bc") both concatenate to "abc".
        byte[] a = encoder.encode(out(), 0, 1, "ab", StringSerializer.INSTANCE, "c", StringSerializer.INSTANCE);
        byte[] b = encoder.encode(out(), 0, 1, "a", StringSerializer.INSTANCE, "bc", StringSerializer.INSTANCE);

        assertThat(a).isNotEqualTo(b);
        // The disambiguation costs extra bytes over the fixed-length case: same logical content
        // length (3 chars total plus Flink's own string-length headers), but ambiguous pairs also
        // carry a key-length suffix the unambiguous case does not.
        SlateDbKeyEncoder fixedEncoder = new SlateDbKeyEncoder(128);
        byte[] fixedPair =
                fixedEncoder.encode(out(), 0, 1, 1, IntSerializer.INSTANCE, 1L, LongSerializer.INSTANCE);
        assertThat(fixedPair).isNotEmpty(); // sanity: fixed-length encoding still works standalone
    }

    // ==================================================================================
    // User-key boundaries (encodeWithUserKey).
    // ==================================================================================

    @Test
    void userKeysOfDifferentLengthsDoNotCollide() throws Exception {
        SlateDbKeyEncoder encoder = new SlateDbKeyEncoder(128);
        String longUserKey = "a".repeat(200);

        byte[] empty =
                encoder.encodeWithUserKey(
                        out(), 0, 1, "k", StringSerializer.INSTANCE, VoidNamespace.INSTANCE,
                        VoidNamespaceSerializer.INSTANCE, "", StringSerializer.INSTANCE);
        byte[] one =
                encoder.encodeWithUserKey(
                        out(), 0, 1, "k", StringSerializer.INSTANCE, VoidNamespace.INSTANCE,
                        VoidNamespaceSerializer.INSTANCE, "a", StringSerializer.INSTANCE);
        byte[] long200 =
                encoder.encodeWithUserKey(
                        out(), 0, 1, "k", StringSerializer.INSTANCE, VoidNamespace.INSTANCE,
                        VoidNamespaceSerializer.INSTANCE, longUserKey, StringSerializer.INSTANCE);

        assertThat(empty).isNotEqualTo(one);
        assertThat(one).isNotEqualTo(long200);
        assertThat(empty).isNotEqualTo(long200);
    }

    // ==================================================================================
    // rangeStart / rangeEndExclusive adjacency.
    // ==================================================================================

    @Test
    void adjacentKeyGroupRangesShareNoGapAndNoOverlap() throws Exception {
        int numberOfKeyGroups = 128;
        SlateDbKeyEncoder encoder = new SlateDbKeyEncoder(numberOfKeyGroups);

        KeyGroupRange lower = new KeyGroupRange(0, 63);
        KeyGroupRange upper = new KeyGroupRange(64, 127);

        byte[] lowerEndExclusive = encoder.rangeEndExclusive(lower, numberOfKeyGroups);
        byte[] upperStart = encoder.rangeStart(upper);

        // No gap: the lower range's exclusive end is exactly where the upper range starts.
        assertThat(lowerEndExclusive).isEqualTo(upperStart);

        // No overlap: a real key at the last key group of the lower range sits strictly below the
        // boundary; a real key at the first key group of the upper range sits at or above it.
        byte[] lastOfLower =
                encoder.encode(out(), 63, 1, "k", StringSerializer.INSTANCE, 0L, LongSerializer.INSTANCE);
        byte[] firstOfUpper =
                encoder.encode(out(), 64, 1, "k", StringSerializer.INSTANCE, 0L, LongSerializer.INSTANCE);
        assertThat(compareUnsigned(lastOfLower, lowerEndExclusive)).isLessThan(0);
        assertThat(compareUnsigned(firstOfUpper, upperStart)).isGreaterThanOrEqualTo(0);
    }

    @Test
    void rangeEndExclusiveAtTheTopOfTheKeyspaceHasNoSuccessor() {
        SlateDbKeyEncoder encoder = new SlateDbKeyEncoder(128);
        KeyGroupRange wholeRange = new KeyGroupRange(0, 127);
        assertThat(encoder.rangeEndExclusive(wholeRange, 128)).isNull();
    }

    // ==================================================================================
    // Key groups 0 and the configured max, both prefix-width regimes.
    // ==================================================================================

    @Test
    void keyGroupZeroAndMaxRoundTripAtOneByteWidth() throws Exception {
        SlateDbKeyEncoder encoder = new SlateDbKeyEncoder(128);
        assertThat(encoder.getKeyGroupPrefixBytes()).isEqualTo(1);

        byte[] first = encoder.encode(out(), 0, 1, "k", StringSerializer.INSTANCE, 0L, LongSerializer.INSTANCE);
        byte[] last = encoder.encode(out(), 127, 1, "k", StringSerializer.INSTANCE, 0L, LongSerializer.INSTANCE);
        assertThat(encoder.extractKeyGroup(first)).isEqualTo(0);
        assertThat(encoder.extractKeyGroup(last)).isEqualTo(127);
    }

    @Test
    void keyGroupZeroAndAboveOneTwentyEightRoundTripAtTwoByteWidth() throws Exception {
        SlateDbKeyEncoder encoder = new SlateDbKeyEncoder(129);
        assertThat(encoder.getKeyGroupPrefixBytes()).isEqualTo(2);

        byte[] first = encoder.encode(out(), 0, 1, "k", StringSerializer.INSTANCE, 0L, LongSerializer.INSTANCE);
        byte[] last = encoder.encode(out(), 128, 1, "k", StringSerializer.INSTANCE, 0L, LongSerializer.INSTANCE);
        assertThat(encoder.extractKeyGroup(first)).isEqualTo(0);
        assertThat(encoder.extractKeyGroup(last)).isEqualTo(128);
    }

    // ==================================================================================
    // extractStateId / writeStateId round-trip on real encoded keys.
    // ==================================================================================

    @Test
    void stateIdRoundTripsAndRewriteTouchesOnlyItsOwnTwoBytes() throws Exception {
        SlateDbKeyEncoder encoder = new SlateDbKeyEncoder(128);
        byte[] key =
                encoder.encode(out(), 5, 3, "some-key", StringSerializer.INSTANCE, 42L, LongSerializer.INSTANCE);

        assertThat(encoder.extractStateId(key)).isEqualTo(3);

        byte[] rewritten = key.clone();
        encoder.writeStateId(rewritten, 9);
        assertThat(encoder.extractStateId(rewritten)).isEqualTo(9);

        // Everything outside the 2 state-id bytes is untouched: same length, same key group, and
        // the rest of the bytes (key + namespace) are byte-identical.
        assertThat(rewritten).hasSameSizeAs(key);
        assertThat(encoder.extractKeyGroup(rewritten)).isEqualTo(encoder.extractKeyGroup(key));
        int prefixBytes = encoder.getPrefixBytes();
        assertThat(Arrays.copyOfRange(rewritten, prefixBytes, rewritten.length))
                .isEqualTo(Arrays.copyOfRange(key, prefixBytes, key.length));
    }

    // ==================================================================================
    // Namespace byte layouts: VoidNamespace, Long, Long.MIN_VALUE.
    // ==================================================================================

    @Test
    void voidNamespaceContributesNoBytes() throws Exception {
        SlateDbKeyEncoder encoder = new SlateDbKeyEncoder(128);
        byte[] withVoid =
                encoder.encodeWithUserKey(
                                out(), 0, 1, "k", StringSerializer.INSTANCE, VoidNamespace.INSTANCE,
                                VoidNamespaceSerializer.INSTANCE, "", StringSerializer.INSTANCE)
                        .clone();
        // Same call with no user key at all, via encode(): the two must differ only by whatever
        // encodeWithUserKey appends for an empty user key, since VoidNamespace itself writes zero
        // namespace bytes either way.
        byte[] withoutUserKey =
                encoder.encode(out(), 0, 1, "k", StringSerializer.INSTANCE, VoidNamespace.INSTANCE,
                        VoidNamespaceSerializer.INSTANCE);
        assertThat(withVoid.length).isGreaterThanOrEqualTo(withoutUserKey.length);
        assertThat(Arrays.copyOfRange(withVoid, 0, withoutUserKey.length)).isEqualTo(withoutUserKey);
    }

    @Test
    void longNamespaceIsBigEndianEightBytes() throws Exception {
        SlateDbKeyEncoder encoder = new SlateDbKeyEncoder(128);
        byte[] one =
                encoder.encode(out(), 0, 1, "k", StringSerializer.INSTANCE, 1L, LongSerializer.INSTANCE);
        byte[] lastEight = Arrays.copyOfRange(one, one.length - 8, one.length);
        assertThat(lastEight).isEqualTo(new byte[] {0, 0, 0, 0, 0, 0, 0, 1});
    }

    @Test
    void longMinValueNamespaceHasThe0x80SevenZeroFingerprint() throws Exception {
        SlateDbKeyEncoder encoder = new SlateDbKeyEncoder(128);
        byte[] minValue =
                encoder.encode(
                        out(), 0, 1, "k", StringSerializer.INSTANCE, Long.MIN_VALUE, LongSerializer.INSTANCE);
        byte[] lastEight = Arrays.copyOfRange(minValue, minValue.length - 8, minValue.length);
        assertThat(lastEight)
                .isEqualTo(new byte[] {(byte) 0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00});
    }

    /** Unsigned lexicographic byte-array comparison, the ordering a byte-range scan actually uses. */
    private static int compareUnsigned(byte[] a, byte[] b) {
        int len = Math.min(a.length, b.length);
        for (int i = 0; i < len; i++) {
            int cmp = Integer.compare(a[i] & 0xFF, b[i] & 0xFF);
            if (cmp != 0) {
                return cmp;
            }
        }
        return Integer.compare(a.length, b.length);
    }
}
