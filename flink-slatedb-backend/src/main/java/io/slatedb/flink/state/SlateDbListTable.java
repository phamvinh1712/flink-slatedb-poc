package io.slatedb.flink.state;

import java.io.IOException;
import java.util.List;

/**
 * The extra thing the executor needs from a list state, on top of {@link SlateDbInnerTable}: appending
 * new elements onto an existing serialized blob without decoding the whole list first (MIGRATION-PLAN.md
 * Phase 1). Same role for lists as {@link SlateDbMapTable} plays for maps.
 *
 * @param <V> list element type
 */
interface SlateDbListTable<V> extends SlateDbInnerTable<List<V>> {

    /**
     * {@code current} is the existing blob for this (key, namespace), or {@code null}/empty if there is
     * none yet. Returns a blob with {@code newElements} appended, delimiter-separated the same way
     * {@link #serializeValue} would encode the whole resulting list - concatenation works because the
     * canonical list format has no whole-list envelope, only element bytes joined by one delimiter byte
     * between neighbors, so joining two valid blobs with one more delimiter between them is exactly what
     * serializing their concatenation would produce.
     */
    byte[] appendSerialized(byte[] current, List<V> newElements) throws IOException;
}
