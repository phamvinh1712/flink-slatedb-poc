package io.slatedb.flink.state;

import org.apache.flink.api.common.typeutils.TypeSerializerSnapshot;
import org.apache.flink.api.common.typeutils.SimpleTypeSerializerSnapshot;
import org.apache.flink.api.common.typeutils.base.TypeSerializerSingleton;
import org.apache.flink.core.memory.DataInputView;
import org.apache.flink.core.memory.DataOutputView;

import java.io.IOException;
import java.util.Objects;

/**
 * A hand-written (not Kryo, not POJO-reflection) serializer for a tiny value type, used by
 * COVERAGE-GAP-PLAN.md Phase 2 row 20 (custom serializer round-trips through snapshot/restore) in
 * both {@link SlateDbReducingStateSemanticsTest} and {@link SlateDbAggregatingStateSemanticsTest}.
 */
final class PointSerializer extends TypeSerializerSingleton<PointSerializer.Point> {

    static final PointSerializer INSTANCE = new PointSerializer();

    static final class Point {
        final int x;
        final int y;

        Point(int x, int y) {
            this.x = x;
            this.y = y;
        }

        Point plus(Point other) {
            return new Point(x + other.x, y + other.y);
        }

        @Override
        public boolean equals(Object o) {
            if (!(o instanceof Point)) {
                return false;
            }
            Point other = (Point) o;
            return x == other.x && y == other.y;
        }

        @Override
        public int hashCode() {
            return Objects.hash(x, y);
        }

        @Override
        public String toString() {
            return "Point(" + x + "," + y + ")";
        }
    }

    @Override
    public boolean isImmutableType() {
        return true;
    }

    @Override
    public Point createInstance() {
        return new Point(0, 0);
    }

    @Override
    public Point copy(Point from) {
        return new Point(from.x, from.y);
    }

    @Override
    public Point copy(Point from, Point reuse) {
        return copy(from);
    }

    @Override
    public int getLength() {
        return 8;
    }

    @Override
    public void serialize(Point record, DataOutputView target) throws IOException {
        target.writeInt(record.x);
        target.writeInt(record.y);
    }

    @Override
    public Point deserialize(DataInputView source) throws IOException {
        return new Point(source.readInt(), source.readInt());
    }

    @Override
    public Point deserialize(Point reuse, DataInputView source) throws IOException {
        return deserialize(source);
    }

    @Override
    public void copy(DataInputView source, DataOutputView target) throws IOException {
        target.writeInt(source.readInt());
        target.writeInt(source.readInt());
    }

    @Override
    public TypeSerializerSnapshot<Point> snapshotConfiguration() {
        return new PointSerializerSnapshot();
    }

    /** Never actually read by this backend (checkpoints are SlateDB's own manifest, not a Flink
     * serializer-snapshot proxy), but implemented properly rather than left throwing. */
    public static final class PointSerializerSnapshot extends SimpleTypeSerializerSnapshot<Point> {
        public PointSerializerSnapshot() {
            super(() -> INSTANCE);
        }
    }
}
