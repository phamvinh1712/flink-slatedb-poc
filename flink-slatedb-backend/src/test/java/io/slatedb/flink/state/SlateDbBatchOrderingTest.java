package io.slatedb.flink.state;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.v2.ValueState;
import org.apache.flink.api.common.state.v2.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.util.ratelimit.RateLimiterStrategy;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.connector.datagen.source.DataGeneratorSource;
import org.apache.flink.connector.datagen.source.GeneratorFunction;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.util.Collector;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

/**
 * Pins the contract {@link SlateDbRequestContainer}'s own javadoc states: "Flink guarantees that two
 * requests for the same key are not in flight at once, so a read and a write to one key never race
 * within a container." DESIGN-GAP-PLAN.md Phase 1 found that guarantee does not cover requests issued
 * from one record context without future-chaining, which window operators do when they flush buffered
 * rows per (key, window) - and this backend's read-then-write-then-iterate phasing (all reads before any
 * write commits) breaks program order for exactly that shape.
 *
 * <p>One key, many records, each firing {@code asyncUpdate(i)} and {@code asyncValue()}
 * <b>unchained</b> (no {@code thenCompose} linking them) so both land in the executor's current batch as
 * independent requests rather than one observable unit. Each record's read should see its own write:
 * if it instead sees a value from several records ago, a write submitted earlier in the same batch
 * committed after a later read had already run - the read phase ran to completion before any of the
 * batch's writes did.
 *
 * <pre>
 * mvn -q test-compile
 * java --enable-native-access=ALL-UNNAMED -Djava.library.path=../flink-slatedb-e2e/native \
 *      -cp "target/classes:target/test-classes:$(cat cp.txt)" \
 *      io.slatedb.flink.state.SlateDbBatchOrderingTest
 * </pre>
 */
public class SlateDbBatchOrderingTest {

    private static final long RECORDS = 20_000;

    private static boolean ok = true;

    private static void check(String name, boolean cond, String detail) {
        System.out.println(
                (cond ? "  [PASS] " : "  [FAIL] ") + name + (detail.isEmpty() ? "" : " - " + detail));
        if (!cond) {
            ok = false;
        }
    }

    public static void main(String[] args) throws Exception {
        System.out.println("=== SlateDB state backend: unchained request order within a batch ===");

        File stateDir = Files.createTempDirectory("slatedb-batch-order-state").toFile();
        File obsFile = Files.createTempFile("slatedb-batch-order-obs", ".log").toFile();
        System.out.println("SlateDB state: " + stateDir);
        System.out.println("Observations:  " + obsFile);

        Configuration conf = new Configuration();
        conf.setString(
                StateBackendOptions.STATE_BACKEND.key(), SlateDbStateBackendFactory.class.getName());
        conf.setString(SlateDbOptions.OBJECT_STORE_URI.key(), "file:///");
        conf.setString(SlateDbOptions.ROOT_PATH.key(), stateDir.getAbsolutePath().substring(1));

        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(1, conf);
        env.setRuntimeMode(RuntimeExecutionMode.STREAMING);

        // One key, as fast as the source will go: no rate limit, so the task thread dispatches
        // records into processElement (which does not block on either async call) far faster than
        // SlateDB's executor can drain a batch, forcing many records' requests into one container.
        GeneratorFunction<Long, String> oneKey = i -> "the-only-key";
        DataGeneratorSource<String> source =
                new DataGeneratorSource<>(
                        oneKey, RECORDS, RateLimiterStrategy.perSecond(Long.MAX_VALUE), Types.STRING);

        env.fromSource(source, WatermarkStrategy.noWatermarks(), "keys", Types.STRING)
                .keyBy(s -> s)
                .enableAsyncState()
                .process(new UnchainedUpdateThenRead(obsFile.getAbsolutePath()), Types.STRING)
                .sinkTo(new DiscardingSink<>());

        try {
            env.execute("batch-ordering");

            List<String> lines = Files.readAllLines(obsFile.toPath());
            check("every record was observed", lines.size() == RECORDS, lines.size() + " of " + RECORDS);

            long mismatches = 0;
            long firstMismatchLine = -1;
            String firstMismatchDetail = "";
            for (String line : lines) {
                String[] parts = line.split(" ");
                long expected = Long.parseLong(parts[0]);
                long actual = Long.parseLong(parts[1]);
                if (expected != actual) {
                    mismatches++;
                    if (firstMismatchLine < 0) {
                        firstMismatchLine = expected;
                        firstMismatchDetail = "record " + expected + ": update(" + expected
                                + ") then unchained value() read back " + actual;
                    }
                }
            }
            check(
                    "every record's unchained read sees its own record's write, not an earlier one",
                    mismatches == 0,
                    mismatches == 0
                            ? ""
                            : mismatches + " of " + RECORDS + " mismatched; first: " + firstMismatchDetail);
        } finally {
            deleteRecursively(stateDir);
            obsFile.delete();
        }

        System.out.println();
        System.out.println(
                ok
                        ? "RESULT: PASS - unchained same-key requests within a batch preserve program order"
                        : "RESULT: FAIL");
        if (!ok) {
            System.exit(1);
        }
    }

    /** Fires {@code asyncUpdate(i)} then {@code asyncValue()} unchained; logs {@code "i readBack"} per record. */
    private static final class UnchainedUpdateThenRead
            extends KeyedProcessFunction<String, String, String> {
        private final String obsPath;
        private transient ValueState<Long> state;
        private transient AtomicLong counter;

        UnchainedUpdateThenRead(String obsPath) {
            this.obsPath = obsPath;
        }

        @Override
        public void open(OpenContext ctx) {
            state = getRuntimeContext().getState(new ValueStateDescriptor<>("v", Types.LONG));
            counter = new AtomicLong();
        }

        @Override
        public void processElement(String value, Context ctx, Collector<String> out) {
            long i = counter.incrementAndGet();
            // Deliberately not chained: two independent requests, not one thenCompose unit. This is
            // exactly the shape DESIGN-GAP-PLAN.md Phase 1 says window operators use when they flush
            // buffered rows per (key, window).
            state.asyncUpdate(i);
            state.asyncValue()
                    .thenAccept(
                            readBack -> appendObservation(obsPath, i + " " + (readBack == null ? -1 : readBack)));
        }
    }

    private static synchronized void appendObservation(String path, String line) {
        try {
            Files.writeString(
                    new File(path).toPath(),
                    line + "\n",
                    StandardOpenOption.CREATE,
                    StandardOpenOption.APPEND);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private static void deleteRecursively(File dir) {
        try (Stream<java.nio.file.Path> walk = Files.walk(dir.toPath())) {
            walk.sorted(Comparator.reverseOrder()).map(java.nio.file.Path::toFile).forEach(File::delete);
        } catch (Exception ignore) {
            // Temp cleanup is not one of the things being checked.
        }
    }
}
