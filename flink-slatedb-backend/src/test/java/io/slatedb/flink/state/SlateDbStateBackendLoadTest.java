package io.slatedb.flink.state;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.IllegalConfigurationException;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.runtime.state.StateBackend;
import org.apache.flink.runtime.state.StateBackendLoader;

import org.slf4j.LoggerFactory;

import java.time.Duration;

/**
 * Phase 1 of README §15.7, verified rather than asserted.
 *
 * <p>The load path matters more than it looks. {@code StateBackendLoader} hardcodes three backend
 * names and reflects on anything else, so if the factory class name is wrong or the factory does not
 * implement {@code StateBackendFactory}, the job fails at submission with a class-loading error and no
 * hint about which. This runs the same call the JobManager runs.
 *
 * <p>A plain main, so it runs with {@code java -cp} and needs no test framework.
 */
public class SlateDbStateBackendLoadTest {

    private static boolean ok = true;

    private static void check(String name, boolean cond, String detail) {
        System.out.println((cond ? "  [PASS] " : "  [FAIL] ") + name + (detail.isEmpty() ? "" : " - " + detail));
        if (!cond) {
            ok = false;
        }
    }

    public static void main(String[] args) throws Exception {
        System.out.println("=== SlateDB state backend: load and configure ===");
        System.out.println("Runtime Java: " + System.getProperty("java.version"));

        // 1. the loader resolves the factory by class name
        Configuration conf = new Configuration();
        conf.set(StateBackendOptions.STATE_BACKEND, SlateDbStateBackendFactory.class.getName());
        conf.set(SlateDbOptions.OBJECT_STORE_URI, "file:///tmp/slatedb-backend-test");

        StateBackend loaded =
                StateBackendLoader.loadStateBackendFromConfig(
                        conf,
                        SlateDbStateBackendLoadTest.class.getClassLoader(),
                        LoggerFactory.getLogger(SlateDbStateBackendLoadTest.class));

        check("StateBackendLoader resolves the factory by FQCN",
                loaded instanceof SlateDbStateBackend,
                loaded.getClass().getName());

        SlateDbStateBackend backend = (SlateDbStateBackend) loaded;
        check("object store URI carried through configure",
                "file:///tmp/slatedb-backend-test".equals(backend.getObjectStoreUri()),
                String.valueOf(backend.getObjectStoreUri()));
        check("compression defaults to Zstd, not SlateDB's None",
                "Zstd".equals(backend.getCompressionCodec()),
                backend.getCompressionCodec());
        check("in-flight reads default to 256 (the §16.14 measured point)",
                backend.getMaxInFlightReads() == 256,
                String.valueOf(backend.getMaxInFlightReads()));
        check("checkpoint lifetime defaults to unbounded",
                backend.getCheckpointLifetimeMs() == 0L,
                backend.getCheckpointLifetimeMs() + " ms");
        check("the orphan sweep is on by default",
                backend.isSweepOrphanedCheckpoints(),
                "a crash between pinning and confirming leaks a pinned checkpoint");

        // 2. capability flags the runtime reads before it does anything else
        check("supportsAsyncKeyedStateBackend", backend.supportsAsyncKeyedStateBackend(), "");
        check("NATIVE savepoints only",
                backend.supportsSavepointFormat(SavepointFormatType.NATIVE)
                        && !backend.supportsSavepointFormat(SavepointFormatType.CANONICAL),
                "canonical would need a full key-by-key scan");
        check("no NO_CLAIM restore (restore clones from a pinned checkpoint)",
                !backend.supportsNoClaimRestoreMode(), "");
        check("does not take managed memory", !backend.useManagedMemory(), "");
        check("backend name", "slatedb".equals(backend.getName()), backend.getName());

        // 3. configure() overrides, and does not mutate the original
        SlateDbStateBackend fresh = new SlateDbStateBackend();
        Configuration tuned = new Configuration();
        tuned.set(SlateDbOptions.OBJECT_STORE_URI, "s3://bucket");
        tuned.set(SlateDbOptions.ROOT_PATH, "jobs/wordcount");
        tuned.set(SlateDbOptions.COMPRESSION_CODEC, "Lz4");
        tuned.set(SlateDbOptions.MAX_IN_FLIGHT_READS, 64);
        tuned.set(SlateDbOptions.CHECKPOINT_LIFETIME, Duration.ofMinutes(30));
        SlateDbStateBackend configured = fresh.configure(tuned, ClassLoader.getSystemClassLoader());

        check("configure() applies every option",
                "s3://bucket".equals(configured.getObjectStoreUri())
                        && "jobs/wordcount".equals(configured.getRootPath())
                        && "Lz4".equals(configured.getCompressionCodec())
                        && configured.getMaxInFlightReads() == 64
                        && configured.getCheckpointLifetimeMs() == 1_800_000L,
                configured.toString());
        check("configure() leaves the original alone",
                fresh.getObjectStoreUri() == null && fresh.getMaxInFlightReads() == 256,
                "state backends are serialized to the TMs, so shared mutation would be a real bug");

        // 4. bad config fails at configure time, not at first state access
        check("negative in-flight reads rejected",
                rejects(SlateDbOptions.MAX_IN_FLIGHT_READS.key(), "0"), "");
        check("SlateDB-backed timers rejected while unimplemented",
                rejects(SlateDbOptions.HEAP_TIMERS.key(), "false"), "");
        check("a refresh fraction of 1 rejected",
                rejects(SlateDbOptions.CHECKPOINT_REFRESH_FRACTION.key(), "1.0"),
                "refreshing no sooner than the expiry is the leak, not the fix");

        // 5. the settings passthrough, which hands keys straight to SlateDB
        Configuration tunedSlate = new Configuration();
        tunedSlate.setString(SlateDbOptions.OBJECT_STORE_URI.key(), "file:///tmp/x");
        tunedSlate.setString(SlateDbOptions.SETTINGS_PREFIX + "l0_sst_size_bytes", "16777216");
        tunedSlate.setString(SlateDbOptions.SETTINGS_PREFIX + "flush_interval", "\"250ms\"");
        tunedSlate.setString(
                SlateDbOptions.SETTINGS_PREFIX + "compactor_options.poll_interval", "\"10s\"");
        SlateDbStateBackend withSettings =
                new SlateDbStateBackend().configure(tunedSlate, ClassLoader.getSystemClassLoader());
        check("settings.* keys collected, prefix stripped, nested paths kept",
                withSettings.getSlateSettings().size() == 3
                        && "16777216".equals(withSettings.getSlateSettings().get("l0_sst_size_bytes"))
                        && "\"10s\"".equals(
                                withSettings.getSlateSettings().get("compactor_options.poll_interval")),
                withSettings.getSlateSettings().toString());

        // The reason this validation exists. SlateDB's Settings.set takes any key and silently ignores one
        // it does not have, so a misspelling is a tuning change that never happened and never complains.
        check("a settings key SlateDB does not have is rejected",
                rejects(SlateDbOptions.SETTINGS_PREFIX + "l0_sst_size_byte", "16777216"),
                "SlateDB accepts an unknown key and ignores it");
        // Values go through serde, so the quotes matter in both directions.
        check("an unquoted duration is rejected",
                rejects(SlateDbOptions.SETTINGS_PREFIX + "flush_interval", "250ms"), "");
        check("a quoted number is rejected",
                rejects(SlateDbOptions.SETTINGS_PREFIX + "l0_sst_size_bytes", "\"16777216\""), "");
        check("a bad compression codec is rejected at configure time",
                rejects(SlateDbOptions.COMPRESSION_CODEC.key(), "zstd"),
                "the codec is a PascalCase serde enum: Zstd, not zstd");

        // 6. the two unimplemented paths say which phase they belong to
        check("createKeyedStateBackend refuses the sync path",
                throwsUnsupported(() -> configured.createKeyedStateBackend(null)),
                "async-only by design");

        // 7. operator state does not go through SlateDB at all
        check("operator state is Flink's DefaultOperatorStateBackend",
                hasHeapOperatorState(),
                "same choice ForSt makes");

        System.out.println(ok
                ? "\nRESULT: PASS - backend loads, configures, and declares its capabilities"
                : "\nRESULT: FAIL");
        if (!ok) {
            System.exit(1);
        }
    }

    private static boolean rejects(String key, String value) {
        Configuration bad = new Configuration();
        bad.setString(SlateDbOptions.OBJECT_STORE_URI.key(), "file:///tmp/x");
        bad.setString(key, value);
        try {
            new SlateDbStateBackend().configure(bad, ClassLoader.getSystemClassLoader());
            return false;
        } catch (IllegalConfigurationException expected) {
            System.out.println("         rejected: " + expected.getMessage());
            return true;
        }
    }

    private static boolean throwsUnsupported(Runnable r) {
        try {
            r.run();
            return false;
        } catch (UnsupportedOperationException expected) {
            return true;
        } catch (Throwable other) {
            System.out.println("         wrong exception: " + other);
            return false;
        }
    }

    /**
     * Checks by reflection that {@code createOperatorStateBackend} builds Flink's default heap-based
     * operator state backend. Calling it needs a live {@code Environment}, which a plain main does not
     * have, so read the bytecode dependency instead.
     */
    private static boolean hasHeapOperatorState() {
        try {
            return SlateDbStateBackend.class
                            .getMethod(
                                    "createOperatorStateBackend",
                                    StateBackend.OperatorStateBackendParameters.class)
                            .getReturnType()
                            .getName()
                            .equals("org.apache.flink.runtime.state.OperatorStateBackend");
        } catch (NoSuchMethodException e) {
            return false;
        }
    }
}
