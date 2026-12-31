package io.slatedb.flink.state;

import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.IllegalConfigurationException;
import org.apache.flink.core.fs.CloseableRegistry;
import org.apache.flink.metrics.groups.UnregisteredMetricsGroup;
import org.apache.flink.runtime.operators.testutils.MockEnvironment;
import org.apache.flink.runtime.state.KeyGroupRange;
import org.apache.flink.runtime.state.KeyedStateBackendParametersImpl;
import org.apache.flink.runtime.state.ttl.TtlTimeProvider;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.time.Duration;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * COVERAGE-GAP-PLAN.md Phase 8 item 1: {@code SlateDbOptions} set through {@code configure()} and
 * read back, the leading-slash root-path rule TEST-PLAN.md §3 documents as "tribal knowledge"
 * today, settings-JSON passthrough precedence and rejection, cluster-then-job config merging, and
 * numeric options rejected before any DB opens. No MiniCluster; the one case that needs a real
 * backend open ({@link #unstrippedRootPathFailsOnlyWhenTheBackendActuallyOpens}) builds the
 * minimal {@code MockEnvironment}/{@code KeyedStateBackendParametersImpl} setup inline rather than
 * pulling in the full phase 1 harness, since every other case here never needs a DB at all.
 */
class SlateDbOptionsTest {

    // ==================================================================================
    // Every option, set through configure() and read back.
    // ==================================================================================

    @Test
    void everyOptionSetThroughConfigureIsReadBackCorrectly() {
        Configuration conf = new Configuration();
        conf.setString(SlateDbOptions.OBJECT_STORE_URI.key(), "file:///");
        conf.setString(SlateDbOptions.ROOT_PATH.key(), "some/root");
        conf.setString(SlateDbOptions.COMPRESSION_CODEC.key(), "None");
        conf.set(SlateDbOptions.MAX_IN_FLIGHT_READS, 64);
        conf.set(SlateDbOptions.CHECKPOINT_LIFETIME, Duration.ofHours(2));
        conf.set(SlateDbOptions.CHECKPOINT_REFRESH_FRACTION, 0.5);
        conf.set(SlateDbOptions.CHECKPOINT_SWEEP_ORPHANS, false);
        conf.set(SlateDbOptions.HEAP_TIMERS, true);

        SlateDbStateBackend backend = new SlateDbStateBackend().configure(conf, getClass().getClassLoader());

        assertThat(backend.getObjectStoreUri()).isEqualTo("file:///");
        assertThat(backend.getRootPath()).isEqualTo("some/root");
        assertThat(backend.getCompressionCodec()).isEqualTo("None");
        assertThat(backend.getMaxInFlightReads()).isEqualTo(64);
        assertThat(backend.getCheckpointLifetimeMs()).isEqualTo(Duration.ofHours(2).toMillis());
        assertThat(backend.getCheckpointRefreshFraction()).isEqualTo(0.5);
        assertThat(backend.isSweepOrphanedCheckpoints()).isFalse();
    }

    @Test
    void unconfiguredBackendHasSlateDbOptionsOwnDefaults() {
        SlateDbStateBackend backend = new SlateDbStateBackend();
        assertThat(backend.getObjectStoreUri()).isNull();
        assertThat(backend.getRootPath()).isEqualTo(SlateDbOptions.ROOT_PATH.defaultValue());
        assertThat(backend.getCompressionCodec()).isEqualTo(SlateDbOptions.COMPRESSION_CODEC.defaultValue());
        assertThat(backend.getMaxInFlightReads()).isEqualTo(SlateDbOptions.MAX_IN_FLIGHT_READS.defaultValue());
        assertThat(backend.getCheckpointLifetimeMs())
                .isEqualTo(SlateDbOptions.CHECKPOINT_LIFETIME.defaultValue().toMillis());
        assertThat(backend.getCheckpointRefreshFraction())
                .isEqualTo(SlateDbOptions.CHECKPOINT_REFRESH_FRACTION.defaultValue());
        assertThat(backend.isSweepOrphanedCheckpoints())
                .isEqualTo(SlateDbOptions.CHECKPOINT_SWEEP_ORPHANS.defaultValue());
    }

    // ==================================================================================
    // file:///, leading-slash-stripped root path: the working combination and the failure
    // (TEST-PLAN.md §3 rule 5).
    // ==================================================================================

    @Test
    void workingCombinationOpensAndTheLeadingSlashOnRootPathAloneIsToleratedNotRejected(
            @TempDir File tempDir) throws Exception {
        // The working combination TEST-PLAN.md §3 documents: file:///, root path with its leading
        // slash stripped.
        Configuration good = new Configuration();
        good.setString(SlateDbOptions.OBJECT_STORE_URI.key(), "file:///");
        good.setString(SlateDbOptions.ROOT_PATH.key(), tempDir.getAbsolutePath().substring(1));
        SlateDbStateBackend goodBackend = new SlateDbStateBackend().configure(good, getClass().getClassLoader());
        SlateDbKeyedStateBackend<String> opened = openMinimalBackend(goodBackend, tempDir);
        opened.close();

        // Pinning what actually happens, not what the rule's prose implies: leaving the root
        // path's own leading slash in place does NOT throw for a file:/// store - the resulting
        // double slash (file:/// + /abs/path) still resolves to a valid local directory, and this
        // backend opens successfully. TEST-PLAN.md §3's rule is still the right convention to
        // follow (it very likely matters for a real object store like S3, where a leading slash
        // in a key is not just tolerated the way a filesystem tolerates a double slash), but this
        // specific "file:///, leading slash left in" combination is not the failure case its own
        // prose ("ObjectStore.resolve rejects a path in the URI") describes.
        Configuration rootPathWithSlash = new Configuration();
        rootPathWithSlash.setString(SlateDbOptions.OBJECT_STORE_URI.key(), "file:///");
        rootPathWithSlash.setString(
                SlateDbOptions.ROOT_PATH.key(), tempDir.toPath().resolve("also-fine").toString());
        SlateDbStateBackend toleratedBackend =
                new SlateDbStateBackend().configure(rootPathWithSlash, getClass().getClassLoader());
        SlateDbKeyedStateBackend<String> alsoOpened = openMinimalBackend(toleratedBackend, tempDir);
        alsoOpened.close();

        // The failure "a path in the URI" actually names: putting the directory directly into the
        // object-store URI itself, rather than splitting it into uri=file:/// plus a separate
        // root-path. ObjectStore.resolve rejects this.
        Configuration pathInUri = new Configuration();
        pathInUri.setString(SlateDbOptions.OBJECT_STORE_URI.key(), "file://" + tempDir.getAbsolutePath());
        SlateDbStateBackend pathInUriBackend =
                new SlateDbStateBackend().configure(pathInUri, getClass().getClassLoader());
        assertThatThrownBy(() -> openMinimalBackend(pathInUriBackend, tempDir))
                .as("a path embedded directly in the object-store URI, rather than split into a"
                        + " separate root-path, is what ObjectStore.resolve actually rejects")
                .isNotNull();
    }

    @SuppressWarnings("unchecked")
    private static SlateDbKeyedStateBackend<String> openMinimalBackend(
            SlateDbStateBackend backend, File tempDir) throws Exception {
        MockEnvironment env =
                MockEnvironment.builder().setUserCodeClassLoader(SlateDbOptionsTest.class.getClassLoader()).build();
        return (SlateDbKeyedStateBackend<String>)
                backend.createAsyncKeyedStateBackend(
                        new KeyedStateBackendParametersImpl<>(
                                env,
                                env.getJobID(),
                                "test_op",
                                org.apache.flink.api.common.typeutils.base.StringSerializer.INSTANCE,
                                1,
                                new KeyGroupRange(0, 0),
                                env.getTaskKvStateRegistry(),
                                TtlTimeProvider.DEFAULT,
                                new UnregisteredMetricsGroup(),
                                (name, value) -> {},
                                Collections.emptyList(),
                                new CloseableRegistry(),
                                1.0));
    }

    // ==================================================================================
    // Settings-JSON passthrough precedence and rejection.
    // ==================================================================================

    @Test
    void settingsPassthroughWinsOverTheTypedCompressionCodecOption() throws Exception {
        // SlateDbSettingsBuilder.build applies the named option first, the passthrough last, so a
        // settings.compression_codec entry (if someone writes one) overrides the typed option.
        // "None" is this backend's own sentinel meaning "do not call apply() at all" (see build()'s
        // guard) - it is not a real SlateDB codec variant, so the two values here must both be
        // real ones (Snappy/Zlib/Lz4/Zstd) or the passthrough call itself fails before precedence
        // is even in question.
        Configuration conf = new Configuration();
        conf.setString(SlateDbOptions.COMPRESSION_CODEC.key(), "Zstd");
        conf.setString(SlateDbOptions.SETTINGS_PREFIX + "compression_codec", "\"Lz4\"");

        var passthrough = SlateDbSettingsBuilder.collect(conf);
        assertThat(passthrough).containsEntry("compression_codec", "\"Lz4\"");

        try (var settings = SlateDbSettingsBuilder.build("Zstd", passthrough)) {
            assertThat(settings.toJsonString()).contains("\"compression_codec\":\"Lz4\"");
        }
    }

    @Test
    void invalidSettingsJsonFailsNamingTheOffendingKey() {
        Configuration conf = new Configuration();
        conf.setString(SlateDbOptions.OBJECT_STORE_URI.key(), "file:///");
        // l0_sst_size_bytes is numeric; a quoted string value is invalid JSON for that field.
        conf.setString(SlateDbOptions.SETTINGS_PREFIX + "l0_sst_size_bytes", "\"not-a-number\"");

        assertThatThrownBy(() -> new SlateDbStateBackend().configure(conf, getClass().getClassLoader()))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining("l0_sst_size_bytes");
    }

    @Test
    void unknownSettingsKeyFailsRatherThanSilentlyDoingNothing() {
        Configuration conf = new Configuration();
        conf.setString(SlateDbOptions.OBJECT_STORE_URI.key(), "file:///");
        conf.setString(SlateDbOptions.SETTINGS_PREFIX + "this_key_does_not_exist", "1");

        assertThatThrownBy(() -> new SlateDbStateBackend().configure(conf, getClass().getClassLoader()))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining("this_key_does_not_exist");
    }

    private void assertRejected(String key, String value) {
        Configuration conf = new Configuration();
        conf.setString(key, value);
        assertThatThrownBy(() -> new SlateDbStateBackend().configure(conf, getClass().getClassLoader()))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining(key);
    }

    @Test
    void settingsDefaultTtlIsRejectedBecauseItExpiresStateUnderFlink() {
        assertRejected(SlateDbOptions.SETTINGS_PREFIX + "default_ttl", "60000");
    }

    @Test
    void settingsWalEnabledIsRejectedBecauseARestoreCloneNeedsTheWalOff() {
        assertRejected(SlateDbOptions.SETTINGS_PREFIX + "wal_enabled", "true");
    }

    @Test
    void gcMinAgeBelowTheSafetyWindowIsRejectedOnEveryPath() {
        assertRejected(
                SlateDbOptions.SETTINGS_PREFIX + "garbage_collector_options.manifest_options.min_age",
                "\"299s\"");
        assertRejected(
                SlateDbOptions.SETTINGS_PREFIX + "garbage_collector_options.wal_options",
                "{\"interval\":\"60s\",\"min_age\":\"500ms\",\"dry_run\":false}");
    }

    @Test
    void raisedGcMinAgeAndDisabledGcAreAccepted() {
        Configuration raised = new Configuration();
        raised.setString(
                SlateDbOptions.SETTINGS_PREFIX + "garbage_collector_options.manifest_options.min_age",
                "\"86400s\"");
        new SlateDbStateBackend().configure(raised, getClass().getClassLoader());

        Configuration disabled = new Configuration();
        disabled.setString(SlateDbOptions.SETTINGS_PREFIX + "garbage_collector_options", "null");
        new SlateDbStateBackend().configure(disabled, getClass().getClassLoader());
    }

    // ==================================================================================
    // Cluster-config-then-job-config merge (configure() called twice).
    // ==================================================================================

    @Test
    void aSecondConfigureCallMergesOverThePreviousResolvedValues() {
        Configuration clusterConf = new Configuration();
        clusterConf.setString(SlateDbOptions.OBJECT_STORE_URI.key(), "file:///");
        clusterConf.setString(SlateDbOptions.ROOT_PATH.key(), "cluster/root");
        clusterConf.set(SlateDbOptions.MAX_IN_FLIGHT_READS, 64);
        SlateDbStateBackend afterCluster =
                new SlateDbStateBackend().configure(clusterConf, getClass().getClassLoader());

        Configuration jobConf = new Configuration();
        jobConf.set(SlateDbOptions.MAX_IN_FLIGHT_READS, 128);
        SlateDbStateBackend afterJob = afterCluster.configure(jobConf, getClass().getClassLoader());

        // The job config overrides what it sets...
        assertThat(afterJob.getMaxInFlightReads()).isEqualTo(128);
        // ...and preserves what the cluster config set and the job config left alone.
        assertThat(afterJob.getObjectStoreUri()).isEqualTo("file:///");
        assertThat(afterJob.getRootPath()).isEqualTo("cluster/root");
    }

    // ==================================================================================
    // Numeric options rejected before any DB opens.
    // ==================================================================================

    @Test
    void nonPositiveMaxInFlightReadsIsRejectedBeforeAnyDbOpens() {
        Configuration conf = new Configuration();
        conf.set(SlateDbOptions.MAX_IN_FLIGHT_READS, 0);
        assertThatThrownBy(() -> new SlateDbStateBackend().configure(conf, getClass().getClassLoader()))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining(SlateDbOptions.MAX_IN_FLIGHT_READS.key());
    }

    @Test
    void negativeCheckpointLifetimeIsRejectedBeforeAnyDbOpens() {
        Configuration conf = new Configuration();
        conf.setString(SlateDbOptions.CHECKPOINT_LIFETIME.key(), "-1 s");
        assertThatThrownBy(() -> new SlateDbStateBackend().configure(conf, getClass().getClassLoader()))
                .isInstanceOf(Exception.class);
    }

    @Test
    void finiteCheckpointLifetimeBelowOneHourIsRejectedBeforeAnyDbOpens() {
        assertRejected(SlateDbOptions.CHECKPOINT_LIFETIME.key(), "59 min");
    }

    @Test
    void checkpointRefreshFractionOutsideZeroToOneIsRejectedBeforeAnyDbOpens() {
        Configuration atZero = new Configuration();
        atZero.set(SlateDbOptions.CHECKPOINT_REFRESH_FRACTION, 0.0);
        assertThatThrownBy(() -> new SlateDbStateBackend().configure(atZero, getClass().getClassLoader()))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining(SlateDbOptions.CHECKPOINT_REFRESH_FRACTION.key());

        Configuration atOne = new Configuration();
        atOne.set(SlateDbOptions.CHECKPOINT_REFRESH_FRACTION, 1.0);
        assertThatThrownBy(() -> new SlateDbStateBackend().configure(atOne, getClass().getClassLoader()))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining(SlateDbOptions.CHECKPOINT_REFRESH_FRACTION.key());
    }

    @Test
    void heapTimersFalseIsRejectedBeforeAnyDbOpens() {
        Configuration conf = new Configuration();
        conf.set(SlateDbOptions.HEAP_TIMERS, false);
        assertThatThrownBy(() -> new SlateDbStateBackend().configure(conf, getClass().getClassLoader()))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining(SlateDbOptions.HEAP_TIMERS.key());
    }

    @Test
    void nonPositiveNumRetainedCheckpointsIsRejectedBeforeAnyDbOpens() {
        Configuration conf = new Configuration();
        conf.set(CheckpointingOptions.MAX_RETAINED_CHECKPOINTS, 0);
        assertThatThrownBy(() -> new SlateDbStateBackend().configure(conf, getClass().getClassLoader()))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining(CheckpointingOptions.MAX_RETAINED_CHECKPOINTS.key());
    }
}
