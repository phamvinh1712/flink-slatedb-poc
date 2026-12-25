package io.slatedb.flink.state;

import org.apache.flink.api.common.JobID;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.state.AbstractStateBackend;
import org.apache.flink.runtime.state.CheckpointStorage;
import org.apache.flink.runtime.state.ConfigurableStateBackend;
import org.apache.flink.runtime.state.storage.FileSystemCheckpointStorage;
import org.apache.flink.runtime.state.v2.StateBackendTestV2Base;
import org.apache.flink.testutils.junit.extensions.parameterized.NoOpTestExtension;

import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

/**
 * Flink's own async-backend test suite (TEST-PLAN.md §7): snapshot round-trip, scale up, scale down,
 * key-grouped priority queues, and value-state TTL, driven through {@code MockEnvironment} with no
 * MiniCluster.
 *
 * <p>{@code B} is unused by the two methods this class implements, and does not otherwise appear
 * anywhere in {@code StateBackendTestV2Base} outside the class's own type signature (confirmed by
 * decompiling the 2.3.0 class file: no field or method references {@code B}), so
 * {@code AbstractStateBackend} stands in even though {@link SlateDbStateBackend} does not extend it.
 *
 * <p>{@code @ExtendWith(NoOpTestExtension.class)} rather than ForSt's own {@code
 * ParameterizedTestExtension}: ForSt parameterizes its V2 test across local/remote-dir and restore-mode
 * combinations, none of which apply here, so the no-parameters provider runs each {@code @TestTemplate}
 * method once - {@code @TestTemplate} needs a registered invocation-context provider or every test
 * fails validation, and this is the simplest one that fits.
 *
 * <p>Run with {@code mvn test} (surefire carries the native-access flag and library path this module
 * needs everywhere else - see the {@code pom.xml} build section).
 */
@ExtendWith(NoOpTestExtension.class)
class SlateDbStateBackendV2Test extends StateBackendTestV2Base<AbstractStateBackend> {

    @TempDir private Path tempDir;

    @Override
    protected ConfigurableStateBackend getStateBackend() throws Exception {
        Configuration conf = new Configuration();
        conf.setString(SlateDbOptions.OBJECT_STORE_URI.key(), "file:///");
        // The store root is "/", so the path is the absolute path minus its leading slash - the same
        // idiom every other test in this module uses (TEST-PLAN.md §3 rule 5).
        conf.setString(SlateDbOptions.ROOT_PATH.key(), tempDir.toAbsolutePath().toString().substring(1));
        return new SlateDbStateBackend().configure(conf, getClass().getClassLoader());
    }

    @Override
    protected void restoreJob() throws Exception {
        jobID = new JobID();
        env = buildMockEnv();
    }

    @Override
    protected CheckpointStorage getCheckpointStorage() throws Exception {
        // The base class's default implementation casts getStateBackend()'s result to CheckpointStorage,
        // which SlateDbStateBackend does not implement - its checkpoints are SlateDB's own detached
        // checkpoints, not Flink's generic CheckpointStorageAccess format. A plain filesystem location
        // is enough: nothing here exercises Flink's checkpoint stream format, only this backend's.
        return new FileSystemCheckpointStorage(tempDir.toUri());
    }
}
