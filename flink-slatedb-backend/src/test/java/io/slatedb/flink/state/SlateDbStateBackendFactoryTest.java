package io.slatedb.flink.state;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.IllegalConfigurationException;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * COVERAGE-GAP-PLAN.md Phase 8 item 2: {@link SlateDbStateBackendFactory#createFromConfig} is a
 * one-line delegation to {@code new SlateDbStateBackend().configure(...)} - this pins that the
 * delegation loses nothing, rather than re-testing {@code configure()}'s own validation (that is
 * {@link SlateDbOptionsTest}'s job).
 */
class SlateDbStateBackendFactoryTest {

    @Test
    void factoryProducesABackendWithTheSameResolvedOptionsAsConfigureDirectly() {
        Configuration conf = new Configuration();
        conf.setString(SlateDbOptions.OBJECT_STORE_URI.key(), "file:///");
        conf.setString(SlateDbOptions.ROOT_PATH.key(), "some/root");
        conf.setString(SlateDbOptions.COMPRESSION_CODEC.key(), "None");
        conf.set(SlateDbOptions.MAX_IN_FLIGHT_READS, 64);
        conf.set(SlateDbOptions.CHECKPOINT_LIFETIME, Duration.ofMinutes(5));
        conf.set(SlateDbOptions.CHECKPOINT_REFRESH_FRACTION, 0.5);
        conf.set(SlateDbOptions.CHECKPOINT_SWEEP_ORPHANS, false);

        SlateDbStateBackend viaConfigure =
                new SlateDbStateBackend().configure(conf, getClass().getClassLoader());
        SlateDbStateBackend viaFactory =
                new SlateDbStateBackendFactory().createFromConfig(conf, getClass().getClassLoader());

        assertThat(viaFactory.getObjectStoreUri()).isEqualTo(viaConfigure.getObjectStoreUri());
        assertThat(viaFactory.getRootPath()).isEqualTo(viaConfigure.getRootPath());
        assertThat(viaFactory.getCompressionCodec()).isEqualTo(viaConfigure.getCompressionCodec());
        assertThat(viaFactory.getMaxInFlightReads()).isEqualTo(viaConfigure.getMaxInFlightReads());
        assertThat(viaFactory.getCheckpointLifetimeMs()).isEqualTo(viaConfigure.getCheckpointLifetimeMs());
        assertThat(viaFactory.getCheckpointRefreshFraction())
                .isEqualTo(viaConfigure.getCheckpointRefreshFraction());
        assertThat(viaFactory.isSweepOrphanedCheckpoints())
                .isEqualTo(viaConfigure.isSweepOrphanedCheckpoints());
        assertThat(viaFactory.getName()).isEqualTo(viaConfigure.getName());
    }

    @Test
    void factoryPropagatesConfigurationRejectionRatherThanSwallowingIt() {
        Configuration conf = new Configuration();
        conf.set(SlateDbOptions.MAX_IN_FLIGHT_READS, -1);

        assertThatThrownBy(
                        () ->
                                new SlateDbStateBackendFactory()
                                        .createFromConfig(conf, getClass().getClassLoader()))
                .isInstanceOf(IllegalConfigurationException.class)
                .hasMessageContaining(SlateDbOptions.MAX_IN_FLIGHT_READS.key());
    }
}
