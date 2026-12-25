package io.slatedb.flink.state;

import org.apache.flink.configuration.IllegalConfigurationException;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.runtime.state.StateBackendFactory;

/**
 * Loads {@link SlateDbStateBackend} from job config. {@code StateBackendLoader} recognizes only
 * hashmap, rocksdb, and forst by name, so any other backend names this class directly:
 *
 * <pre>
 * state.backend.type: io.slatedb.flink.state.SlateDbStateBackendFactory
 * </pre>
 */
public class SlateDbStateBackendFactory implements StateBackendFactory<SlateDbStateBackend> {

    @Override
    public SlateDbStateBackend createFromConfig(ReadableConfig config, ClassLoader classLoader)
            throws IllegalConfigurationException {
        return new SlateDbStateBackend().configure(config, classLoader);
    }
}
