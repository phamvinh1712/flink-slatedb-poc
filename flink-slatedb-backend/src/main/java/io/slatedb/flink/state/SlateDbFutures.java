package io.slatedb.flink.state;

import org.apache.flink.util.FlinkRuntimeException;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

final class SlateDbFutures {

    private SlateDbFutures() {}

    static <T> T await(CompletableFuture<T> future, Duration timeout) throws Exception {
        try {
            return future.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            throw new FlinkRuntimeException(
                    "SlateDB operation did not complete within " + timeout.toSeconds() + " s", e);
        }
    }
}
