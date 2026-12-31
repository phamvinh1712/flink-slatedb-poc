package io.slatedb.flink.state;

import org.apache.flink.util.FlinkRuntimeException;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SlateDbFuturesTest {

    @Test
    void awaitFailsWhenTheFutureDoesNotCompleteInTime() {
        assertThatThrownBy(() -> SlateDbFutures.await(new CompletableFuture<>(), Duration.ofMillis(50)))
                .isInstanceOf(FlinkRuntimeException.class)
                .hasMessageContaining("did not complete");
    }

    @Test
    void awaitReturnsTheValueOfACompletedFuture() throws Exception {
        assertThat(SlateDbFutures.await(CompletableFuture.completedFuture(7L), Duration.ofSeconds(1)))
                .isEqualTo(7L);
    }
}
