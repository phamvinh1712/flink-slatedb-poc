package io.slatedb.flink.state;

import java.util.concurrent.Executor;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.ForkJoinWorkerThread;
import java.util.concurrent.atomic.AtomicInteger;

final class SlateDbCallbackPool {

    private static final AtomicInteger THREAD_COUNT = new AtomicInteger();

    private static final ForkJoinPool POOL =
            new ForkJoinPool(
                    Math.max(2, Runtime.getRuntime().availableProcessors()),
                    SlateDbCallbackPool::newThread,
                    null,
                    true);

    private SlateDbCallbackPool() {}

    static Executor executor() {
        return POOL;
    }

    private static ForkJoinWorkerThread newThread(ForkJoinPool pool) {
        ForkJoinWorkerThread thread = ForkJoinPool.defaultForkJoinWorkerThreadFactory.newThread(pool);
        thread.setName("slatedb-callback-" + THREAD_COUNT.incrementAndGet());
        thread.setContextClassLoader(SlateDbCallbackPool.class.getClassLoader());
        return thread;
    }
}
