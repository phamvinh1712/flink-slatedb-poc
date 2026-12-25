package io.slatedb.flink.state;

import org.apache.flink.metrics.MetricGroup;

import io.slatedb.uniffi.DefaultMetricsRecorder;
import io.slatedb.uniffi.HistogramMetricValue;
import io.slatedb.uniffi.Metric;
import io.slatedb.uniffi.MetricLabel;
import io.slatedb.uniffi.MetricValue;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.function.Supplier;

/**
 * Publishes SlateDB's own metrics into Flink's metric system.
 *
 * <p>Every series is a gauge, even running counts, since the recorder is pull-only and {@link
 * SlateDbResource} must pass a {@link DefaultMetricsRecorder} in via {@code withMetricsRecorder} or
 * nothing here gets published. This is a curated subset of the recorder's 125 series (README §18):
 * write stalls, native memory, compaction lag, cache effectiveness, object-store request volume, and
 * this backend's own executor numbers, which SlateDB does not know about.
 */
final class SlateDbMetrics {

    private static final Logger LOG = LoggerFactory.getLogger(SlateDbMetrics.class);

    /** Every series the recorder reports is prefixed with this. */
    private static final String PREFIX = "slatedb.";

    /** No labels, for a series that has none. */
    private static final List<MetricLabel> NO_LABELS = List.of();

    private SlateDbMetrics() {}

    /**
     * Registers the gauges under {@code <operator metric group>.slatedb}. {@code executor} is queried
     * lazily since it does not exist until Flink asks for one.
     */
    static void register(
            MetricGroup parent,
            DefaultMetricsRecorder recorder,
            Supplier<SlateDbStateExecutor> executor) {
        MetricGroup group = parent.addGroup("slatedb");

        List<MetricSpec> longMetrics =
                List.of(
                        // l0SstCount climbing toward l0_max_ssts (8 by default) is the stall warning;
                        // backpressureCount is the event itself.
                        new MetricSpec("l0SstCount", () -> longOf(recorder, "db.l0_sst_count")),
                        new MetricSpec("backpressureCount", () -> longOf(recorder, "db.backpressure_count")),
                        new MetricSpec(
                                "l0StallCount",
                                () -> labeled(recorder, "db.l0_stall_count", "type", "num_ssts")),
                        new MetricSpec(
                                "l0StallCountPerKey",
                                () -> labeled(recorder, "db.l0_stall_count", "type", "num_ssts_per_key")),
                        // Native memory: Rust-side allocation a healthy JVM heap would not show.
                        new MetricSpec("memSizeBytes", () -> longOf(recorder, "db.total_mem_size_bytes")),
                        new MetricSpec(
                                "walBufferBytes", () -> longOf(recorder, "db.wal_buffer_estimated_bytes")),
                        new MetricSpec("writeOps", () -> longOf(recorder, "db.write_ops")),
                        new MetricSpec(
                                "memtableFlushes", () -> longOf(recorder, "db.immutable_memtable_flushes")),
                        // compactionAgeSecs reads 0 before the first compaction rather than 56 years of epoch lag.
                        new MetricSpec(
                                "compactionAgeSecs",
                                () -> {
                                    long last =
                                            longOf(recorder, "compactor.last_compaction_timestamp_sec");
                                    return last <= 0 ? 0L : System.currentTimeMillis() / 1000 - last;
                                }),
                        // Block cache by entry kind: index/filter misses cost a round trip, data misses mean
                        // the working set does not fit.
                        new MetricSpec("cacheHitData", () -> cacheAccess(recorder, "data_block", "hit")),
                        new MetricSpec("cacheMissData", () -> cacheAccess(recorder, "data_block", "miss")),
                        new MetricSpec("cacheHitIndex", () -> cacheAccess(recorder, "index", "hit")),
                        new MetricSpec("cacheMissIndex", () -> cacheAccess(recorder, "index", "miss")),
                        new MetricSpec("cacheHitFilter", () -> cacheAccess(recorder, "filter", "hit")),
                        new MetricSpec("cacheMissFilter", () -> cacheAccess(recorder, "filter", "miss")),
                        // Object-store requests summed over API names within one op: get_range bills as get.
                        new MetricSpec("objectStoreGets", () -> requestCount(recorder, "get")),
                        new MetricSpec("objectStorePuts", () -> requestCount(recorder, "put")),
                        new MetricSpec("objectStoreDeletes", () -> requestCount(recorder, "delete")),
                        new MetricSpec(
                                "objectStoreErrors", () -> sumByName(recorder, "object_store.error_count")),
                        // This backend's own numbers, which SlateDB knows nothing about. readsInFlight pinned
                        // at state.backend.slatedb.executor.max-in-flight-reads means the executor is the queue.
                        new MetricSpec(
                                "readsInFlight",
                                () -> {
                                    SlateDbStateExecutor e = executor.get();
                                    return e == null ? 0L : e.readsInFlight();
                                }),
                        new MetricSpec(
                                "batchesInFlight",
                                () -> {
                                    SlateDbStateExecutor e = executor.get();
                                    return e == null ? 0L : e.batchesInFlight();
                                }));
        for (MetricSpec spec : longMetrics) {
            gauge(group, spec.name(), spec.read());
        }

        // Object-store latency: a histogram's own sum over its own count, one number per gauge rather
        // than 20 series of bucket boundaries per subtask.
        List<DoubleMetricSpec> doubleMetrics =
                List.of(
                        new DoubleMetricSpec(
                                "objectStoreGetLatencyMsAvg", () -> averageMillis(recorder, "get", "db")),
                        new DoubleMetricSpec(
                                "objectStorePutLatencyMsAvg", () -> averageMillis(recorder, "put", "db")));
        for (DoubleMetricSpec spec : doubleMetrics) {
            doubleGauge(group, spec.name(), spec.read());
        }

        LOG.info("Registered SlateDB metrics under {}", group.getMetricIdentifier("slatedb"));
    }

    /** One long-valued gauge: its Flink metric name and how to read its current value. */
    private record MetricSpec(String name, Supplier<Long> read) {}

    /** One double-valued gauge - see {@link #doubleGauge} for why doubles need their own type. */
    private record DoubleMetricSpec(String name, DoubleRead read) {}

    /**
     * Registers one gauge with its read wrapped in try/catch. The recorder is a native handle, so a
     * scrape landing after shutdown would otherwise throw once per interval forever.
     */
    private static void gauge(MetricGroup group, String name, Supplier<Long> read) {
        group.gauge(
                name,
                () -> {
                    try {
                        return read.get();
                    } catch (Throwable t) {
                        LOG.debug("SlateDB metric {} could not be read", name, t);
                        return 0L;
                    }
                });
    }

    /** One unlabelled series, as a long. Zero when the database has not reported it yet. */
    private static long longOf(DefaultMetricsRecorder recorder, String name) {
        return scalar(recorder.metricByNameAndLabels(PREFIX + name, NO_LABELS));
    }

    /** One series picked out by a single label. */
    private static long labeled(
            DefaultMetricsRecorder recorder, String name, String key, String value) {
        return scalar(
                recorder.metricByNameAndLabels(PREFIX + name, List.of(new MetricLabel(key, value))));
    }

    /**
     * A {@code db_cache.access_count} series. SlateDB owns the label order, not this code, so it scans
     * by label instead of guessing {@code (entry_kind, result)}. A wrong guess reads 0 silently.
     */
    private static long cacheAccess(
            DefaultMetricsRecorder recorder, String entryKind, String result) {
        for (Metric metric : recorder.metricsByName(PREFIX + "db_cache.access_count")) {
            if (hasLabel(metric, "entry_kind", entryKind) && hasLabel(metric, "result", result)) {
                return scalar(metric);
            }
        }
        return 0L;
    }

    /**
     * Object-store requests for one op (get, put, or delete), summed over every API name inside it. A
     * data read bills as {@code get_range} and a manifest read as {@code get}; both count as one GET.
     */
    private static long requestCount(DefaultMetricsRecorder recorder, String op) {
        long total = 0;
        for (Metric metric : recorder.metricsByName(PREFIX + "object_store.request_count")) {
            if (hasLabel(metric, "op", op)) {
                total += scalar(metric);
            }
        }
        return total;
    }

    /** Every series under one name, added up. */
    private static long sumByName(DefaultMetricsRecorder recorder, String name) {
        long total = 0;
        for (Metric metric : recorder.metricsByName(PREFIX + name)) {
            total += scalar(metric);
        }
        return total;
    }

    /**
     * Mean object-store latency in ms for one op, over one component's histograms, weighted by each API
     * name's own request count. Hides the tail latency that §11 cares about; the histogram itself keeps
     * the buckets.
     */
    private static double averageMillis(
            DefaultMetricsRecorder recorder, String op, String component) {
        double sumSeconds = 0;
        long count = 0;
        for (Metric metric : recorder.metricsByName(PREFIX + "object_store.request_duration_seconds")) {
            if (!hasLabel(metric, "op", op) || !hasLabel(metric, "component", component)) {
                continue;
            }
            if (metric.value() instanceof MetricValue.Histogram histogram) {
                HistogramMetricValue value = histogram.v1();
                sumSeconds += value.sum();
                count += value.count();
            }
        }
        return count == 0 ? 0.0 : sumSeconds * 1000.0 / count;
    }

    /** Reads whichever of the three scalar variants a metric holds. Absent or a histogram reads as 0. */
    private static long scalar(Metric metric) {
        if (metric == null) {
            return 0L;
        }
        MetricValue value = metric.value();
        if (value instanceof MetricValue.Gauge gauge) {
            return gauge.v1();
        }
        if (value instanceof MetricValue.Counter counter) {
            return counter.v1();
        }
        if (value instanceof MetricValue.UpDownCounter updown) {
            return updown.v1();
        }
        return 0L;
    }

    private static boolean hasLabel(Metric metric, String key, String value) {
        for (MetricLabel label : metric.labels()) {
            if (label.key().equals(key) && label.value().equals(value)) {
                return true;
            }
        }
        return false;
    }

    /**
     * A double-valued gauge, kept separate from {@link #gauge}. A lambda returning a primitive fits both
     * {@code Supplier<Long>} and {@code DoubleRead} through boxing, so an overload would be ambiguous at
     * the call site. Doubles exist because a latency mean under half a millisecond rounds to 0 as a long.
     */
    private static void doubleGauge(MetricGroup group, String name, DoubleRead read) {
        group.gauge(
                name,
                () -> {
                    try {
                        return read.get();
                    } catch (Throwable t) {
                        LOG.debug("SlateDB metric {} could not be read", name, t);
                        return 0.0;
                    }
                });
    }

    /** A gauge body returning a double, so the overload above can tell itself from the long one. */
    private interface DoubleRead {
        double get();
    }
}
