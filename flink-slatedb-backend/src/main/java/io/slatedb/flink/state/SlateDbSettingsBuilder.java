package io.slatedb.flink.state;

import org.apache.flink.configuration.IllegalConfigurationException;
import org.apache.flink.configuration.ReadableConfig;

import io.slatedb.uniffi.Settings;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Turns {@code state.backend.slatedb.settings.*} entries into a SlateDB {@link Settings}. SlateDB has
 * about forty settings, and mirroring them all as typed Flink options would mean forty pieces of code
 * that drift from every SlateDB release, so the whole set passes through {@code Settings.set} as JSON:
 * a string value needs quotes ({@code "250ms"}), a numeric one must not have them, and a dotted path
 * reaches a nested field (§16.22 has the compression-codec case of the same trap). A key SlateDB
 * doesn't recognize is accepted and changes nothing, so this class compares the settings JSON before
 * and after each key and rejects one that changed nothing.
 */
final class SlateDbSettingsBuilder {

    private static final Logger LOG = LoggerFactory.getLogger(SlateDbSettingsBuilder.class);

    private static final String DEFAULT_TTL = "default_ttl";

    private static final String WAL_ENABLED = "wal_enabled";

    private static final long GC_MIN_AGE_FLOOR_SECONDS = 300;

    private static final Pattern MIN_AGE = Pattern.compile("\"min_age\":\"(?:(\\d+)s)?[^\"]*\"");

    private SlateDbSettingsBuilder() {}

    /**
     * Collects the passthrough entries out of a Flink config, in key order: sorted, so settings apply
     * the same way on every subtask and the log line reads the same ({@code ReadableConfig} hands back
     * a {@code HashMap}, whose order isn't).
     */
    static Map<String, String> collect(ReadableConfig config) {
        Map<String, String> passthrough = new TreeMap<>();
        for (Map.Entry<String, String> entry : config.toMap().entrySet()) {
            if (entry.getKey().startsWith(SlateDbOptions.SETTINGS_PREFIX)) {
                String key = entry.getKey().substring(SlateDbOptions.SETTINGS_PREFIX.length());
                passthrough.put(key, entry.getValue());
            }
        }
        return passthrough;
    }

    /**
     * Builds the settings a database opens with: SlateDB's defaults, then the compression codec, then
     * the passthrough on top, since someone who writes {@code settings.compression_codec} means it, and
     * having the named option quietly win would be the more surprising of the two.
     *
     * @return a fresh {@code Settings}, which the caller owns and must close
     */
    static Settings build(String compressionCodec, Map<String, String> passthrough) {
        if (passthrough.containsKey(DEFAULT_TTL)) {
            throw new IllegalConfigurationException(
                    SlateDbOptions.SETTINGS_PREFIX
                            + DEFAULT_TTL
                            + " is not supported: SlateDB would expire rows that Flink still "
                            + "expects to read. Set the TTL on the state descriptor instead.");
        }
        if (passthrough.containsKey(WAL_ENABLED)) {
            throw new IllegalConfigurationException(
                    SlateDbOptions.SETTINGS_PREFIX
                            + WAL_ENABLED
                            + " is not supported: the backend runs with the WAL off, because a "
                            + "restore clones with a key range and SlateDB refuses that on a "
                            + "database with a WAL.");
        }
        Settings settings = Settings._default();
        try {
            apply(settings, WAL_ENABLED, WAL_ENABLED, "false");
            if (!"None".equalsIgnoreCase(compressionCodec)) {
                // The setter takes JSON, and the codec goes through serde on the PascalCase enum, so the
                // value has to arrive quoted. §16.22 pinned this down: "zstd" is rejected, "Zstd" is not.
                apply(
                        settings,
                        SlateDbOptions.COMPRESSION_CODEC.key(),
                        "compression_codec",
                        "\"" + compressionCodec + "\"");
            }
            for (Map.Entry<String, String> entry : passthrough.entrySet()) {
                apply(
                        settings,
                        SlateDbOptions.SETTINGS_PREFIX + entry.getKey(),
                        entry.getKey(),
                        entry.getValue());
            }
            rejectGcMinAgeBelowFloor(settings, passthrough);
        } catch (Throwable t) {
            settings.close();
            throw t;
        }
        if (!passthrough.isEmpty()) {
            LOG.info("SlateDB settings passthrough applied: {}", passthrough);
        }
        return settings;
    }

    /**
     * Applies one setting and checks that it landed, by comparing the settings JSON before and after:
     * that is what catches a key SlateDB doesn't have, since a value it already holds and an unknown
     * key both leave the JSON unchanged, and telling them apart would need the full list of SlateDB's
     * setting names, which is what this class exists to avoid. A value that fails serde throws on its
     * own, with the native message kept since it says what to change.
     *
     * @param configKey the Flink config key to name in an error, which is not the SlateDB key when the
     *     setting arrived through a named option like {@code compression-codec}
     * @param key the SlateDB settings key
     */
    private static void apply(Settings settings, String configKey, String key, String value) {
        String before = json(settings);
        try {
            settings.set(key, value);
        } catch (Exception e) {
            throw new IllegalConfigurationException(
                    configKey
                            + " = "
                            + value
                            + " was rejected by SlateDB: "
                            + e.getMessage()
                            + ". Values are JSON, so a string setting needs its quotes "
                            + "(flush_interval: \"250ms\") and a numeric one must not have them "
                            + "(l0_sst_size_bytes: 16777216).",
                    e);
        }
        String after = json(settings);
        if (before.equals(after)) {
            throw new IllegalConfigurationException(
                    configKey
                            + " = "
                            + value
                            + " changed nothing. SlateDB accepts an unknown settings key without "
                            + "complaint and ignores it, so this is either a misspelled key or a value "
                            + "identical to the current one. The settings SlateDB has are the field "
                            + "names in Settings.toJsonString(), and a nested one is reached with a dot "
                            + "(compactor_options.poll_interval).");
        }
    }

    private static void rejectGcMinAgeBelowFloor(Settings settings, Map<String, String> passthrough) {
        Matcher minAge = MIN_AGE.matcher(json(settings));
        while (minAge.find()) {
            long seconds = minAge.group(1) == null ? 0 : Long.parseLong(minAge.group(1));
            if (seconds < GC_MIN_AGE_FLOOR_SECONDS) {
                throw new IllegalConfigurationException(
                        passthrough.keySet().stream()
                                        .filter(key -> key.startsWith("garbage_collector_options"))
                                        .map(key -> SlateDbOptions.SETTINGS_PREFIX + key)
                                        .toList()
                                + " set a garbage collector min_age of "
                                + minAge.group()
                                + ", below the "
                                + GC_MIN_AGE_FLOOR_SECONDS
                                + " s floor. min_age keeps files that a restore clone is still "
                                + "reading from being deleted.");
            }
        }
    }

    /** The settings as JSON, for the did-anything-change check. */
    private static String json(Settings settings) {
        try {
            return settings.toJsonString();
        } catch (Exception e) {
            throw new IllegalConfigurationException("Could not read back SlateDB settings", e);
        }
    }

    /**
     * Builds the settings and throws them away, so a bad key fails at job submission instead of
     * surfacing later as a TaskManager task failure. Needs the native library, and {@code configure()}
     * runs on the JobManager, so an unsatisfied link here is logged and skipped rather than treated as
     * a config error; the TaskManager checks the same keys for real when it opens.
     */
    static void validate(String compressionCodec, Map<String, String> passthrough) {
        if (passthrough.isEmpty() && "None".equalsIgnoreCase(compressionCodec)) {
            return;
        }
        try (Settings settings = build(compressionCodec, new LinkedHashMap<>(passthrough))) {
            LOG.debug("SlateDB settings validated: {}", settings.toJsonString());
        } catch (IllegalConfigurationException e) {
            throw e;
        } catch (UnsatisfiedLinkError | NoClassDefFoundError e) {
            LOG.info(
                    "Skipping SlateDB settings validation: the native library is not loaded here. "
                            + "The keys get checked again when a TaskManager opens its database.");
        } catch (Exception e) {
            throw new IllegalConfigurationException("Could not build SlateDB settings", e);
        }
    }
}
