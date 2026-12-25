package io.slatedb.flink.state.sql;

/**
 * DDL for the two datagen tables the SQL matrix and restore tests run against.
 *
 * <p>Every column but {@code id} is computed from it, so the two backends being compared always see the
 * same rows: datagen's random fields have no seed and would differ between runs (TEST-PLAN.md §4.3).
 */
final class SqlTestData {

    private SqlTestData() {}

    static final String ORDERS_DDL =
            """
            CREATE TABLE orders (
              id BIGINT,
              user_id AS MOD(id, 7),
              region  AS MOD(id, 3),
              amount  AS CAST(MOD(id, 100) AS DECIMAL(10, 2)),
              uniq    AS id * 31,
              uname   AS CASE WHEN MOD(id, 11) = 0 THEN CAST(NULL AS STRING)
                              ELSE CONCAT('u-', CAST(MOD(id, 7) AS STRING)) END,
              ts      AS TO_TIMESTAMP_LTZ(1700000000000 + id * 50, 3),
              ptime   AS PROCTIME(),
              WATERMARK FOR ts AS ts - INTERVAL '1' SECOND
            ) WITH (
              'connector' = 'datagen',
              'fields.id.kind' = 'sequence',
              'fields.id.start' = '1',
              'fields.id.end' = '2000',
              'rows-per-second' = '100000'
            )""";

    static final String PAYMENTS_DDL =
            """
            CREATE TABLE payments (
              id BIGINT,
              pay_user AS MOD(id * 13, 7),
              pay_amt  AS CAST(MOD(id, 50) AS DECIMAL(10, 2)),
              pay_ts   AS TO_TIMESTAMP_LTZ(1700000000000 + id * 160, 3),
              WATERMARK FOR pay_ts AS pay_ts - INTERVAL '1' SECOND
            ) WITH (
              'connector' = 'datagen',
              'fields.id.kind' = 'sequence',
              'fields.id.start' = '1',
              'fields.id.end' = '600',
              'rows-per-second' = '100000'
            )""";

    /** Total rows {@link #ORDERS_DDL} emits, per its bounded sequence. */
    static final long ORDERS_ROWS = 2000;

    /** Total rows {@link #PAYMENTS_DDL} emits, per its bounded sequence. */
    static final long PAYMENTS_ROWS = 600;
}
