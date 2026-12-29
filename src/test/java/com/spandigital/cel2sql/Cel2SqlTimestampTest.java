package com.spandigital.cel2sql;

import com.spandigital.cel2sql.dialect.Dialect;
import com.spandigital.cel2sql.dialect.bigquery.BigQueryDialect;
import com.spandigital.cel2sql.dialect.duckdb.DuckDbDialect;
import com.spandigital.cel2sql.dialect.mysql.MySqlDialect;
import com.spandigital.cel2sql.dialect.postgres.PostgresDialect;
import com.spandigital.cel2sql.dialect.sqlite.SqliteDialect;
import com.spandigital.cel2sql.testutil.CelHelper;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Timestamp and duration tests covering duration parsing, timestamp
 * component extraction, and timestamp arithmetic across all 5 dialects.
 * Mirrors the test cases from Go's testcases/timestamp_tests.go.
 */
class Cel2SqlTimestampTest {

    private static final Dialect PG = new PostgresDialect();
    private static final Dialect MYSQL = new MySqlDialect();
    private static final Dialect SQLITE = new SqliteDialect();
    private static final Dialect DUCKDB = new DuckDbDialect();
    private static final Dialect BQ = new BigQueryDialect();

    static Stream<Arguments> timestampTests() {
        return Stream.of(
            // A negative count: INTERVAL -30 MINUTE is a parser error on DuckDB, so it is parenthesized there.
            Stream.of(
                Arguments.of("duration_negative", "duration(\"-30m\")", "PostgreSQL", PG, "INTERVAL '-30 MINUTE'"),
                Arguments.of("duration_negative", "duration(\"-30m\")", "MySQL", MYSQL, "INTERVAL -30 MINUTE"),
                Arguments.of("duration_negative", "duration(\"-30m\")", "DuckDB", DUCKDB, "INTERVAL (-30) MINUTE"),
                Arguments.of("duration_negative", "duration(\"-30m\")", "BigQuery", BQ, "INTERVAL -30 MINUTE"),
                Arguments.of("timestamp_minus_negative_duration", "created_at - duration(\"-2h\") < created_at",
                    "DuckDB", DUCKDB, "created_at - INTERVAL (-2) HOUR < created_at"),
                Arguments.of("timestamp_plus_negative_duration", "created_at + duration(\"-90s\") < created_at",
                    "DuckDB", DUCKDB, "created_at + INTERVAL (-90) SECOND < created_at")
            ),
            Stream.of(
                Arguments.of("timestamp_getMinutes", "created_at.getMinutes()", "PostgreSQL", PG,
                    "EXTRACT(MINUTE FROM created_at)"),
                Arguments.of("timestamp_getMinutes", "created_at.getMinutes()", "MySQL", MYSQL,
                    "EXTRACT(MINUTE FROM created_at)"),
                Arguments.of("timestamp_getMinutes", "created_at.getMinutes()", "SQLite", SQLITE,
                    "CAST(strftime('%M', created_at) AS INTEGER)"),
                Arguments.of("timestamp_getMinutes", "created_at.getMinutes()", "DuckDB", DUCKDB,
                    "EXTRACT(MINUTE FROM created_at)"),
                Arguments.of("timestamp_getMinutes", "created_at.getMinutes()", "BigQuery", BQ,
                    "EXTRACT(MINUTE FROM created_at)")
            ),
            Stream.of(
                Arguments.of("timestamp_getHours", "created_at.getHours()", "PostgreSQL", PG,
                    "EXTRACT(HOUR FROM created_at)"),
                Arguments.of("timestamp_getHours", "created_at.getHours()", "MySQL", MYSQL,
                    "EXTRACT(HOUR FROM created_at)"),
                Arguments.of("timestamp_getHours", "created_at.getHours()", "SQLite", SQLITE,
                    "CAST(strftime('%H', created_at) AS INTEGER)"),
                Arguments.of("timestamp_getHours", "created_at.getHours()", "DuckDB", DUCKDB,
                    "EXTRACT(HOUR FROM created_at)"),
                Arguments.of("timestamp_getHours", "created_at.getHours()", "BigQuery", BQ,
                    "EXTRACT(HOUR FROM created_at)")
            ),
            Stream.of(
                Arguments.of("timestamp_getFullYear", "created_at.getFullYear()", "PostgreSQL", PG,
                    "EXTRACT(YEAR FROM created_at)"),
                Arguments.of("timestamp_getFullYear", "created_at.getFullYear()", "MySQL", MYSQL,
                    "EXTRACT(YEAR FROM created_at)"),
                Arguments.of("timestamp_getFullYear", "created_at.getFullYear()", "SQLite", SQLITE,
                    "CAST(strftime('%Y', created_at) AS INTEGER)"),
                Arguments.of("timestamp_getFullYear", "created_at.getFullYear()", "DuckDB", DUCKDB,
                    "EXTRACT(YEAR FROM created_at)"),
                Arguments.of("timestamp_getFullYear", "created_at.getFullYear()", "BigQuery", BQ,
                    "EXTRACT(YEAR FROM created_at)")
            ),
            Stream.of(
                Arguments.of("timestamp_getMonth", "created_at.getMonth()", "PostgreSQL", PG,
                    "EXTRACT(MONTH FROM created_at) - 1"),
                Arguments.of("timestamp_getMonth", "created_at.getMonth()", "MySQL", MYSQL,
                    "EXTRACT(MONTH FROM created_at) - 1"),
                Arguments.of("timestamp_getMonth", "created_at.getMonth()", "SQLite", SQLITE,
                    "CAST(strftime('%m', created_at) AS INTEGER) - 1"),
                Arguments.of("timestamp_getMonth", "created_at.getMonth()", "DuckDB", DUCKDB,
                    "EXTRACT(MONTH FROM created_at) - 1"),
                Arguments.of("timestamp_getMonth", "created_at.getMonth()", "BigQuery", BQ,
                    "EXTRACT(MONTH FROM created_at) - 1")
            ),
            Stream.of(
                Arguments.of("timestamp_getDayOfMonth", "created_at.getDayOfMonth()", "PostgreSQL", PG,
                    "EXTRACT(DAY FROM created_at) - 1"),
                Arguments.of("timestamp_getDayOfMonth", "created_at.getDayOfMonth()", "MySQL", MYSQL,
                    "EXTRACT(DAY FROM created_at) - 1"),
                Arguments.of("timestamp_getDayOfMonth", "created_at.getDayOfMonth()", "SQLite", SQLITE,
                    "CAST(strftime('%d', created_at) AS INTEGER) - 1"),
                Arguments.of("timestamp_getDayOfMonth", "created_at.getDayOfMonth()", "DuckDB", DUCKDB,
                    "EXTRACT(DAY FROM created_at) - 1"),
                Arguments.of("timestamp_getDayOfMonth", "created_at.getDayOfMonth()", "BigQuery", BQ,
                    "EXTRACT(DAY FROM created_at) - 1")
            ),
            // getDayOfWeek: special handling per dialect
            Stream.of(
                Arguments.of("timestamp_getDayOfWeek", "created_at.getDayOfWeek()", "PostgreSQL", PG,
                    "EXTRACT(DOW FROM created_at)"),
                Arguments.of("timestamp_getDayOfWeek", "created_at.getDayOfWeek()", "MySQL", MYSQL,
                    "DAYOFWEEK(created_at) - 1"),
                Arguments.of("timestamp_getDayOfWeek", "created_at.getDayOfWeek()", "SQLite", SQLITE,
                    "CAST(strftime('%w', created_at) AS INTEGER)"),
                Arguments.of("timestamp_getDayOfWeek", "created_at.getDayOfWeek()", "DuckDB", DUCKDB,
                    "EXTRACT(DOW FROM created_at)"),
                Arguments.of("timestamp_getDayOfWeek", "created_at.getDayOfWeek()", "BigQuery", BQ,
                    "(EXTRACT(DAYOFWEEK FROM created_at) - 1)")
            ),
            // getDayOfYear: counted from zero in CEL
            Stream.of(
                Arguments.of("timestamp_getDayOfYear", "created_at.getDayOfYear()", "PostgreSQL", PG,
                    "EXTRACT(DOY FROM created_at) - 1"),
                Arguments.of("timestamp_getDayOfYear", "created_at.getDayOfYear()", "MySQL", MYSQL,
                    "DAYOFYEAR(created_at) - 1"),
                Arguments.of("timestamp_getDayOfYear", "created_at.getDayOfYear()", "SQLite", SQLITE,
                    "CAST(strftime('%j', created_at) AS INTEGER) - 1"),
                Arguments.of("timestamp_getDayOfYear", "created_at.getDayOfYear()", "DuckDB", DUCKDB,
                    "EXTRACT(DOY FROM created_at) - 1"),
                Arguments.of("timestamp_getDayOfYear", "created_at.getDayOfYear()", "BigQuery", BQ,
                    "EXTRACT(DAYOFYEAR FROM created_at) - 1")
            ),
            // timestamp(n) of an int is n seconds after the Unix epoch (suite SPEC.md, "Timestamps
            // from numbers"); on SQLite a comparison reads julianday(n, 'unixepoch').
            Stream.of(
                Arguments.of("timestamp_of_int", "created_at > timestamp(age * 60)", "PostgreSQL", PG,
                    "created_at > to_timestamp(age * 60)"),
                Arguments.of("timestamp_of_int", "created_at > timestamp(age * 60)", "MySQL", MYSQL,
                    "created_at > TIMESTAMP '1970-01-01 00:00:00' + INTERVAL age * 60 SECOND"),
                Arguments.of("timestamp_of_int", "created_at > timestamp(age * 60)", "SQLite", SQLITE,
                    "julianday(created_at) > julianday(age * 60, 'unixepoch')"),
                Arguments.of("timestamp_of_int", "created_at > timestamp(age * 60)", "DuckDB", DUCKDB,
                    "created_at > to_timestamp(age * 60)"),
                Arguments.of("timestamp_of_int", "created_at > timestamp(age * 60)", "BigQuery", BQ,
                    "created_at > TIMESTAMP_SECONDS(age * 60)"),
                Arguments.of("timestamp_of_int_moved", "timestamp(1704067200) + duration(\"1h\") < created_at",
                    "SQLite", SQLITE, "julianday(1704067200, 'unixepoch', '+1 hours') < julianday(created_at)"),
                Arguments.of("timestamp_of_int_accessor", "timestamp(age).getHours() == 1", "SQLite", SQLITE,
                    "CAST(strftime('%H', datetime(age, 'unixepoch')) AS INTEGER) = 1")
            )
        ).flatMap(s -> s);
    }

    @ParameterizedTest(name = "{0} [{2}]")
    @MethodSource("timestampTests")
    void testTimestamp(String name, String celExpr, String dialectName, Dialect dialect,
                      String expectedSql) throws Exception {
        var ast = CelHelper.compile(celExpr);
        ConvertOptions opts = ConvertOptions.defaults().withDialect(dialect);
        String sql = Cel2Sql.convert(ast, opts);
        assertThat(sql).as("%s: CEL '%s' [%s]", name, celExpr, dialectName)
            .isEqualTo(expectedSql);
    }
}
