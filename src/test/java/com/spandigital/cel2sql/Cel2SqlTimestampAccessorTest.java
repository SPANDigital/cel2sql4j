package com.spandigital.cel2sql;

import com.spandigital.cel2sql.dialect.Dialect;
import com.spandigital.cel2sql.dialect.bigquery.BigQueryDialect;
import com.spandigital.cel2sql.dialect.duckdb.DuckDbDialect;
import com.spandigital.cel2sql.dialect.mysql.MySqlDialect;
import com.spandigital.cel2sql.dialect.postgres.PostgresDialect;
import com.spandigital.cel2sql.dialect.spark.SparkDialect;
import com.spandigital.cel2sql.dialect.sqlite.SqliteDialect;
import com.spandigital.cel2sql.error.ConversionException;
import com.spandigital.cel2sql.testutil.CelHelper;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Every CEL timestamp accessor on every dialect, with and without a time zone.
 *
 * <p>The results are those of the CEL language definition: getMonth 0 to 11, getDate 1 to 31,
 * getDayOfMonth 0 to 30, getDayOfWeek 0 for Sunday, getDayOfYear from 0, getSeconds a whole
 * number, getMilliseconds 0 to 999. The SQL below is each dialect's way of producing that; the
 * integration tests run it.</p>
 */
class Cel2SqlTimestampAccessorTest {

    private static final Map<String, Dialect> DIALECTS = new LinkedHashMap<>();
    /** How each dialect writes "created_at in the zone" inside the field expression. */
    private static final Map<String, String> ZONED = new LinkedHashMap<>();

    static {
        DIALECTS.put("PostgreSQL", new PostgresDialect());
        DIALECTS.put("MySQL", new MySqlDialect());
        DIALECTS.put("SQLite", new SqliteDialect());
        DIALECTS.put("DuckDB", new DuckDbDialect());
        DIALECTS.put("BigQuery", new BigQueryDialect());
        DIALECTS.put("Spark", new SparkDialect());
        ZONED.put("PostgreSQL", "created_at AT TIME ZONE %s");
        ZONED.put("MySQL", "CONVERT_TZ(created_at, '+00:00', %s)");
        ZONED.put("DuckDB", "created_at AT TIME ZONE %s");
        ZONED.put("BigQuery", "created_at AT TIME ZONE %s");
        ZONED.put("Spark", "from_utc_timestamp(created_at, %s)");
    }

    /**
     * accessor -> dialect -> SQL, with %s where the timestamp goes. A null means the dialect
     * refuses the accessor.
     */
    private static final Map<String, Map<String, String>> EXPECTED = new LinkedHashMap<>();

    private static void expect(String accessor, String pg, String mysql, String sqlite, String duckdb, String bq,
                               String spark) {
        Map<String, String> m = new LinkedHashMap<>();
        m.put("PostgreSQL", pg);
        m.put("MySQL", mysql);
        m.put("SQLite", sqlite);
        m.put("DuckDB", duckdb);
        m.put("BigQuery", bq);
        m.put("Spark", spark);
        EXPECTED.put(accessor, m);
    }

    private static String strftime(String format) {
        return "CAST(strftime('" + format + "', %s) AS INTEGER)";
    }

    static {
        String year = "EXTRACT(YEAR FROM %s)";
        expect("getFullYear", year, year, strftime("%Y"), year, year, year);
        String month = "EXTRACT(MONTH FROM %s) - 1";
        expect("getMonth", month, month, strftime("%m") + " - 1", month, month, month);
        String day = "EXTRACT(DAY FROM %s)";
        expect("getDate", day, day, strftime("%d"), day, day, day);
        expect("getDayOfMonth", day + " - 1", day + " - 1", strftime("%d") + " - 1", day + " - 1", day + " - 1",
            day + " - 1");
        expect("getDayOfWeek", "EXTRACT(DOW FROM %s)", "DAYOFWEEK(%s) - 1", strftime("%w"), "EXTRACT(DOW FROM %s)",
            "(EXTRACT(DAYOFWEEK FROM %s) - 1)", "(dayofweek(%s) - 1)");
        String doy = "EXTRACT(DOY FROM %s) - 1";
        expect("getDayOfYear", doy, "DAYOFYEAR(%s) - 1", strftime("%j") + " - 1", doy,
            "EXTRACT(DAYOFYEAR FROM %s) - 1", doy);
        String hour = "EXTRACT(HOUR FROM %s)";
        expect("getHours", hour, hour, strftime("%H"), hour, hour, hour);
        String minute = "EXTRACT(MINUTE FROM %s)";
        expect("getMinutes", minute, minute, strftime("%M"), minute, minute, minute);
        String second = "EXTRACT(SECOND FROM %s)";
        // Spark's EXTRACT(SECOND ...) keeps the fraction of a second; second() does not.
        expect("getSeconds", "FLOOR(" + second + ")", second, strftime("%S"), second, second, "second(%s)");
        expect("getMilliseconds", "FLOOR(EXTRACT(MILLISECONDS FROM %s)) % 1000",
            "EXTRACT(MICROSECOND FROM %s) DIV 1000", "CAST(substr(strftime('%f', %s), 4) AS INTEGER)",
            "EXTRACT(MILLISECONDS FROM %s) % 1000", "EXTRACT(MILLISECOND FROM %s)", null);
    }

    static Stream<Arguments> accessors() {
        List<Arguments> out = new ArrayList<>();
        EXPECTED.forEach((accessor, byDialect) ->
            byDialect.forEach((dialect, sql) -> out.add(Arguments.of(accessor, dialect, sql))));
        return out.stream();
    }

    private static String on(String template, String timestamp) {
        return template.replace("%s", timestamp);
    }

    private static String placeholder(String dialect, int n) {
        return switch (dialect) {
            case "PostgreSQL", "DuckDB" -> "$" + n;
            case "BigQuery" -> "@p" + n;
            default -> "?";
        };
    }

    @ParameterizedTest(name = "{0}() [{1}]")
    @MethodSource("accessors")
    void withoutAZone(String accessor, String dialectName, String template) throws Exception {
        var ast = CelHelper.compile("created_at." + accessor + "() == 5");
        ConvertOptions opts = ConvertOptions.defaults().withDialect(DIALECTS.get(dialectName));
        if (template == null) {
            assertThatThrownBy(() -> Cel2Sql.convert(ast, opts))
                .isInstanceOf(ConversionException.class).hasMessage("Unsupported operation");
            return;
        }
        assertThat(Cel2Sql.convert(ast, opts)).isEqualTo(on(template, "created_at") + " = 5");
        ConvertResult result = Cel2Sql.convertParameterized(ast,
            ConvertOptions.defaults().withDialect(DIALECTS.get(dialectName)));
        assertThat(result.sql()).isEqualTo(on(template, "created_at") + " = " + placeholder(dialectName, 1));
        assertThat(result.parameters()).containsExactly(5L);
    }

    @ParameterizedTest(name = "{0}(zone) [{1}]")
    @MethodSource("accessors")
    void withAZone(String accessor, String dialectName, String template) throws Exception {
        var ast = CelHelper.compile("created_at." + accessor + "(\"Asia/Tokyo\") == 5");
        ConvertOptions opts = ConvertOptions.defaults().withDialect(DIALECTS.get(dialectName));
        String zoned = ZONED.get(dialectName);
        if (template == null || zoned == null) {
            // SQLite has no time zone data; Spark has no millisecond field.
            assertThatThrownBy(() -> Cel2Sql.convert(ast, opts))
                .isInstanceOf(ConversionException.class).hasMessage("Unsupported operation");
            assertThatThrownBy(() -> Cel2Sql.convertParameterized(ast, opts))
                .isInstanceOf(ConversionException.class).hasMessage("Unsupported operation");
            return;
        }
        assertThat(Cel2Sql.convert(ast, opts))
            .isEqualTo(on(template, String.format(zoned, "'Asia/Tokyo'")) + " = 5");
        // The zone is a bound parameter, and comes before the value it is compared with.
        ConvertResult result = Cel2Sql.convertParameterized(ast,
            ConvertOptions.defaults().withDialect(DIALECTS.get(dialectName)));
        assertThat(result.sql()).isEqualTo(
            on(template, String.format(zoned, placeholder(dialectName, 1))) + " = " + placeholder(dialectName, 2));
        assertThat(result.parameters()).containsExactly("Asia/Tokyo", 5L);
    }

    static Stream<Arguments> inArithmetic() {
        Dialect pg = DIALECTS.get("PostgreSQL");
        Dialect mysql = DIALECTS.get("MySQL");
        return Stream.of(
            // An accessor whose SQL is an arithmetic expression is parenthesized as an operand.
            Arguments.of("created_at.getMonth() + 1 == 12", pg, "(EXTRACT(MONTH FROM created_at) - 1) + 1 = 12"),
            Arguments.of("2 * created_at.getDayOfMonth() == 4", pg, "2 * (EXTRACT(DAY FROM created_at) - 1) = 4"),
            Arguments.of("10 - created_at.getDayOfYear() == 4", pg, "10 - (EXTRACT(DOY FROM created_at) - 1) = 4"),
            Arguments.of("-created_at.getMonth() == -3", pg, "-(EXTRACT(MONTH FROM created_at) - 1) = -3"),
            Arguments.of("created_at.getMilliseconds() * 100 == 1", pg,
                "(FLOOR(EXTRACT(MILLISECONDS FROM created_at)) % 1000) * 100 = 1"),
            // In integer division PostgreSQL's numeric accessor is cast, one term.
            Arguments.of("created_at.getMilliseconds() / 100 == 1", pg,
                "CAST(FLOOR(EXTRACT(MILLISECONDS FROM created_at)) % 1000 AS BIGINT) / 100 = 1"),
            Arguments.of("created_at.getDayOfWeek() * 2 == 4", mysql, "(DAYOFWEEK(created_at) - 1) * 2 = 4"),
            Arguments.of("created_at.getMilliseconds() * 2 == 4", mysql,
                "(EXTRACT(MICROSECOND FROM created_at) DIV 1000) * 2 = 4"),
            Arguments.of("created_at.getMonth(\"Asia/Tokyo\") + 1 == 1", mysql,
                "(EXTRACT(MONTH FROM CONVERT_TZ(created_at, '+00:00', 'Asia/Tokyo')) - 1) + 1 = 1"),
            // Under a comparison, or as the whole expression, it is not.
            Arguments.of("created_at.getMonth() >= created_at.getDayOfMonth()", pg,
                "EXTRACT(MONTH FROM created_at) - 1 >= EXTRACT(DAY FROM created_at) - 1"),
            Arguments.of("created_at.getMonth()", pg, "EXTRACT(MONTH FROM created_at) - 1"),
            Arguments.of("created_at.getMonth() == 0 || created_at.getMonth() == 11", pg,
                "EXTRACT(MONTH FROM created_at) - 1 = 0 OR EXTRACT(MONTH FROM created_at) - 1 = 11"),
            // An accessor that is a single term needs none anywhere.
            Arguments.of("created_at.getHours() * 60 + created_at.getMinutes() == 615", pg,
                "EXTRACT(HOUR FROM created_at) * 60 + EXTRACT(MINUTE FROM created_at) = 615"),
            Arguments.of("created_at.getDate() + 1 == 2", pg, "EXTRACT(DAY FROM created_at) + 1 = 2"),
            Arguments.of("created_at.getSeconds() * 2 == 4", pg, "FLOOR(EXTRACT(SECOND FROM created_at)) * 2 = 4"),
            // A form already in parentheses gets no second pair; one term gets none.
            Arguments.of("-created_at.getDayOfWeek() == -2", DIALECTS.get("Spark"),
                "-(dayofweek(created_at) - 1) = -2"),
            Arguments.of("created_at.getSeconds() * 2 == 4", DIALECTS.get("Spark"), "second(created_at) * 2 = 4"),
            // An accessor of a duration is its total (suite SPEC.md, "Duration accessors"): one
            // term on PostgreSQL and BigQuery, and in parentheses on Spark, whose form ends in div n.
            Arguments.of("10 * duration(\"1500ms\").getMilliseconds() == 5000", pg,
                "10 * TRUNC(EXTRACT(EPOCH FROM INTERVAL '1500 MILLISECOND') * 1000) = 5000"),
            Arguments.of("10 * duration(\"1500ms\").getMilliseconds() == 5000", DIALECTS.get("BigQuery"),
                "10 * DIV(UNIX_MICROS(TIMESTAMP_MICROS(0) + INTERVAL 1500 MILLISECOND), 1000) = 5000"),
            Arguments.of("10 * duration(\"1500ms\").getMilliseconds() == 5000", DIALECTS.get("Spark"),
                "10 * (unix_micros(timestamp_micros(0) + INTERVAL 1500 MILLISECOND) div 1000) = 5000"),
            Arguments.of("(created_at - created_at).getMinutes() + 1 == 2", DIALECTS.get("Spark"),
                "(unix_micros(timestamp_micros(0) + (created_at - created_at)) div 60000000) + 1 = 2"));
    }

    /**
     * Reports whether {@code sql} has an operator at its top level, outside every pair of
     * parentheses and every quoted string: whether it is more than one term. This is the test's
     * own reading of the expected text, independent of {@code Dialect.isCompoundExtract}.
     */
    private static boolean hasTopLevelOperator(String sql) {
        int depth = 0;
        boolean quoted = false;
        for (int i = 0; i < sql.length(); i++) {
            char c = sql.charAt(i);
            if (quoted) {
                if (c == '\'') quoted = false;
                continue;
            }
            switch (c) {
                case '\'' -> quoted = true;
                case '(' -> depth++;
                case ')' -> depth--;
                default -> {
                    if (depth == 0) {
                        for (String op : List.of(" + ", " - ", " * ", " / ", " % ", " DIV ")) {
                            if (sql.startsWith(op, i)) return true;
                        }
                    }
                }
            }
        }
        return false;
    }

    /** The accessor's SQL as an operand of arithmetic: one pair of parentheses if more than one term. */
    private static String operand(String sql) {
        return hasTopLevelOperator(sql) ? "(" + sql + ")" : sql;
    }

    /**
     * Every accessor, as either operand of each arithmetic operator and under unary minus, on
     * every dialect, with and without a zone: parenthesized if, and only if, its SQL is more than
     * one term. A form already in parentheses (BigQuery and Spark getDayOfWeek) gets no second
     * pair. Beside a comparison it gets none.
     */
    @ParameterizedTest(name = "{0}() [{1}]")
    @MethodSource("accessors")
    void inArithmeticOnEveryDialect(String accessor, String dialectName, String template) throws Exception {
        if (template == null) return;
        Dialect dialect = DIALECTS.get(dialectName);
        List<String> timestamps = new ArrayList<>(List.of("created_at"));
        List<String> calls = new ArrayList<>(List.of("created_at." + accessor + "()"));
        if (ZONED.containsKey(dialectName)) {
            timestamps.add(String.format(ZONED.get(dialectName), "'Asia/Tokyo'"));
            calls.add("created_at." + accessor + "(\"Asia/Tokyo\")");
        }
        for (int i = 0; i < calls.size(); i++) {
            String call = calls.get(i);
            String sql = on(template, timestamps.get(i));
            String wrapped = operand(sql);
            // In integer division an accessor that is not an integer (PostgreSQL's numeric
            // EXTRACT) is cast to the integer type, one term (suite SPEC.md, "Integer division").
            String divSql = dialect.accessorsAreIntegers() ? sql : "CAST(" + sql + " AS BIGINT)";
            String divWrapped = dialect.accessorsAreIntegers() ? wrapped : divSql;
            for (String op : List.of("+", "-", "*", "/", "%")) {
                if (op.equals("%")) {
                    // % is MOD(x, y), whose operands are arguments, or the dialect's operator
                    // (SQLite); a divisor that is not an int literal is NULLIF(d, 0) (suite
                    // SPEC.md, "Integer division").
                    String mod = dialect.moduloOperator();
                    assertThat(convert(call + " % 7 == 5", dialect)).isEqualTo(mod == null
                        ? "MOD(" + divSql + ", 7) = 5" : divWrapped + " " + mod + " 7 = 5");
                    assertThat(convert("7 % " + call + " == 5", dialect)).isEqualTo(mod == null
                        ? "MOD(7, NULLIF(" + divSql + ", 0)) = 5" : "7 " + mod + " NULLIF(" + divSql + ", 0) = 5");
                    continue;
                }
                if (op.equals("/")) {
                    // Integer division: the dialect's truncating operator, or DIV(a, b) on BigQuery.
                    String div = dialect.intDivisionOperator();
                    assertThat(convert(call + " / 7 == 5", dialect)).isEqualTo(div == null
                        ? "DIV(" + divSql + ", 7) = 5" : divWrapped + " " + div + " 7 = 5");
                    assertThat(convert("7 / " + call + " == 5", dialect)).isEqualTo(div == null
                        ? "DIV(7, NULLIF(" + divSql + ", 0)) = 5" : "7 " + div + " NULLIF(" + divSql + ", 0) = 5");
                    continue;
                }
                assertThat(convert(call + " " + op + " 7 == 5", dialect))
                    .isEqualTo(wrapped + " " + op + " 7 = 5");
                assertThat(convert("7 " + op + " " + call + " == 5", dialect))
                    .isEqualTo("7 " + op + " " + wrapped + " = 5");
            }
            assertThat(convert("-" + call + " == 5", dialect)).isEqualTo("-" + wrapped + " = 5");
            assertThat(convert(call + " == 5", dialect)).isEqualTo(sql + " = 5");
        }
    }

    @ParameterizedTest(name = "{0}() [{1}]")
    @MethodSource("accessors")
    void inArithmeticParameterized(String accessor, String dialectName, String template) throws Exception {
        if (template == null || !ZONED.containsKey(dialectName)) return;
        var ast = CelHelper.compile("10 * created_at." + accessor + "(\"Asia/Tokyo\") == 5");
        ConvertResult result = Cel2Sql.convertParameterized(ast,
            ConvertOptions.defaults().withDialect(DIALECTS.get(dialectName)));
        String sql = on(template, String.format(ZONED.get(dialectName), placeholder(dialectName, 2)));
        assertThat(result.sql()).isEqualTo(placeholder(dialectName, 1) + " * " + operand(sql)
            + " = " + placeholder(dialectName, 3));
        assertThat(result.parameters()).containsExactly(10L, "Asia/Tokyo", 5L);
    }

    private static String convert(String cel, Dialect dialect) throws Exception {
        return Cel2Sql.convert(CelHelper.compile(cel), ConvertOptions.defaults().withDialect(dialect));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("inArithmetic")
    void parenthesesFollowTheContext(String cel, Dialect dialect, String expected) throws Exception {
        assertThat(Cel2Sql.convert(CelHelper.compile(cel), ConvertOptions.defaults().withDialect(dialect)))
            .isEqualTo(expected);
    }
}
