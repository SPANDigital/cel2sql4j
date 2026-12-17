package com.spandigital.cel2sql;

import com.spandigital.cel2sql.dialect.Dialect;
import com.spandigital.cel2sql.dialect.bigquery.BigQueryDialect;
import com.spandigital.cel2sql.dialect.duckdb.DuckDbDialect;
import com.spandigital.cel2sql.dialect.mysql.MySqlDialect;
import com.spandigital.cel2sql.dialect.postgres.PostgresDialect;
import com.spandigital.cel2sql.dialect.spark.SparkDialect;
import com.spandigital.cel2sql.dialect.sqlite.SqliteDialect;
import com.spandigital.cel2sql.testutil.CelHelper;
import dev.cel.common.CelFunctionDecl;
import dev.cel.common.CelOverloadDecl;
import dev.cel.common.types.ListType;
import dev.cel.common.types.SimpleType;
import dev.cel.compiler.CelCompiler;
import dev.cel.compiler.CelCompilerFactory;
import dev.cel.extensions.CelExtensions;
import dev.cel.parser.CelStandardMacro;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * String-literal escaping tests: a value must stay one literal on every
 * dialect, whichever way that dialect reads a backslash inside a quoted string.
 * Also covers the values that are inlined in parameterized mode (regex patterns
 * and format strings) and the PostgreSQL and SQLite duration syntax.
 * Mirrors Go's literal_escaping_test.go.
 */
class Cel2SqlLiteralEscapingTest {

    private static final Dialect PG = new PostgresDialect();
    private static final Dialect MYSQL = new MySqlDialect();
    private static final Dialect SQLITE = new SqliteDialect();
    private static final Dialect DUCKDB = new DuckDbDialect();
    private static final Dialect BQ = new BigQueryDialect();
    private static final Dialect SPARK = new SparkDialect();

    /** CEL source for the string value {@code x\' OR 1=1 -- }. */
    private static final String PAYLOAD = "\"x\\\\' OR 1=1 -- \"";

    /** The value itself, as it must arrive in the database. */
    private static final String PAYLOAD_VALUE = "x\\' OR 1=1 -- ";

    /**
     * Compiler with {@code format()} declared: cel-java's strings extension does
     * not include it, so it is declared as a member function on string.
     */
    private static CelCompiler formatCompiler() {
        return CelCompilerFactory.standardCelCompilerBuilder()
                .setStandardMacros(CelStandardMacro.STANDARD_MACROS)
                .addVar("name", SimpleType.STRING)
                .addLibraries(CelExtensions.strings())
                .addFunctionDeclarations(
                        CelFunctionDecl.newFunctionDeclaration(
                                "format",
                                CelOverloadDecl.newMemberOverload(
                                        "string_format_list",
                                        SimpleType.STRING,
                                        SimpleType.STRING,
                                        ListType.create(SimpleType.DYN))))
                .build();
    }

    /**
     * Reports whether {@code sql}, read by a database with the given backslash
     * rule, contains anything other than a single string literal after
     * {@code prefix}. It is a small model of how each database scans a quoted
     * string.
     */
    private static boolean closesLiteralEarly(String sql, String prefix, boolean backslashEscapes) {
        assertThat(sql).startsWith(prefix + "'");
        String rest = sql.substring(prefix.length());
        int i = 1;
        while (i < rest.length()) {
            char c = rest.charAt(i);
            if (backslashEscapes && c == '\\') {
                i += 2;
            } else if (c == '\'' && i + 1 < rest.length() && rest.charAt(i + 1) == '\'') {
                i += 2;
            } else if (c == '\'') {
                return i != rest.length() - 1;
            } else {
                i++;
            }
        }
        return true; // never closed
    }

    // ------------------------------------------------------------------
    // A value ending in a backslash followed by a quote must stay one literal.
    // Where backslash is an escape character, doubling the quote alone lets the
    // backslash consume it and the remainder of the value run on as SQL.
    // ------------------------------------------------------------------

    static Stream<Arguments> backslashLiteralTests() {
        return Stream.of(
            Arguments.of("PostgreSQL", PG, false, "name = 'x\\'' OR 1=1 -- '"),
            Arguments.of("SQLite", SQLITE, false, "name = 'x\\'' OR 1=1 -- '"),
            Arguments.of("DuckDB", DUCKDB, false, "name = 'x\\'' OR 1=1 -- '"),
            Arguments.of("MySQL", MYSQL, true, "name = 'x\\\\'' OR 1=1 -- '"),
            Arguments.of("BigQuery", BQ, true, "name = 'x\\\\\\' OR 1=1 -- '"),
            Arguments.of("Spark", SPARK, true, "name = 'x\\\\\\' OR 1=1 -- '")
        );
    }

    @ParameterizedTest(name = "backslash_cannot_close_literal [{0}]")
    @MethodSource("backslashLiteralTests")
    void testBackslashCannotCloseLiteral(String dialectName, Dialect dialect, boolean backslashEscapes,
                                         String expectedSql) throws Exception {
        var ast = CelHelper.compile("name == " + PAYLOAD);
        String sql = Cel2Sql.convert(ast, ConvertOptions.defaults().withDialect(dialect));
        assertThat(sql).as("[%s]", dialectName).isEqualTo(expectedSql);
        assertThat(closesLiteralEarly(sql, "name = ", backslashEscapes))
            .as("literal closes early in %s [%s]", sql, dialectName)
            .isFalse();
    }

    @ParameterizedTest(name = "backslash_value_is_a_parameter [{0}]")
    @MethodSource("backslashLiteralTests")
    void testBackslashValueIsParameterized(String dialectName, Dialect dialect, boolean backslashEscapes,
                                           String inlineSql) throws Exception {
        var ast = CelHelper.compile("name == " + PAYLOAD);
        ConvertResult result = Cel2Sql.convertParameterized(ast, ConvertOptions.defaults().withDialect(dialect));
        assertThat(result.sql()).as("[%s]", dialectName).doesNotContain("'");
        assertThat(result.parameters()).as("[%s]", dialectName).isEqualTo(List.of(PAYLOAD_VALUE));
    }

    // ------------------------------------------------------------------
    // The same value inside a LIKE pattern needs both levels of escaping: the
    // pattern's own, then the literal's.
    // ------------------------------------------------------------------

    static Stream<Arguments> likeTests() {
        return Stream.of(
            Arguments.of("starts_with_payload", "name.startsWith(" + PAYLOAD + ")", "PostgreSQL", PG,
                "name LIKE 'x\\\\'' OR 1=1 -- %' ESCAPE E'\\\\'"),
            Arguments.of("starts_with_payload", "name.startsWith(" + PAYLOAD + ")", "SQLite", SQLITE,
                "name LIKE 'x\\\\'' OR 1=1 -- %' ESCAPE '\\'"),
            Arguments.of("starts_with_payload", "name.startsWith(" + PAYLOAD + ")", "DuckDB", DUCKDB,
                "name LIKE 'x\\\\'' OR 1=1 -- %' ESCAPE '\\'"),
            Arguments.of("starts_with_payload", "name.startsWith(" + PAYLOAD + ")", "MySQL", MYSQL,
                "name LIKE 'x\\\\\\\\'' OR 1=1 -- %' ESCAPE '\\\\'"),
            Arguments.of("starts_with_payload", "name.startsWith(" + PAYLOAD + ")", "BigQuery", BQ,
                "name LIKE 'x\\\\\\\\\\' OR 1=1 -- %'"),
            Arguments.of("starts_with_payload", "name.startsWith(" + PAYLOAD + ")", "Spark", SPARK,
                "name LIKE 'x\\\\\\\\\\' OR 1=1 -- %' ESCAPE '\\\\'"),

            // Wildcards in the value are escaped for LIKE, and the backslashes
            // that adds are themselves escaped where the literal needs it.
            Arguments.of("ends_with_wildcards", "name.endsWith(\"50%_\")", "PostgreSQL", PG,
                "name LIKE '%50\\%\\_' ESCAPE E'\\\\'"),
            Arguments.of("ends_with_wildcards", "name.endsWith(\"50%_\")", "SQLite", SQLITE,
                "name LIKE '%50\\%\\_' ESCAPE '\\'"),
            Arguments.of("ends_with_wildcards", "name.endsWith(\"50%_\")", "DuckDB", DUCKDB,
                "name LIKE '%50\\%\\_' ESCAPE '\\'"),
            Arguments.of("ends_with_wildcards", "name.endsWith(\"50%_\")", "MySQL", MYSQL,
                "name LIKE '%50\\\\%\\\\_' ESCAPE '\\\\'"),
            Arguments.of("ends_with_wildcards", "name.endsWith(\"50%_\")", "BigQuery", BQ,
                "name LIKE '%50\\\\%\\\\_'"),
            Arguments.of("ends_with_wildcards", "name.endsWith(\"50%_\")", "Spark", SPARK,
                "name LIKE '%50\\\\%\\\\_' ESCAPE '\\\\'"),

            // A quote in a LIKE pattern is escaped by the dialect, not by the pattern.
            Arguments.of("starts_with_quote", "name.startsWith(\"it's\")", "PostgreSQL", PG,
                "name LIKE 'it''s%' ESCAPE E'\\\\'"),
            Arguments.of("starts_with_quote", "name.startsWith(\"it's\")", "MySQL", MYSQL,
                "name LIKE 'it''s%' ESCAPE '\\\\'"),
            Arguments.of("starts_with_quote", "name.startsWith(\"it's\")", "BigQuery", BQ,
                "name LIKE 'it\\'s%'"),
            Arguments.of("starts_with_quote", "name.startsWith(\"it's\")", "Spark", SPARK,
                "name LIKE 'it\\'s%' ESCAPE '\\\\'")
        );
    }

    @ParameterizedTest(name = "{0} [{2}]")
    @MethodSource("likeTests")
    void testLikePattern(String name, String celExpr, String dialectName, Dialect dialect,
                         String expectedSql) throws Exception {
        var ast = CelHelper.compile(celExpr);
        String sql = Cel2Sql.convert(ast, ConvertOptions.defaults().withDialect(dialect));
        assertThat(sql).as("%s: CEL '%s' [%s]", name, celExpr, dialectName)
            .isEqualTo(expectedSql);
    }

    // ------------------------------------------------------------------
    // Quote escaping
    // ------------------------------------------------------------------

    static Stream<Arguments> quoteTests() {
        return Stream.of(
            Arguments.of("PostgreSQL", PG, "name = 'it''s'"),
            Arguments.of("SQLite", SQLITE, "name = 'it''s'"),
            Arguments.of("DuckDB", DUCKDB, "name = 'it''s'"),
            Arguments.of("MySQL", MYSQL, "name = 'it''s'"),
            // Neither accepts a doubled quote on every version, so both use a backslash.
            Arguments.of("BigQuery", BQ, "name = 'it\\'s'"),
            Arguments.of("Spark", SPARK, "name = 'it\\'s'")
        );
    }

    @ParameterizedTest(name = "quote_escaping [{0}]")
    @MethodSource("quoteTests")
    void testQuoteEscaping(String dialectName, Dialect dialect, String expectedSql) throws Exception {
        var ast = CelHelper.compile("name == \"it's\"");
        String sql = Cel2Sql.convert(ast, ConvertOptions.defaults().withDialect(dialect));
        assertThat(sql).as("[%s]", dialectName).isEqualTo(expectedSql);
    }

    /** BigQuery rejects a quoted string that contains a raw newline. */
    @Test
    void bigQueryStringLiteralEscapesNewlines() throws Exception {
        var ast = CelHelper.compile("name == \"a\\nb\\rc\"");
        String sql = Cel2Sql.convert(ast, ConvertOptions.defaults().withDialect(BQ));
        assertThat(sql).isEqualTo("name = 'a\\nb\\rc'");
    }

    // ------------------------------------------------------------------
    // Regex patterns are inlined in both modes, so they take the same escaping
    // as any other literal. SQLite is skipped as it does not support regex.
    // ------------------------------------------------------------------

    static Stream<Arguments> regexTests() {
        return Stream.of(
            // Where backslash is an escape character an unescaped '\d{3}' reads as 'd{3}'.
            Arguments.of("regex_digit_class", "name.matches(\"\\\\d{3}\")", "PostgreSQL", PG,
                "name ~ '[[:digit:]]{3}'"),
            Arguments.of("regex_digit_class", "name.matches(\"\\\\d{3}\")", "DuckDB", DUCKDB,
                "regexp_matches(name, '\\d{3}')"),
            Arguments.of("regex_digit_class", "name.matches(\"\\\\d{3}\")", "MySQL", MYSQL,
                "name REGEXP '\\\\d{3}'"),
            Arguments.of("regex_digit_class", "name.matches(\"\\\\d{3}\")", "BigQuery", BQ,
                "REGEXP_CONTAINS(name, '\\\\d{3}')"),
            Arguments.of("regex_digit_class", "name.matches(\"\\\\d{3}\")", "Spark", SPARK,
                "name RLIKE '\\\\d{3}'"),

            Arguments.of("regex_payload", "name.matches(" + PAYLOAD + ")", "PostgreSQL", PG,
                "name ~ 'x\\'' OR 1=1 -- '"),
            Arguments.of("regex_payload", "name.matches(" + PAYLOAD + ")", "DuckDB", DUCKDB,
                "regexp_matches(name, 'x\\'' OR 1=1 -- ')"),
            Arguments.of("regex_payload", "name.matches(" + PAYLOAD + ")", "MySQL", MYSQL,
                "name REGEXP 'x\\\\'' OR 1=1 -- '"),
            Arguments.of("regex_payload", "name.matches(" + PAYLOAD + ")", "BigQuery", BQ,
                "REGEXP_CONTAINS(name, 'x\\\\\\' OR 1=1 -- ')"),
            Arguments.of("regex_payload", "name.matches(" + PAYLOAD + ")", "Spark", SPARK,
                "name RLIKE 'x\\\\\\' OR 1=1 -- '")
        );
    }

    @ParameterizedTest(name = "{0} [{2}]")
    @MethodSource("regexTests")
    void testRegexPattern(String name, String celExpr, String dialectName, Dialect dialect,
                          String expectedSql) throws Exception {
        var ast = CelHelper.compile(celExpr);
        String sql = Cel2Sql.convert(ast, ConvertOptions.defaults().withDialect(dialect));
        assertThat(sql).as("%s: CEL '%s' [%s]", name, celExpr, dialectName)
            .isEqualTo(expectedSql);
    }

    @ParameterizedTest(name = "{0} parameterized [{2}]")
    @MethodSource("regexTests")
    void testRegexPatternParameterized(String name, String celExpr, String dialectName, Dialect dialect,
                                       String expectedSql) throws Exception {
        var ast = CelHelper.compile(celExpr);
        ConvertResult result = Cel2Sql.convertParameterized(ast, ConvertOptions.defaults().withDialect(dialect));
        // The pattern is not a bound parameter: it is inlined, so it must be escaped.
        assertThat(result.sql()).as("%s: CEL '%s' [%s]", name, celExpr, dialectName)
            .isEqualTo(expectedSql);
        assertThat(result.parameters()).as("Parameters for %s [%s]", name, dialectName).isEmpty();
    }

    // ------------------------------------------------------------------
    // Format strings are inlined in both modes too. MySQL has no format().
    // ------------------------------------------------------------------

    static Stream<Arguments> formatTests() {
        String celExpr = "\"x\\\\' %s\".format([name])";
        return Stream.of(
            Arguments.of("format_payload", celExpr, "PostgreSQL", PG, "FORMAT('x\\'' %s', name)"),
            Arguments.of("format_payload", celExpr, "SQLite", SQLITE, "printf('x\\'' %s', name)"),
            Arguments.of("format_payload", celExpr, "DuckDB", DUCKDB, "printf('x\\'' %s', name)"),
            Arguments.of("format_payload", celExpr, "BigQuery", BQ, "FORMAT('x\\\\\\' %s', name)"),
            Arguments.of("format_payload", celExpr, "Spark", SPARK, "format_string('x\\\\\\' %s', name)")
        );
    }

    @ParameterizedTest(name = "{0} [{2}]")
    @MethodSource("formatTests")
    void testFormatString(String name, String celExpr, String dialectName, Dialect dialect,
                          String expectedSql) throws Exception {
        var ast = CelHelper.compile(formatCompiler(), celExpr);
        String sql = Cel2Sql.convert(ast, ConvertOptions.defaults().withDialect(dialect));
        assertThat(sql).as("%s [%s]", name, dialectName).isEqualTo(expectedSql);
    }

    @ParameterizedTest(name = "{0} parameterized [{2}]")
    @MethodSource("formatTests")
    void testFormatStringParameterized(String name, String celExpr, String dialectName, Dialect dialect,
                                       String expectedSql) throws Exception {
        var ast = CelHelper.compile(formatCompiler(), celExpr);
        ConvertResult result = Cel2Sql.convertParameterized(ast, ConvertOptions.defaults().withDialect(dialect));
        assertThat(result.sql()).as("%s [%s]", name, dialectName).isEqualTo(expectedSql);
        assertThat(result.parameters()).as("Parameters for %s [%s]", name, dialectName).isEmpty();
    }

    // ------------------------------------------------------------------
    // PostgreSQL needs the quantity and unit quoted; SQLite needs one signed
    // modifier, because '-+1 hours' makes datetime() return NULL.
    // ------------------------------------------------------------------

    static Stream<Arguments> durationArithmeticTests() {
        String minus = "created_at - duration(\"60m\") < timestamp(\"2021-09-01T18:00:00Z\")";
        String plus = "created_at + duration(\"90s\") < timestamp(\"2021-09-01T18:00:00Z\")";
        String minusNegative = "created_at - duration(\"-60m\") < timestamp(\"2021-09-01T18:00:00Z\")";
        return Stream.of(
            Arguments.of("timestamp_minus_duration", minus, "PostgreSQL", PG,
                "created_at - INTERVAL '1 HOUR' < CAST('2021-09-01T18:00:00Z' AS TIMESTAMP WITH TIME ZONE)"),
            Arguments.of("timestamp_minus_duration", minus, "SQLite", SQLITE,
                "datetime(created_at, '-1 hours') < datetime('2021-09-01T18:00:00Z')"),
            Arguments.of("timestamp_minus_duration", minus, "MySQL", MYSQL,
                "created_at - INTERVAL 1 HOUR < CAST('2021-09-01T18:00:00Z' AS DATETIME)"),

            Arguments.of("timestamp_plus_duration", plus, "PostgreSQL", PG,
                "created_at + INTERVAL '90 SECOND' < CAST('2021-09-01T18:00:00Z' AS TIMESTAMP WITH TIME ZONE)"),
            Arguments.of("timestamp_plus_duration", plus, "SQLite", SQLITE,
                "datetime(created_at, '+90 seconds') < datetime('2021-09-01T18:00:00Z')"),
            Arguments.of("timestamp_plus_duration", plus, "MySQL", MYSQL,
                "created_at + INTERVAL 90 SECOND < CAST('2021-09-01T18:00:00Z' AS DATETIME)"),

            // Subtracting a negative duration flips the modifier's sign the other way.
            Arguments.of("timestamp_minus_negative_duration", minusNegative, "PostgreSQL", PG,
                "created_at - INTERVAL '-1 HOUR' < CAST('2021-09-01T18:00:00Z' AS TIMESTAMP WITH TIME ZONE)"),
            Arguments.of("timestamp_minus_negative_duration", minusNegative, "SQLite", SQLITE,
                "datetime(created_at, '+1 hours') < datetime('2021-09-01T18:00:00Z')")
        );
    }

    @ParameterizedTest(name = "{0} [{2}]")
    @MethodSource("durationArithmeticTests")
    void testDurationArithmetic(String name, String celExpr, String dialectName, Dialect dialect,
                                String expectedSql) throws Exception {
        var ast = CelHelper.compile(celExpr);
        String sql = Cel2Sql.convert(ast, ConvertOptions.defaults().withDialect(dialect));
        assertThat(sql).as("%s: CEL '%s' [%s]", name, celExpr, dialectName)
            .isEqualTo(expectedSql);
    }

    /** PostgreSQL has no {@code INTERVAL expr UNIT} form. */
    @Test
    void postgresIntervalFromIntegerLiteralIsQuoted() throws Exception {
        StringBuilder w = new StringBuilder("ts + ");
        PG.writeInterval(w, () -> w.append("-5"), "DAY");
        assertThat(w.toString()).isEqualTo("ts + INTERVAL '-5 DAY'");
    }

    @Test
    void postgresIntervalFromExpressionMultipliesAUnitInterval() throws Exception {
        StringBuilder w = new StringBuilder("ts + ");
        PG.writeInterval(w, () -> w.append("age + 1"), "DAY");
        assertThat(w.toString()).isEqualTo("ts + (age + 1) * INTERVAL '1 DAY'");
    }
}
