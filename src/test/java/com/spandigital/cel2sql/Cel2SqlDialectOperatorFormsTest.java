package com.spandigital.cel2sql;

import com.spandigital.cel2sql.dialect.Dialect;
import com.spandigital.cel2sql.dialect.bigquery.BigQueryDialect;
import com.spandigital.cel2sql.dialect.duckdb.DuckDbDialect;
import com.spandigital.cel2sql.dialect.mysql.MySqlDialect;
import com.spandigital.cel2sql.dialect.postgres.PostgresDialect;
import com.spandigital.cel2sql.dialect.spark.SparkDialect;
import com.spandigital.cel2sql.dialect.sqlite.SqliteDialect;
import com.spandigital.cel2sql.error.ConversionException;
import dev.cel.common.types.ListType;
import dev.cel.common.types.MapType;
import dev.cel.common.types.SimpleType;
import dev.cel.compiler.CelCompiler;
import dev.cel.compiler.CelCompilerFactory;
import dev.cel.extensions.CelExtensions;
import dev.cel.parser.CelStandardMacro;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Operators whose SQL depends on the dialect in a way the plain form gets wrong: a JSON access
 * that is an operand of a comparison on DuckDB, list concatenation on MySQL, a regex with the
 * {@code (?i)} flag or with a pattern that is not a literal, and split() on MySQL.
 */
class Cel2SqlDialectOperatorFormsTest {

    private static final Dialect PG = new PostgresDialect();
    private static final Dialect MYSQL = new MySqlDialect();
    private static final Dialect SQLITE = new SqliteDialect();
    private static final Dialect DUCKDB = new DuckDbDialect();
    private static final Dialect BQ = new BigQueryDialect();
    private static final Dialect SPARK = new SparkDialect();

    private static final CelCompiler COMPILER = CelCompilerFactory.standardCelCompilerBuilder()
        .setStandardMacros(CelStandardMacro.STANDARD_MACROS)
        .addVar("name", SimpleType.STRING)
        .addVar("pattern", SimpleType.STRING)
        .addVar("age", SimpleType.INT)
        .addVar("tags", ListType.create(SimpleType.STRING))
        .addVar("string_list", ListType.create(SimpleType.STRING))
        .addVar("page", MapType.create(SimpleType.STRING, SimpleType.DYN))
        .addVar("doc", MapType.create(SimpleType.STRING, SimpleType.DYN))
        .addLibraries(CelExtensions.strings())
        .build();

    private static String convert(String cel, Dialect dialect) throws Exception {
        return Cel2Sql.convert(COMPILER.compile(cel).getAst(),
            ConvertOptions.defaults().withDialect(dialect).withJsonVariables("page", "doc"));
    }

    private static Arguments c(String cel, String dialectName, Dialect dialect, String sql) {
        return Arguments.of(cel, dialectName, dialect, sql);
    }

    // ===== JSON access as an operand of a comparison =====

    /**
     * On DuckDB before 2.0, {@code ->>} binds more loosely than an operator to its left, so a
     * single-step access is parenthesized wherever something may precede it. It stays bare as
     * the left operand of a comparison that is the whole condition or a whole parenthesized
     * group, except as the element of {@code in} (json/json_in_list in the conformance suite).
     * Other dialects never change.
     */
    static Stream<Arguments> jsonComparisonOperand() {
        return Stream.of(
            // Bare: nothing precedes the access.
            c("page.title > \"test\"", "DuckDB", DUCKDB, "page->>'title' > 'test'"),
            c("page.title == null", "DuckDB", DUCKDB, "page->>'title' IS NULL"),
            c("page[\"title\"] == \"test\"", "DuckDB", DUCKDB, "page->>'title' = 'test'"),
            // Parenthesized: right of an operator, or a comparison that is not the whole condition.
            c("\"test\" > page.title", "DuckDB", DUCKDB, "'test' > (page->>'title')"),
            c("\"a\" < page.title", "DuckDB", DUCKDB, "'a' < (page->>'title')"),
            c("age > 30 && page.title == null", "DuckDB", DUCKDB, "age > 30 AND (page->>'title') IS NULL"),
            c("age > 30 && page[\"title\"] == \"test\"", "DuckDB", DUCKDB,
                "age > 30 AND (page->>'title') = 'test'"),
            c("age > 30 && page.title in [\"a\", \"b\"]", "DuckDB", DUCKDB,
                "age > 30 AND (page->>'title') = ANY(['a', 'b'])"),
            c("!(page.title < \"a\" || age > 1)", "DuckDB", DUCKDB,
                "NOT ((page->>'title') < 'a' OR age > 1)"),
            c("(page.title < \"a\") == true", "DuckDB", DUCKDB, "(page->>'title') < 'a' IS TRUE"),
            // page.title is dyn here: its != and, away from the top, its == test for JSON null
            // first, and the comparison in the ELSE is not at the start of a condition.
            c("page.title != \"test\"", "DuckDB", DUCKDB,
                "CASE WHEN json_type(page->'title') = 'NULL' THEN TRUE ELSE (page->>'title') != 'test' END"),
            c("!(page.title == \"a\" || age > 1)", "DuckDB", DUCKDB,
                "NOT (CASE WHEN json_type(page->'title') = 'NULL' THEN FALSE ELSE (page->>'title') = 'a' END "
                    + "OR age > 1)"),
            // A chain of two steps is parenthesized already, and not twice.
            c("page.a.b == \"x\"", "DuckDB", DUCKDB, "(page->'a'->>'b') = 'x'"),
            c("\"x\" == page.a.b", "DuckDB", DUCKDB, "'x' = (page->'a'->>'b')")
        );
    }

    @ParameterizedTest(name = "{1}: {0}")
    @MethodSource("jsonComparisonOperand")
    void jsonComparisonOperand(String cel, String dialectName, Dialect dialect, String sql) throws Exception {
        assertThat(convert(cel, dialect)).isEqualTo(sql);
    }

    // ===== List concatenation =====

    /** On MySQL lists are JSON arrays and || is logical OR, so they are joined by JSON_MERGE_PRESERVE. */
    static Stream<Arguments> listConcat() {
        return Stream.of(
            c("\"x\" in tags + string_list + [\"y\"]", "MySQL", MYSQL,
                "JSON_OVERLAPS(JSON_ARRAY('x'), JSON_MERGE_PRESERVE(JSON_MERGE_PRESERVE(tags, string_list), JSON_ARRAY('y')))"),
            c("size(tags + string_list) == 2", "MySQL", MYSQL,
                "JSON_LENGTH(JSON_MERGE_PRESERVE(tags, string_list)) = 2")
        );
    }

    @ParameterizedTest(name = "{1}: {0}")
    @MethodSource("listConcat")
    void listConcat(String cel, String dialectName, Dialect dialect, String sql) throws Exception {
        assertThat(convert(cel, dialect)).isEqualTo(sql);
    }

    // ===== Regex =====

    /**
     * A leading (?i) must make the match ignore case: MySQL's REGEXP follows the column's
     * collation, so it is REGEXP_LIKE with match type 'i'; BigQuery's REGEXP_CONTAINS has no
     * option and reads the flag in the pattern. A pattern that is not a literal is passed
     * unchanged, with each dialect's own operator or function.
     */
    static Stream<Arguments> regex() {
        return Stream.of(
            c("name.matches(\"^alice$\")", "MySQL", MYSQL, "name REGEXP '^alice$'"),
            c("name.matches(\"^alice$\")", "BigQuery", BQ, "REGEXP_CONTAINS(name, '^alice$')"),
            c("matches(name, pattern)", "MySQL", MYSQL, "name REGEXP pattern")
        );
    }

    @ParameterizedTest(name = "{1}: {0}")
    @MethodSource("regex")
    void regex(String cel, String dialectName, Dialect dialect, String sql) throws Exception {
        assertThat(convert(cel, dialect)).isEqualTo(sql);
    }

    // ===== split() =====

    /**
     * The split of a NULL string is NULL, and so is its length, as CEL fails on null.split(): the
     * length of a split takes no COALESCE(..., 0), with or without a limit, unlike the length of a
     * stored array (conformance SPEC.md, "Splitting a string"; strings/split_size). PostgreSQL
     * writes CARDINALITY, as ARRAY_LENGTH(a, 1) is NULL for an empty array.
     */
    static Stream<Arguments> splitLength() {
        return Stream.of(
            Arguments.of("name.split(\" \").size() == 3", "PostgreSQL", PG,
                "CARDINALITY(regexp_split_to_array(name, '***=' || ' ')) = 3"),
            Arguments.of("name.split(\" \").size() == 3", "DuckDB", DUCKDB,
                "array_length(STRING_SPLIT(name, ' ')) = 3"),
            Arguments.of("name.split(\" \").size() == 3", "BigQuery", BQ,
                "ARRAY_LENGTH(SPLIT(name, ' ')) = 3"),
            Arguments.of("name.split(\" \").size() == 3", "Spark", SPARK,
                "array_size(split(name, ' ')) = 3"),
            Arguments.of("size(name.split(\" \")) == 3", "PostgreSQL", PG,
                "CARDINALITY(regexp_split_to_array(name, '***=' || ' ')) = 3"),
            Arguments.of("name.split(\" \", 2).size() == 2", "PostgreSQL", PG,
                "CARDINALITY(CASE WHEN CARDINALITY(regexp_split_to_array(name, '***=' || ' ')) > 2 THEN (regexp_split_to_array(name, '***=' || ' '))[1:1]"
                    + " || ARRAY_TO_STRING((regexp_split_to_array(name, '***=' || ' '))[2:], ' ') ELSE regexp_split_to_array(name, '***=' || ' ') END) = 2"),
            Arguments.of("name.split(\" \", 2).size() == 2", "Spark", SPARK,
                "array_size(split(name, ' ', 2)) = 2"),
            Arguments.of("size(string_list) == 3", "PostgreSQL", PG,
                "CARDINALITY(string_list) = 3"),
            Arguments.of("size(string_list) == 3", "DuckDB", DUCKDB, "array_length(string_list) = 3"),
            Arguments.of("size(string_list) == 3", "BigQuery", BQ, "ARRAY_LENGTH(string_list) = 3"),
            Arguments.of("size(string_list) == 3", "Spark", SPARK, "array_size(string_list) = 3")
        );
    }

    @ParameterizedTest(name = "{1}: {0}")
    @MethodSource("splitLength")
    void splitLength(String cel, String dialectName, Dialect dialect, String sql) throws Exception {
        assertThat(convert(cel, dialect)).isEqualTo(sql);
    }

    /**
     * MySQL has no function that splits a string into an array, so split() is refused, as on
     * SQLite, instead of JSON_ARRAY(str), which ignores the delimiter.
     */
    static Stream<Arguments> splitRefused() {
        return Stream.of(
            Arguments.of("name.split(\" \").size() == 3", "MySQL", MYSQL),
            Arguments.of("\"a,b,c\".split(\",\").size() == 3", "MySQL", MYSQL),
            Arguments.of("name.split(\" \", 2).size() == 2", "MySQL", MYSQL),
            Arguments.of("name.split(\" \").size() == 3", "SQLite", SQLITE),
            // A limit of 0 or 1 does not split, but there is no list to give either.
            Arguments.of("name.split(\" \", 0).size() == 0", "MySQL", MYSQL),
            Arguments.of("name.split(\" \", 1).size() == 1", "SQLite", SQLITE)
        );
    }

    @ParameterizedTest(name = "{1}: {0}")
    @MethodSource("splitRefused")
    void splitRefused(String cel, String dialectName, Dialect dialect) {
        assertThatThrownBy(() -> convert(cel, dialect))
            .isInstanceOf(ConversionException.class)
            .hasMessage("Unsupported operation");
    }

    /**
     * A split with a limit of 0 or 1 is a CASE expression, which an index puts in parentheses on
     * every dialect, (CASE ... END)[1], not only where the list being indexed always is (suite
     * SPEC.md, "Splitting a string"; strings/split_limit_rest asserts a limit of 2 only).
     */
    static Stream<Arguments> splitLimitIndexed() {
        return Stream.of(
            Arguments.of("name.split(\" \", 1)[0] == \"a\"", "PostgreSQL", PG,
                "(CASE WHEN name IS NOT NULL THEN ARRAY[name] END)[1] = 'a'"),
            Arguments.of("name.split(\" \", 1)[0] == \"a\"", "DuckDB", DUCKDB,
                "(CASE WHEN name IS NOT NULL THEN [name] END)[1] = 'a'"),
            Arguments.of("name.split(\" \", 1)[0] == \"a\"", "BigQuery", BQ,
                "(CASE WHEN name IS NOT NULL THEN [name] END)[SAFE_OFFSET(0)] = 'a'"),
            Arguments.of("name.split(\" \", 1)[0] == \"a\"", "Spark", SPARK,
                "get((CASE WHEN name IS NOT NULL THEN array(name) END), 0) = 'a'"),
            Arguments.of("name.split(\" \", 2)[1] == \"a\"", "Spark", SPARK,
                "get(split(name, ' ', 2), 1) = 'a'")
        );
    }

    @ParameterizedTest(name = "{1}: {0}")
    @MethodSource("splitLimitIndexed")
    void splitLimitIndexed(String cel, String dialectName, Dialect dialect, String sql) throws Exception {
        assertThat(convert(cel, dialect)).isEqualTo(sql);
    }

    /** A limit that is not a literal cannot choose between the forms (strings/split_limit_expression). */
    @Test
    void splitLimitMustBeALiteral() {
        assertThatThrownBy(() -> convert("name.split(\" \", 1 + 1).size() == 2", SPARK))
            .isInstanceOf(ConversionException.class);
    }
}
