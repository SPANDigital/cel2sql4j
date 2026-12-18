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
     * group. Other dialects never change.
     */
    static Stream<Arguments> jsonComparisonOperand() {
        return Stream.of(
            // Bare: nothing precedes the access.
            c("page.title == \"test\"", "DuckDB", DUCKDB, "page->>'title' = 'test'"),
            c("!(page.title == \"test\")", "DuckDB", DUCKDB, "NOT (page->>'title' = 'test')"),
            c("page.title != \"test\"", "DuckDB", DUCKDB, "page->>'title' != 'test'"),
            c("page.title == null", "DuckDB", DUCKDB, "page->>'title' IS NULL"),
            c("page[\"title\"] == \"test\"", "DuckDB", DUCKDB, "page->>'title' = 'test'"),
            c("page.title in [\"a\", \"b\"]", "DuckDB", DUCKDB, "page->>'title' = ANY(['a', 'b'])"),
            // Parenthesized: right of an operator, or a comparison that is not the whole condition.
            c("age > 30 && page.title == \"test\"", "DuckDB", DUCKDB,
                "age > 30 AND (page->>'title') = 'test'"),
            c("page.title == \"test\" || page.title == \"about\"", "DuckDB", DUCKDB,
                "(page->>'title') = 'test' OR (page->>'title') = 'about'"),
            c("\"test\" == page.title", "DuckDB", DUCKDB, "'test' = (page->>'title')"),
            c("\"test\" != page.title", "DuckDB", DUCKDB, "'test' != (page->>'title')"),
            c("\"a\" < page.title", "DuckDB", DUCKDB, "'a' < (page->>'title')"),
            c("age > 30 && page.title == null", "DuckDB", DUCKDB, "age > 30 AND (page->>'title') IS NULL"),
            c("age > 30 && page[\"title\"] == \"test\"", "DuckDB", DUCKDB,
                "age > 30 AND (page->>'title') = 'test'"),
            c("age > 30 && page.title in [\"a\", \"b\"]", "DuckDB", DUCKDB,
                "age > 30 AND (page->>'title') = ANY(['a', 'b'])"),
            c("!(page.title == \"a\" || age > 1)", "DuckDB", DUCKDB,
                "NOT ((page->>'title') = 'a' OR age > 1)"),
            c("(page.title == \"a\") == true", "DuckDB", DUCKDB, "(page->>'title') = 'a' IS TRUE"),
            // A chain of two steps is parenthesized already, and not twice.
            c("page.a.b == \"x\"", "DuckDB", DUCKDB, "(page->'a'->>'b') = 'x'"),
            c("\"x\" == page.a.b", "DuckDB", DUCKDB, "'x' = (page->'a'->>'b')"),
            // Other dialects read every form correctly and are unchanged.
            c("age > 30 && page.title == \"test\"", "PostgreSQL", PG, "age > 30 AND page->>'title' = 'test'"),
            c("\"test\" == page.title", "PostgreSQL", PG, "'test' = page->>'title'"),
            c("age > 30 && page.title == \"test\"", "MySQL", MYSQL, "age > 30 AND page->>'$.title' = 'test'"),
            c("\"test\" == page.title", "SQLite", SQLITE, "'test' = json_extract(page, '$.title')"),
            c("\"test\" == page.title", "BigQuery", BQ, "'test' = JSON_VALUE(page, '$.title')"),
            c("\"test\" == page.title", "Spark", SPARK, "'test' = get_json_object(page, '$.title')")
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
            c("1 in [1] + [2, 3]", "MySQL", MYSQL,
                "JSON_OVERLAPS(JSON_ARRAY(1), JSON_MERGE_PRESERVE(JSON_ARRAY(1), JSON_ARRAY(2, 3)))"),
            c("\"unique\" in tags + string_list", "MySQL", MYSQL,
                "JSON_OVERLAPS(JSON_ARRAY('unique'), JSON_MERGE_PRESERVE(tags, string_list))"),
            c("\"x\" in tags + string_list + [\"y\"]", "MySQL", MYSQL,
                "JSON_OVERLAPS(JSON_ARRAY('x'), JSON_MERGE_PRESERVE(JSON_MERGE_PRESERVE(tags, string_list), JSON_ARRAY('y')))"),
            c("size(tags + string_list) == 2", "MySQL", MYSQL,
                "COALESCE(JSON_LENGTH(JSON_MERGE_PRESERVE(tags, string_list)), 0) = 2"),
            // Native arrays keep ||.
            c("\"unique\" in tags + string_list", "PostgreSQL", PG, "'unique' = ANY(tags || string_list)"),
            c("\"unique\" in tags + string_list", "DuckDB", DUCKDB, "'unique' = ANY(tags || string_list)"),
            c("\"unique\" in tags + string_list", "BigQuery", BQ, "'unique' IN UNNEST(tags || string_list)"),
            c("\"unique\" in tags + string_list", "Spark", SPARK, "array_contains(tags || string_list, 'unique')")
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
            c("name.matches(\"(?i)^alice$\")", "PostgreSQL", PG, "name ~* '^alice$'"),
            c("name.matches(\"(?i)^alice$\")", "MySQL", MYSQL, "REGEXP_LIKE(name, '^alice$', 'i')"),
            c("name.matches(\"(?i)^alice$\")", "DuckDB", DUCKDB, "regexp_matches(name, '^alice$', 'i')"),
            c("name.matches(\"(?i)^alice$\")", "BigQuery", BQ, "REGEXP_CONTAINS(name, '(?i)^alice$')"),
            c("name.matches(\"(?i)^alice$\")", "Spark", SPARK, "name RLIKE '(?i)^alice$'"),
            c("name.matches(\"^alice$\")", "MySQL", MYSQL, "name REGEXP '^alice$'"),
            c("name.matches(\"^alice$\")", "BigQuery", BQ, "REGEXP_CONTAINS(name, '^alice$')"),
            c("name.matches(pattern)", "PostgreSQL", PG, "name ~ pattern"),
            c("name.matches(pattern)", "MySQL", MYSQL, "name REGEXP pattern"),
            c("name.matches(pattern)", "DuckDB", DUCKDB, "regexp_matches(name, pattern)"),
            c("name.matches(pattern)", "BigQuery", BQ, "REGEXP_CONTAINS(name, pattern)"),
            c("name.matches(pattern)", "Spark", SPARK, "name RLIKE pattern"),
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
     * MySQL has no function that splits a string into an array, so split() is refused, as on
     * SQLite, instead of JSON_ARRAY(str), which ignores the delimiter.
     */
    static Stream<Arguments> splitRefused() {
        return Stream.of(
            Arguments.of("name.split(\" \").size() == 3", "MySQL", MYSQL),
            Arguments.of("\"a,b,c\".split(\",\").size() == 3", "MySQL", MYSQL),
            Arguments.of("name.split(\" \", 2).size() == 2", "MySQL", MYSQL),
            Arguments.of("name.split(\" \").size() == 3", "SQLite", SQLITE)
        );
    }

    @ParameterizedTest(name = "{1}: {0}")
    @MethodSource("splitRefused")
    void splitRefused(String cel, String dialectName, Dialect dialect) {
        assertThatThrownBy(() -> convert(cel, dialect))
            .isInstanceOf(ConversionException.class)
            .hasMessage("Unsupported operation");
    }
}
