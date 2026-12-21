package com.spandigital.cel2sql;

import com.spandigital.cel2sql.dialect.Dialect;
import com.spandigital.cel2sql.dialect.duckdb.DuckDbDialect;
import com.spandigital.cel2sql.dialect.mysql.MySqlDialect;
import com.spandigital.cel2sql.dialect.opensearch.OpenSearchDialect;
import com.spandigital.cel2sql.dialect.postgres.PostgresDialect;
import com.spandigital.cel2sql.dialect.sqlite.SqliteDialect;
import com.spandigital.cel2sql.testutil.CelHelper;
import dev.cel.common.types.ListType;
import dev.cel.common.types.MapType;
import dev.cel.common.types.SimpleType;
import dev.cel.compiler.CelCompiler;
import dev.cel.compiler.CelCompilerFactory;
import dev.cel.parser.CelStandardMacro;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Constant conditions, a JSON value in a list, and the string {@code LIKE} tests, in the forms the
 * conformance suite does not reach. The suite covers {@code x in []}, {@code !(x in [])},
 * {@code [].exists(...)} and {@code FALSE} under {@code AND} on OpenSearch (SPEC.md, "Empty lists",
 * "OpenSearch", "Constant conditions"), {@code page.title in [...]} on MySQL (SPEC.md, "A JSON
 * value in a list") and {@code !page.title.startsWith(...)} on DuckDB (SPEC.md, "JSON access on
 * DuckDB").
 */
class Cel2SqlConstantConditionTest {

    private static final Dialect PG = new PostgresDialect();
    private static final Dialect MYSQL = new MySqlDialect();
    private static final Dialect SQLITE = new SqliteDialect();
    private static final Dialect DUCKDB = new DuckDbDialect();
    private static final Dialect OPENSEARCH = new OpenSearchDialect();

    private static CelCompiler compiler() {
        return CelCompilerFactory.standardCelCompilerBuilder()
            .setStandardMacros(CelStandardMacro.STANDARD_MACROS)
            .addVar("name", SimpleType.STRING)
            .addVar("age", SimpleType.INT)
            .addVar("string_list", ListType.create(SimpleType.STRING))
            .addVar("page", MapType.create(SimpleType.STRING, SimpleType.STRING))
            .addVar("doc", MapType.create(SimpleType.STRING, ListType.create(SimpleType.STRING)))
            .build();
    }

    private static String convert(String cel, Dialect dialect) throws Exception {
        return Cel2Sql.convert(CelHelper.compile(compiler(), cel),
            ConvertOptions.defaults().withDialect(dialect).withJsonVariables("page", "doc"));
    }

    static Stream<Arguments> constantConditions() {
        return Stream.of(
            // all() over [] is true, exists_one() false; as a condition, negated, and as an operand
            // of AND and OR.
            Arguments.of("[].all(x, x == name)", PG, "TRUE"),
            Arguments.of("[].all(x, x == name)", OPENSEARCH, "1 = 1"),
            Arguments.of("[].exists_one(x, x == name) || age > 40", PG, "FALSE OR age > 40"),
            Arguments.of("[].exists_one(x, x == name) || age > 40", OPENSEARCH, "1 = 0 OR age > 40"),
            Arguments.of("!([].all(x, x == name)) && age > 40", MYSQL, "NOT TRUE AND age > 40"),
            Arguments.of("!([].all(x, x == name)) && age > 40", OPENSEARCH, "1 = 0 AND age > 40"),
            Arguments.of("!([].exists(x, x == name))", SQLITE, "NOT FALSE"),
            Arguments.of("!([].exists(x, x == name))", OPENSEARCH, "1 = 1"),

            // A boolean literal that is a condition, on OpenSearch: the whole condition, under !,
            // pushed down through AND, and the condition of a conditional.
            Arguments.of("true", PG, "TRUE"),
            Arguments.of("true", OPENSEARCH, "1 = 1"),
            Arguments.of("!true", OPENSEARCH, "1 = 0"),
            Arguments.of("!(age > 30 && false)", OPENSEARCH, "age <= 30 OR 1 = 1"),
            Arguments.of("(true ? age : 0) > 30", OPENSEARCH, "(CASE 1 = 1 WHEN TRUE THEN age WHEN FALSE THEN CAST(0 AS LONG) END) > 30"),

            // A literal or an empty-list membership that is an operand of a comparison is not a
            // condition: it is written as the literal is.
            Arguments.of("(name in []) == false", PG, "FALSE IS FALSE"),
            Arguments.of("(name in []) == false", OPENSEARCH, "FALSE = false"),
            Arguments.of("([].all(x, x == name)) == true", DUCKDB, "TRUE IS TRUE"));
    }

    @ParameterizedTest(name = "{0} [{1}]")
    @MethodSource("constantConditions")
    void constantConditions(String cel, Dialect dialect, String expected) throws Exception {
        assertThat(convert(cel, dialect)).isEqualTo(expected);
    }

    static Stream<Arguments> jsonValueInAList() {
        String index = "page[\"title\"] in [\"home\", \"about\"]";
        String inJson = "!(page.title in doc.labels)";
        String column = "name in [\"a\", \"b\"]";
        return Stream.of(
            // A key by index, and a list held in JSON: MEMBER OF on MySQL, NULL for a missing key.
            Arguments.of(index, MYSQL, "page->>'$.title' MEMBER OF(JSON_ARRAY('home', 'about'))"),
            Arguments.of(index, PG, "page->>'title' = ANY(ARRAY['home', 'about'])"),
            Arguments.of(inJson, MYSQL, "NOT (page->>'$.title' MEMBER OF(doc->'$.labels'))"),
            Arguments.of(inJson, PG, "NOT (CASE WHEN page->>'title' IS NOT NULL AND doc->'labels' IS NOT NULL THEN "
                + "COALESCE(page->>'title' = ANY(ARRAY(SELECT jsonb_array_elements_text(doc->'labels'))), FALSE) END)"),
            // A column keeps JSON_OVERLAPS: its NULL is CEL's null, which is in no list of strings.
            Arguments.of(column, MYSQL, "JSON_OVERLAPS(JSON_ARRAY(name), JSON_ARRAY('a', 'b'))"));
    }

    @ParameterizedTest(name = "{0} [{1}]")
    @MethodSource("jsonValueInAList")
    void jsonValueInAList(String cel, Dialect dialect, String expected) throws Exception {
        assertThat(convert(cel, dialect)).isEqualTo(expected);
    }

    static Stream<Arguments> likeOfAJsonAccess() {
        String and = "age > 30 && page.title.startsWith(\"h\")";
        String ends = "!page.title.endsWith(\"t\")";
        String whole = "page.title.startsWith(\"h\")";
        String dynamic = "age > 30 && page.title.endsWith(name)";
        return Stream.of(
            // On DuckDB before 2.0, ->> binds more loosely than an operator to its left.
            Arguments.of(and, DUCKDB, "age > 30 AND (page->>'title') LIKE 'h%' ESCAPE '\\'"),
            Arguments.of(ends, DUCKDB, "NOT (page->>'title') LIKE '%t' ESCAPE '\\'"),
            Arguments.of(whole, DUCKDB, "page->>'title' LIKE 'h%' ESCAPE '\\'"),
            Arguments.of(dynamic, DUCKDB, "age > 30 AND RIGHT(page->>'title', LENGTH(name)) = name"),
            // Other dialects read the bare form correctly and keep it.
            Arguments.of(and, PG, "age > 30 AND page->>'title' LIKE 'h%' ESCAPE E'\\\\'"),
            Arguments.of(ends, PG, "NOT page->>'title' LIKE '%t' ESCAPE E'\\\\'"));
    }

    @ParameterizedTest(name = "{0} [{1}]")
    @MethodSource("likeOfAJsonAccess")
    void likeOfAJsonAccess(String cel, Dialect dialect, String expected) throws Exception {
        assertThat(convert(cel, dialect)).isEqualTo(expected);
    }
}
