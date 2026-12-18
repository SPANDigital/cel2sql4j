package com.spandigital.cel2sql;

import com.spandigital.cel2sql.dialect.Dialect;
import com.spandigital.cel2sql.dialect.bigquery.BigQueryDialect;
import com.spandigital.cel2sql.dialect.duckdb.DuckDbDialect;
import com.spandigital.cel2sql.dialect.mysql.MySqlDialect;
import com.spandigital.cel2sql.dialect.postgres.PostgresDialect;
import com.spandigital.cel2sql.dialect.spark.SparkDialect;
import com.spandigital.cel2sql.dialect.sqlite.SqliteDialect;
import com.spandigital.cel2sql.schema.FieldSchema;
import com.spandigital.cel2sql.schema.Schema;
import com.spandigital.cel2sql.testutil.CelHelper;
import dev.cel.common.types.CelType;
import dev.cel.common.types.ListType;
import dev.cel.common.types.MapType;
import dev.cel.common.types.SimpleType;
import dev.cel.common.types.StructType;
import dev.cel.common.types.CelTypeProvider;
import dev.cel.compiler.CelCompiler;
import dev.cel.compiler.CelCompilerFactory;
import dev.cel.parser.CelStandardMacro;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Access into JSON columns of a row-typed variable, described by a {@link Schema}: in
 * {@code product.metadata.brand} the column is {@code product.metadata} and {@code brand} is the
 * first key. Before, the table name was taken for the JSON column ({@code product->>'metadata'}),
 * which no engine can run, and every step of a nested access was a text extraction.
 */
class Cel2SqlJsonColumnTest {

    private static final Dialect PG = new PostgresDialect();
    private static final Dialect MYSQL = new MySqlDialect();
    private static final Dialect SQLITE = new SqliteDialect();
    private static final Dialect DUCKDB = new DuckDbDialect();
    private static final Dialect BQ = new BigQueryDialect();
    private static final Dialect SPARK = new SparkDialect();

    private static final Map<String, Schema> SCHEMAS = Map.of("product", new Schema(List.of(
        new FieldSchema("name", "text", false, 0, null, false, false, null),
        new FieldSchema("metadata", "jsonb", false, 0, null, true, true, null),
        new FieldSchema("attributes", "json", false, 0, null, true, false, null),
        new FieldSchema("tags", "jsonb", true, 1, null, true, true, "text"),
        new FieldSchema("labels", "json", true, 1, null, true, false, "text"))));

    private static CelCompiler productCompiler() {
        Map<String, CelType> fields = new LinkedHashMap<>();
        fields.put("name", SimpleType.STRING);
        fields.put("metadata", SimpleType.DYN);
        fields.put("attributes", SimpleType.DYN);
        fields.put("tags", ListType.create(SimpleType.STRING));
        fields.put("labels", ListType.create(SimpleType.STRING));
        StructType product = StructType.create("product", ImmutableSet.copyOf(fields.keySet()),
            f -> Optional.ofNullable(fields.get(f)));
        return CelCompilerFactory.standardCelCompilerBuilder()
            .setStandardMacros(CelStandardMacro.STANDARD_MACROS)
            .setTypeProvider(new CelTypeProvider() {
                @Override
                public ImmutableList<CelType> types() {
                    return ImmutableList.of(product);
                }

                @Override
                public Optional<CelType> findType(String typeName) {
                    return "product".equals(typeName) ? Optional.of(product) : Optional.empty();
                }
            })
            .addVar("product", product)
            .build();
    }

    private static String convert(String cel, Dialect dialect) throws Exception {
        return Cel2Sql.convert(CelHelper.compile(productCompiler(), cel),
            ConvertOptions.defaults().withDialect(dialect).withSchemas(SCHEMAS));
    }

    static Stream<Arguments> jsonColumns() {
        String deeper = "product.metadata.a.b.c == \"x\"";
        String size = "size(product.tags) > 1";
        String plain = "product.name == \"Widget\"";
        String json = "product.attributes.size == \"L\"";
        return Stream.of(
            // Field, nested, membership and has() are in the conformance suite (json/json_*).
            // Only the last step is a text extraction. MySQL allows -> only after a column, so
            // the path is one; DuckDB 2.0 needs the chain in parentheses.
            Arguments.of(deeper, PG, "product.metadata->'a'->'b'->>'c' = 'x'"),
            Arguments.of(deeper, MYSQL, "product.metadata->>'$.a.b.c' = 'x'"),
            Arguments.of(deeper, DUCKDB, "(product.metadata->'a'->'b'->>'c') = 'x'"),
            Arguments.of(deeper, BQ, "JSON_VALUE(JSON_QUERY(JSON_QUERY(product.metadata, '$.a'), '$.b'), '$.c') = 'x'"),

            Arguments.of(size, PG, "COALESCE(jsonb_array_length(product.tags), 0) > 1"),
            Arguments.of(size, MYSQL, "COALESCE(JSON_LENGTH(product.tags), 0) > 1"),
            Arguments.of(size, SQLITE, "COALESCE(json_array_length(product.tags), 0) > 1"),
            Arguments.of(size, DUCKDB, "COALESCE(json_array_length(product.tags), 0) > 1"),

            // A column that is not JSON, and a JSON (not JSONB) column.
            Arguments.of(plain, PG, "product.name = 'Widget'"),
            Arguments.of(plain, MYSQL, "product.name = 'Widget'"),
            Arguments.of(json, PG, "product.attributes->>'size' = 'L'"),
            Arguments.of(json, MYSQL, "product.attributes->>'$.size' = 'L'")
        );
    }

    @ParameterizedTest(name = "{0} [{1}]")
    @MethodSource("jsonColumns")
    void jsonColumnOfARowTypedVariable(String cel, Dialect dialect, String expected) throws Exception {
        assertThat(convert(cel, dialect)).isEqualTo(expected);
    }

    /** A nested JSON array is reached as JSON, not as text, before its elements are taken. */
    @Test
    void nestedJsonArrayIsJson() throws Exception {
        assertThat(convert("\"x\" in product.metadata.list", PG))
            .isEqualTo("'x' = ANY(ARRAY(SELECT jsonb_array_elements_text(product.metadata->'list')))");
    }

    // A variable named with withJsonVariables is the JSON column itself.

    private static CelCompiler jsonVariableCompiler() {
        return CelCompilerFactory.standardCelCompilerBuilder()
            .setStandardMacros(CelStandardMacro.STANDARD_MACROS)
            .addVar("context", MapType.create(SimpleType.STRING, SimpleType.DYN))
            .build();
    }

    static Stream<Arguments> jsonVariables() {
        String one = "context.host == \"web-1\"";
        String two = "context.server.host == \"web-1\"";
        return Stream.of(
            Arguments.of(one, PG, "context->>'host' = 'web-1'"),
            Arguments.of(one, MYSQL, "context->>'$.host' = 'web-1'"),
            Arguments.of(one, DUCKDB, "context->>'host' = 'web-1'"),
            Arguments.of(two, PG, "context->'server'->>'host' = 'web-1'"),
            Arguments.of(two, MYSQL, "context->>'$.server.host' = 'web-1'"),
            Arguments.of(two, SQLITE, "json_extract(json_extract(context, '$.server'), '$.host') = 'web-1'"),
            Arguments.of(two, DUCKDB, "(context->'server'->>'host') = 'web-1'"),
            Arguments.of(two, BQ, "JSON_VALUE(JSON_QUERY(context, '$.server'), '$.host') = 'web-1'"));
    }

    @ParameterizedTest(name = "{0} [{1}]")
    @MethodSource("jsonVariables")
    void nestedAccessIntoAJsonVariable(String cel, Dialect dialect, String expected) throws Exception {
        assertThat(Cel2Sql.convert(CelHelper.compile(jsonVariableCompiler(), cel),
            ConvertOptions.defaults().withDialect(dialect).withJsonVariables("context"))).isEqualTo(expected);
    }

    // A list held in JSON is unnested as JSON elements given as text. exists() and all() over a
    // jsonb column and over a JSON variable are in the conformance suite (json/json_array_*,
    // json/json_list_*); these are a json (not jsonb) column and filter().

    static Stream<Arguments> jsonArrayComprehensions() {
        String json = "product.labels.exists(l, l == \"a\")";
        String filter = "size(product.tags.filter(t, t != \"x\")) > 0";
        return Stream.of(
            Arguments.of(json, PG, "EXISTS (SELECT 1 FROM json_array_elements_text(product.labels) AS l WHERE l = 'a')"),
            Arguments.of(filter, PG,
                "COALESCE(ARRAY_LENGTH(ARRAY(SELECT t FROM jsonb_array_elements_text(product.tags) AS t WHERE t != 'x'), 1), 0) > 0"),
            Arguments.of(filter, DUCKDB,
                "COALESCE(array_length(ARRAY(SELECT t FROM UNNEST(CAST(product.tags AS VARCHAR[])) AS _t(t) WHERE t != 'x')), 0) > 0"),
            Arguments.of(filter, MYSQL,
                "COALESCE(JSON_LENGTH((SELECT JSON_ARRAYAGG(t.value) FROM JSON_TABLE(product.tags, '$[*]' COLUMNS(value TEXT PATH '$')) AS t WHERE t.value != 'x')), 0) > 0"),
            Arguments.of(filter, BQ,
                "COALESCE(ARRAY_LENGTH(ARRAY(SELECT t FROM UNNEST(JSON_VALUE_ARRAY(product.tags)) AS t WHERE t != 'x')), 0) > 0"),
            Arguments.of(filter, SPARK,
                "COALESCE(size((SELECT collect_list(t) FROM EXPLODE(from_json(product.tags, 'ARRAY<STRING>')) AS t WHERE t != 'x')), 0) > 0"));
    }

    @ParameterizedTest(name = "{0} [{1}]")
    @MethodSource("jsonArrayComprehensions")
    void comprehensionOverAJsonArray(String cel, Dialect dialect, String expected) throws Exception {
        assertThat(convert(cel, dialect)).isEqualTo(expected);
    }

    // JSON numbers (conformance SPEC.md, "JSON numbers"): + with a literal and comparison with a
    // literal or an expression are in the suite. Here both operands are JSON numbers, and the
    // operator is *, where the MySQL form (x) + 0 must be parenthesized.

    private static CelCompiler countsCompiler() {
        return CelCompilerFactory.standardCelCompilerBuilder()
            .setStandardMacros(CelStandardMacro.STANDARD_MACROS)
            .addVar("counts", MapType.create(SimpleType.STRING, SimpleType.INT))
            .addVar("page", MapType.create(SimpleType.STRING, SimpleType.STRING))
            .build();
    }

    static Stream<Arguments> jsonNumbers() {
        String product = "counts.a * 2 == counts.b";
        return Stream.of(
            Arguments.of(product, PG, "((counts->>'a')::numeric) * 2 = (counts->>'b')::numeric"),
            Arguments.of(product, MYSQL, "((counts->>'$.a') + 0) * 2 = (counts->>'$.b') + 0"),
            Arguments.of(product, SQLITE, "((json_extract(counts, '$.a')) + 0) * 2 = (json_extract(counts, '$.b')) + 0"),
            Arguments.of(product, DUCKDB, "((counts->>'a')::DOUBLE) * 2 = (counts->>'b')::DOUBLE"),
            Arguments.of(product, BQ,
                "(CAST(JSON_VALUE(counts, '$.a') AS FLOAT64)) * 2 = CAST(JSON_VALUE(counts, '$.b') AS FLOAT64)"));
    }

    @ParameterizedTest(name = "{0} [{1}]")
    @MethodSource("jsonNumbers")
    void jsonNumbers(String cel, Dialect dialect, String expected) throws Exception {
        assertThat(Cel2Sql.convert(CelHelper.compile(countsCompiler(), cel),
            ConvertOptions.defaults().withDialect(dialect).withJsonVariables("counts", "page"))).isEqualTo(expected);
    }

    // A JSON access as an operand of ||: the field form is in the suite (json/json_string_concat_*).

    static Stream<Arguments> jsonConcat() {
        String index = "\"x\" + page[\"title\"] == \"xhome\"";
        return Stream.of(
            Arguments.of(index, PG, "'x' || (page->>'title') = 'xhome'"),
            Arguments.of(index, DUCKDB, "'x' || (page->>'title') = 'xhome'"),
            Arguments.of(index, SQLITE, "'x' || json_extract(page, '$.title') = 'xhome'"));
    }

    @ParameterizedTest(name = "{0} [{1}]")
    @MethodSource("jsonConcat")
    void jsonAccessInConcatenation(String cel, Dialect dialect, String expected) throws Exception {
        assertThat(Cel2Sql.convert(CelHelper.compile(countsCompiler(), cel),
            ConvertOptions.defaults().withDialect(dialect).withJsonVariables("counts", "page"))).isEqualTo(expected);
    }
}
