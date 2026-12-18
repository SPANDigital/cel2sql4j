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
        new FieldSchema("labels", "json", true, 1, null, true, false, "text"),
        new FieldSchema("items", "jsonb", true, 1, null, true, true, "jsonb"),
        new FieldSchema("parts", "json", true, 1, null, true, false, "json"))));

    private static CelCompiler productCompiler() {
        Map<String, CelType> fields = new LinkedHashMap<>();
        fields.put("name", SimpleType.STRING);
        fields.put("metadata", SimpleType.DYN);
        fields.put("attributes", SimpleType.DYN);
        fields.put("tags", ListType.create(SimpleType.STRING));
        fields.put("labels", ListType.create(SimpleType.STRING));
        fields.put("items", ListType.create(SimpleType.DYN));
        fields.put("parts", ListType.create(SimpleType.DYN));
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

    // Lists held in JSON (conformance SPEC.md, "JSON lists"). has() on a two-key path under the
    // element, and exists() over a dyn list one key into a column, are in the suite
    // (json/json_array_objects_has_nested*, json/json_dyn_list_exists*). These are the other
    // forms of the same two defects: a field of the element compared, has() of one key under it,
    // all(), a nested dyn list, and has() on a path into a json (not jsonb) column.

    static Stream<Arguments> jsonLists() {
        String field = "product.items.exists(i, i.sku.code == \"A1\")";
        String hasOne = "product.items.exists(i, has(i.sku))";
        String hasOneJson = "product.parts.exists(p, has(p.sku))";
        String allNested = "product.parts.all(p, has(p.sku.code))";
        String shadowed = "product.items.exists(i, has(i.sku) && [\"a\"].exists(i, i == \"a\"))";
        String dynNested = "product.attributes.specs.finishes.exists(f, f == \"matte\")";
        String dynOne = "product.metadata.labels.exists_one(l, l == \"new\")";
        String hasJsonColumn = "has(product.attributes.specs.color)";
        return Stream.of(
            Arguments.of(field, PG, "EXISTS (SELECT 1 FROM jsonb_array_elements(product.items) AS i WHERE i->'sku'->>'code' = 'A1')"),
            Arguments.of(field, MYSQL, "(SELECT COUNT(*) FROM JSON_TABLE(product.items, '$[*]' COLUMNS(value JSON PATH '$')) AS i WHERE i.value->>'$.sku.code' = 'A1') > 0"),
            Arguments.of(field, SQLITE, "EXISTS (SELECT 1 FROM json_each(product.items) AS i WHERE json_extract(json_extract(i.value, '$.sku'), '$.code') = 'A1')"),
            Arguments.of(field, DUCKDB, "EXISTS (SELECT 1 FROM UNNEST(CAST(product.items AS JSON[])) AS _t(i) WHERE (i->'sku'->>'code') = 'A1')"),
            Arguments.of(hasOne, PG, "EXISTS (SELECT 1 FROM jsonb_array_elements(product.items) AS i WHERE i ? 'sku')"),
            Arguments.of(hasOneJson, PG, "EXISTS (SELECT 1 FROM json_array_elements(product.parts) AS p WHERE p->'sku' IS NOT NULL)"),
            Arguments.of(hasOne, MYSQL, "(SELECT COUNT(*) FROM JSON_TABLE(product.items, '$[*]' COLUMNS(value JSON PATH '$')) AS i WHERE JSON_CONTAINS_PATH(i.value, 'one', '$.sku')) > 0"),
            Arguments.of(allNested, PG, "NOT EXISTS (SELECT 1 FROM json_array_elements(product.parts) AS p WHERE NOT (p->'sku'->'code' IS NOT NULL))"),
            Arguments.of(allNested, DUCKDB, "NOT EXISTS (SELECT 1 FROM UNNEST(CAST(product.parts AS JSON[])) AS _t(p) WHERE NOT (json_exists(p, '$.sku.code')))"),
            Arguments.of(shadowed, PG, "EXISTS (SELECT 1 FROM jsonb_array_elements(product.items) AS i WHERE i ? 'sku' AND EXISTS (SELECT 1 FROM UNNEST(ARRAY['a']) AS i WHERE i = 'a'))"),
            Arguments.of(dynNested, PG, "EXISTS (SELECT 1 FROM json_array_elements_text(product.attributes->'specs'->'finishes') AS f WHERE f = 'matte')"),
            Arguments.of(dynNested, MYSQL, "(SELECT COUNT(*) FROM JSON_TABLE(product.attributes->>'$.specs.finishes', '$[*]' COLUMNS(value TEXT PATH '$')) AS f WHERE f.value = 'matte') > 0"),
            Arguments.of(dynNested, DUCKDB, "EXISTS (SELECT 1 FROM UNNEST(CAST((product.attributes->'specs'->'finishes') AS VARCHAR[])) AS _t(f) WHERE f = 'matte')"),
            Arguments.of(dynNested, BQ, "EXISTS (SELECT 1 FROM UNNEST(JSON_VALUE_ARRAY(JSON_QUERY(JSON_QUERY(product.attributes, '$.specs'), '$.finishes'))) AS f WHERE f = 'matte')"),
            Arguments.of(dynNested, SPARK, "EXISTS (SELECT 1 FROM EXPLODE(from_json(get_json_object(get_json_object(product.attributes, '$.specs'), '$.finishes'), 'ARRAY<STRING>')) AS f WHERE f = 'matte')"),
            Arguments.of(dynOne, PG, "(SELECT COUNT(*) FROM jsonb_array_elements_text(product.metadata->'labels') AS l WHERE l = 'new') = 1"),
            Arguments.of(hasJsonColumn, PG, "product.attributes->'specs'->'color' IS NOT NULL"),
            Arguments.of("has(product.metadata.specs.color)", PG, "jsonb_extract_path(product.metadata, 'specs', 'color') IS NOT NULL"));
    }

    @ParameterizedTest(name = "{0} [{1}]")
    @MethodSource("jsonLists")
    void jsonLists(String cel, Dialect dialect, String expected) throws Exception {
        assertThat(convert(cel, dialect)).isEqualTo(expected);
    }

    // On DuckDB the WHERE of a comprehension's subquery is a whole condition (conformance SPEC.md,
    // "JSON access on DuckDB"): a single-step access that begins it is bare, as at the top level.
    // exists() is in the suite (json/json_dyn_list_objects_exists); these are the other
    // comprehensions, and the places inside that WHERE where the access is still parenthesized:
    // a comparison that is an operand of AND is not the whole condition, as at the top level.

    static Stream<Arguments> duckDbComprehensionWhere() {
        String src = "UNNEST(CAST(product.items AS JSON[])) AS _t(i)";
        return Stream.of(
            Arguments.of("product.items.exists_one(i, i.color == \"red\")",
                "(SELECT COUNT(*) FROM " + src + " WHERE i->>'color' = 'red') = 1"),
            Arguments.of("product.items.all(i, i.color == \"red\")",
                "NOT EXISTS (SELECT 1 FROM " + src + " WHERE NOT (i->>'color' = 'red'))"),
            Arguments.of("size(product.items.filter(i, i.color == \"red\")) > 0",
                "COALESCE(array_length(ARRAY(SELECT i FROM " + src + " WHERE i->>'color' = 'red')), 0) > 0"),
            Arguments.of("product.items.exists(i, i.color == \"red\" && i.size == \"M\")",
                "EXISTS (SELECT 1 FROM " + src + " WHERE (i->>'color') = 'red' AND (i->>'size') = 'M')"),
            Arguments.of("product.items.exists(i, \"red\" == i.color)",
                "EXISTS (SELECT 1 FROM " + src + " WHERE 'red' = (i->>'color'))"),
            // The condition outside the subquery is unchanged.
            Arguments.of("product.name == \"a\" && product.items.exists(i, i.color == \"red\")",
                "product.name = 'a' AND EXISTS (SELECT 1 FROM " + src + " WHERE i->>'color' = 'red')"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("duckDbComprehensionWhere")
    void duckDbComprehensionWhereIsAWholeCondition(String cel, String expected) throws Exception {
        assertThat(convert(cel, DUCKDB)).isEqualTo(expected);
    }
}
