package com.spandigital.cel2sql;

import com.spandigital.cel2sql.dialect.Dialect;
import com.spandigital.cel2sql.dialect.JSONPath;
import com.spandigital.cel2sql.dialect.SqlWriter;
import com.spandigital.cel2sql.dialect.bigquery.BigQueryDialect;
import com.spandigital.cel2sql.dialect.duckdb.DuckDbDialect;
import com.spandigital.cel2sql.dialect.mysql.MySqlDialect;
import com.spandigital.cel2sql.dialect.postgres.PostgresDialect;
import com.spandigital.cel2sql.dialect.spark.SparkDialect;
import com.spandigital.cel2sql.dialect.sqlite.SqliteDialect;
import com.spandigital.cel2sql.error.ConversionException;
import com.spandigital.cel2sql.schema.FieldSchema;
import com.spandigital.cel2sql.schema.Schema;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import dev.cel.common.types.CelType;
import dev.cel.common.types.CelTypeProvider;
import dev.cel.common.types.ListType;
import dev.cel.common.types.MapType;
import dev.cel.common.types.SimpleType;
import dev.cel.common.types.StructType;
import dev.cel.compiler.CelCompiler;
import dev.cel.compiler.CelCompilerFactory;
import dev.cel.parser.CelStandardMacro;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Forms of the suite v0.34.0 rules that the suite's cases do not reach (SPEC.md, "JSON key
 * chains", "Computed list indexes", "Membership in a dyn value"), from the review of the sync.
 */
class Cel2SqlConformanceV034FormsTest {

    private static final Dialect PG = new PostgresDialect();
    private static final Dialect MYSQL = new MySqlDialect();
    private static final Dialect SQLITE = new SqliteDialect();
    private static final Dialect DUCKDB = new DuckDbDialect();
    private static final Dialect BQ = new BigQueryDialect();
    private static final Dialect SPARK = new SparkDialect();

    private static final Map<String, Schema> SCHEMAS = Map.of("product", new Schema(List.of(
        new FieldSchema("tree_json", "json", false, 0, null, true, false, null))));

    private static final CelCompiler COMPILER = compiler();

    private static CelCompiler compiler() {
        Map<String, CelType> fields = new LinkedHashMap<>();
        fields.put("tree_json", SimpleType.DYN);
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
                public Optional<CelType> findType(String name) {
                    return "product".equals(name) ? Optional.of(product) : Optional.empty();
                }
            })
            .addVar("product", product)
            .addVar("tree", SimpleType.DYN)
            .addVar("page", MapType.create(SimpleType.STRING, SimpleType.STRING))
            .addVar("string_int_map", MapType.create(SimpleType.STRING, SimpleType.INT))
            .addVar("labels_doc", MapType.create(SimpleType.STRING, ListType.create(SimpleType.STRING)))
            .addVar("name", SimpleType.STRING)
            .addVar("key", SimpleType.STRING)
            .addVar("value", SimpleType.STRING)
            .addVar("rowid", SimpleType.DYN)
            .build();
    }

    private static ConvertOptions options(Dialect dialect) {
        return ConvertOptions.defaults().withDialect(dialect).withSchemas(SCHEMAS)
            .withJsonVariables("tree", "page", "string_int_map", "labels_doc", "rowid");
    }

    private static String convert(String cel, Dialect dialect) throws Exception {
        return Cel2Sql.convert(COMPILER.compile(cel).getAst(), options(dialect));
    }

    /** A typed value read from JSON is a JSON number as an index, never text compared with bounds. */
    @Test
    void aTypedJSONIndexIsReadAsAJSONNumber() throws Exception {
        String cel = "tree.labels[string_int_map.one] == \"x\"";
        assertThat(convert(cel, PG)).isEqualTo("CASE WHEN jsonb_typeof(tree->'labels') = 'array' THEN "
            + "tree->'labels'->>(CASE WHEN jsonb_typeof(string_int_map->'one') = 'number' THEN CASE WHEN "
            + "(string_int_map->>'one')::numeric BETWEEN 0 AND 2147483647 AND (string_int_map->>'one')::numeric = "
            + "FLOOR((string_int_map->>'one')::numeric) THEN CAST((string_int_map->>'one')::numeric AS INTEGER) END END) "
            + "END = 'x'");
        assertThat(convert(cel, BQ)).contains("CAST(JSON_VALUE(string_int_map, '$.one') AS FLOAT64) BETWEEN 0")
            .doesNotContain("WHEN JSON_VALUE(string_int_map, '$.one') BETWEEN");
    }

    /** The element of a list of strings keeps the length of its text. */
    @Test
    void sizeOfAStringElementIsItsLength() throws Exception {
        assertThat(convert("size(labels_doc.labels[0]) == 2", PG))
            .isEqualTo("LENGTH(CASE WHEN jsonb_typeof(labels_doc->'labels') = 'array' THEN labels_doc->'labels'->>0 END) = 2");
        assertThat(convert("size(tree.labels[0]) == 2", PG))
            .isEqualTo("jsonb_array_length(CASE WHEN jsonb_typeof(tree->'labels') = 'array' THEN tree->'labels'->0 END) = 2");
    }

    /** An index read from JSON by a key index keeps the element JSON, so its keys are rewritten. */
    @Test
    void anIndexReadByAKeyIndexKeepsTheElementJSON() throws Exception {
        for (Dialect d : List.of(PG, MYSQL, SQLITE, DUCKDB, BQ, SPARK)) {
            assertThat(convert("tree.rows[tree[\"n\"]][\"a\"][\"b\"] == \"x\"", d))
                .isEqualTo(convert("tree.rows[tree.n].a.b == \"x\"", d));
        }
    }

    /** The public helpers keep the json flag they are given. */
    @Test
    void helpersKeepJSONNotJSONB() throws Exception {
        StringBuilder w = new StringBuilder();
        SqlWriter base = () -> w.append("doc");
        PG.writeJSONListElementNullTest(w, base, List.of("labels"), 0, false);
        assertThat(w.toString()).isEqualTo("json_typeof(doc->'labels'->0) = 'null'");
        w.setLength(0);
        PG.writeJSONListElementNullValueTest(w, base, List.of("labels"), 0, false);
        assertThat(w.toString()).isEqualTo("json_typeof(doc->'labels'->0) = 'null'");
        w.setLength(0);
        PG.writeJSONNullTest(w, base, new JSONPath().addKey("labels").addIndex(0), false);
        assertThat(w.toString()).isEqualTo("json_typeof(doc->'labels'->0) = 'null'");
        assertThat(convert("product.tree_json.labels[0] == \"x\"", PG))
            .isEqualTo("product.tree_json->'labels'->>0 = 'x'");
    }

    /** A computed key of membership is in parentheses under ->, which binds more tightly than ||. */
    @Test
    void aComputedKeyIsParenthesized() throws Exception {
        assertThat(convert("(name + \"x\") in page", PG))
            .isEqualTo("CASE WHEN jsonb_typeof(page) = 'object' THEN page->(name || 'x') IS NOT NULL END");
        assertThat(convert("name in page", PG))
            .isEqualTo("CASE WHEN jsonb_typeof(page) = 'object' THEN page->name IS NOT NULL END");
        assertThat(convert("\"k\" in page", PG))
            .isEqualTo("CASE WHEN jsonb_typeof(page) = 'object' THEN page->'k' IS NOT NULL END");
    }

    /** Any key that is not a literal, a parameter or a name is in parentheses under ->. */
    @Test
    void aKeyReadFromJSONIsParenthesized() throws Exception {
        assertThat(convert("tree.a in page", PG))
            .isEqualTo("CASE WHEN jsonb_typeof(page) = 'object' THEN page->(tree->>'a') IS NOT NULL END");
    }

    /** A JSON root with no key path as a computed index: checked or refused, never a bare NULL. */
    @Test
    void aJSONRootAsAnIndexIsNotABareNull() throws Exception {
        for (Dialect d : List.of(PG, MYSQL, SQLITE, DUCKDB, BQ, SPARK)) {
            for (String cel : List.of("tree.labels[product.tree_json] == \"x\"", "tree.labels[tree] == \"x\"")) {
                String sql;
                try {
                    sql = convert(cel, d);
                } catch (ConversionException e) {
                    assertThat(e).hasMessageContaining("Unsupported dialect feature");
                    continue;
                }
                assertThat(sql).doesNotContainPattern("(\\[|->>?|\\(|OFFSET\\()NULL\\b");
            }
        }
    }

    /** A column named key or value is read outside the subquery over json_each. */
    @Test
    void aColumnNamedKeyOrValueIsNotCaptured() throws Exception {
        assertThat(convert("key in page", SQLITE))
            .isEqualTo("CASE WHEN json_type(page) = 'object' THEN COALESCE(key IN (SELECT key FROM json_each(page)), FALSE) END");
        assertThat(convert("(key + \"x\") in page", SQLITE)).isEqualTo("CASE WHEN json_type(page) = 'object' "
            + "THEN COALESCE(key || 'x' IN (SELECT key FROM json_each(page)), FALSE) END");
        assertThat(convert("value in tree", SQLITE)).isEqualTo("CASE json_type(tree) WHEN 'array' THEN "
            + "COALESCE(value IN (SELECT value FROM json_each(tree)), FALSE) WHEN 'object' THEN "
            + "COALESCE(value IN (SELECT key FROM json_each(tree)), FALSE) END");
        assertThat(convert("value in tree", DUCKDB)).isEqualTo("CASE json_type(tree) WHEN 'ARRAY' THEN "
            + "COALESCE(value IN (SELECT json_extract_string(value, '$') FROM json_each(tree)), FALSE) WHEN 'OBJECT' THEN "
            + "COALESCE(list_contains(json_keys(tree), value), FALSE) END");
        assertThat(convert("value in labels_doc.labels", SQLITE)).isEqualTo(
            "COALESCE(value IN (SELECT value FROM json_each(json_extract(labels_doc, '$.labels'))), FALSE)");
        assertThat(convert("value in labels_doc.labels", DUCKDB)).isEqualTo(
            "COALESCE(value IN (SELECT json_extract_string(value, '$') FROM json_each(labels_doc->'labels')), FALSE)");
        assertThat(convert("\"k\" in page", SQLITE))
            .isEqualTo("CASE WHEN json_type(page) = 'object' THEN EXISTS (SELECT 1 FROM json_each(page) WHERE key = 'k') END");
    }

    /** A JSON value sought whose root names a column of json_each is read outside the subquery. */
    @Test
    void aJSONValueNamingAJsonEachColumnIsNotCaptured() throws Exception {
        assertThat(convert("rowid.k in labels_doc.labels", SQLITE)).contains(
            "COALESCE(json_extract(rowid, '$.k') IN (SELECT value FROM json_each(json_extract(labels_doc, '$.labels'))), FALSE)");
        assertThat(convert("page.title in labels_doc.labels", SQLITE)).contains(
            "EXISTS (SELECT 1 FROM json_each(json_extract(labels_doc, '$.labels')) WHERE value = json_extract(page, '$.title'))");
    }

    /**
     * Away from the top a value sought that is missing from JSON stays NULL (CEL fails); a NULL
     * column sought is FALSE; a JSON null in the list does not make the test NULL.
     */
    @Test
    void aMissingValueStaysNullAndANullColumnIsFalse() throws Exception {
        assertThat(convert("!(tree.k in tree.o)", PG)).contains("CASE WHEN tree->>'k' IS NOT NULL THEN CASE jsonb_typeof(tree->'o')");
        assertThat(convert("!(tree.k in tree.o)", SQLITE)).contains("CASE WHEN json_extract(tree, '$.k') IS NOT NULL THEN ");
        assertThat(convert("!(tree.k in tree.o)", BQ)).contains("CASE WHEN JSON_VALUE(tree, '$.k') IS NOT NULL THEN ");
        assertThat(convert("!(tree.k in tree.o)", SPARK)).contains("CASE WHEN get_json_object(tree, '$.k') IS NOT NULL THEN ");
        assertThat(convert("!(name in tree.o)", MYSQL)).isEqualTo("NOT (CASE JSON_TYPE(tree->'$.o') WHEN 'ARRAY' THEN "
            + "COALESCE(name MEMBER OF(tree->'$.o'), CASE WHEN tree->'$.o' IS NOT NULL THEN FALSE END) WHEN 'OBJECT' THEN "
            + "COALESCE(name MEMBER OF(JSON_KEYS(tree->'$.o')), FALSE) END)");
        assertThat(convert("!(name in tree.o)", SPARK)).contains("ELSE COALESCE(map_contains_key(from_json(tree, "
            + "'STRUCT<`o`: MAP<STRING, STRING>>').`o`, name), CASE WHEN from_json(tree, 'STRUCT<`o`: MAP<STRING, STRING>>').`o` "
            + "IS NOT NULL THEN FALSE END) END");
        assertThat(convert("!(name in tree.o)", PG)).startsWith("NOT (CASE jsonb_typeof(tree->'o')");
    }

    /** A loop element read as JSON for membership and also used as a scalar is refused. */
    @Test
    void aLoopElementUsedAsAScalarAndInMembershipIsRefused() {
        for (Dialect d : List.of(PG, MYSQL, SQLITE, DUCKDB, BQ)) {
            assertThatThrownBy(() -> convert("tree.rows.exists(r, r == \"x\" || \"q\" in r)", d))
                .isInstanceOf(ConversionException.class).hasMessageContaining("Unsupported dialect feature");
        }
    }

    /** A value sought that is read from JSON: the CASE follows the collection. */
    @Test
    void aSoughtValueReadFromJSONDispatchesOnTheCollection() throws Exception {
        assertThat(convert("tree.k in tree.o", PG)).isEqualTo("CASE jsonb_typeof(tree->'o') WHEN 'array' THEN "
            + "tree->>'k' = ANY(ARRAY(SELECT jsonb_array_elements_text(tree->'o'))) WHEN 'object' THEN "
            + "tree->'o'->(tree->>'k') IS NOT NULL END");
    }

    /** Membership in the element of a comprehension itself: the element is JSON. */
    @Test
    void membershipInALoopElement() throws Exception {
        String cel = "tree.rows.exists(r, \"q\" in r)";
        assertThat(convert(cel, PG)).isEqualTo("EXISTS (SELECT 1 FROM jsonb_array_elements(tree->'rows') AS r WHERE "
            + "CASE jsonb_typeof(r) WHEN 'array' THEN 'q' = ANY(ARRAY(SELECT jsonb_array_elements_text(r))) "
            + "WHEN 'object' THEN r->'q' IS NOT NULL END)");
        assertThat(convert(cel, SQLITE)).isEqualTo("EXISTS (SELECT 1 FROM json_each(json_extract(tree, '$.rows')) AS r "
            + "WHERE CASE r.type WHEN 'array' THEN EXISTS (SELECT 1 FROM json_each(r.value) WHERE value = 'q') "
            + "WHEN 'object' THEN EXISTS (SELECT 1 FROM json_each(r.value) WHERE key = 'q') END)");
        assertThatThrownBy(() -> convert(cel, SPARK)).isInstanceOf(ConversionException.class)
            .hasMessageContaining("Unsupported dialect feature");
    }

    /** has() through a computed index on a loop element keeps the element test. */
    @Test
    void computedIndexHasOnALoopElement() throws Exception {
        String cel = "tree.rows.exists(r, has(r.children[string_int_map.one].a.b))";
        assertThat(convert(cel, SQLITE)).contains("WHERE CASE WHEN r.type = 'object' THEN json_type(r.value, '$.children[' || ");
        assertThatThrownBy(() -> convert(cel, SPARK)).isInstanceOf(ConversionException.class)
            .hasMessageContaining("Unsupported dialect feature");
    }
}
