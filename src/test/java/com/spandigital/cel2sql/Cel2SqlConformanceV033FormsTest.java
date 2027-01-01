package com.spandigital.cel2sql;

import com.spandigital.cel2sql.dialect.Dialect;
import com.spandigital.cel2sql.dialect.bigquery.BigQueryDialect;
import com.spandigital.cel2sql.dialect.duckdb.DuckDbDialect;
import com.spandigital.cel2sql.dialect.mysql.MySqlDialect;
import com.spandigital.cel2sql.dialect.opensearch.OpenSearchDialect;
import com.spandigital.cel2sql.dialect.postgres.PostgresDialect;
import com.spandigital.cel2sql.dialect.spark.SparkDialect;
import com.spandigital.cel2sql.dialect.sqlite.SqliteDialect;
import com.spandigital.cel2sql.error.ConversionException;
import com.spandigital.cel2sql.schema.FieldSchema;
import com.spandigital.cel2sql.schema.Schema;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import dev.cel.common.CelAbstractSyntaxTree;
import dev.cel.common.CelOptions;
import dev.cel.common.types.CelType;
import dev.cel.common.types.CelTypeProvider;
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
 * Forms of the suite v0.33.0 rules that the suite's cases do not reach (SPEC.md, "JSON key
 * chains": "Chains on loop elements", "A chain after a list index", "has() where CEL fails";
 * "Limits", "Steps of a chain"): the element of a comprehension over a JSON list is a JSON value,
 * a literal list index is a step of the one path, and has() away from the top is NULL where its
 * parent is not an object.
 */
class Cel2SqlConformanceV033FormsTest {

    private static final List<Dialect> DIALECTS = List.of(new PostgresDialect(), new MySqlDialect(),
        new SqliteDialect(), new DuckDbDialect(), new BigQueryDialect(), new SparkDialect(),
        new OpenSearchDialect());

    private static final Map<String, Schema> SCHEMAS = Map.of("product", new Schema(List.of(
        new FieldSchema("metadata", "jsonb", false, 0, null, true, true, null),
        new FieldSchema("attributes", "json", false, 0, null, true, false, null))));

    private static final CelCompiler COMPILER = compiler();

    private static CelCompiler compiler() {
        Map<String, CelType> fields = new LinkedHashMap<>();
        fields.put("metadata", SimpleType.DYN);
        fields.put("attributes", SimpleType.DYN);
        StructType product = StructType.create("product", ImmutableSet.copyOf(fields.keySet()),
            f -> Optional.ofNullable(fields.get(f)));
        return CelCompilerFactory.standardCelCompilerBuilder()
            .setOptions(CelOptions.current().maxParseRecursionDepth(20_000).maxExpressionCodePointSize(200_000).build())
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
            .addVar("t", MapType.create(SimpleType.STRING, SimpleType.DYN))
            .build();
    }

    private static ConvertOptions options(Dialect dialect) {
        return ConvertOptions.defaults().withDialect(dialect).withSchemas(SCHEMAS).withJsonVariables("tree", "t");
    }

    private static String convert(CelAbstractSyntaxTree ast, Dialect dialect) {
        try {
            return Cel2Sql.convert(ast, options(dialect));
        } catch (ConversionException e) {
            return "error: " + e.getMessage() + ": " + e.getInternalDetails();
        }
    }

    private static String convert(String cel, Dialect dialect) throws Exception {
        return convert(COMPILER.compile(cel).getAst(), dialect);
    }

    /**
     * On a loop element each index form gives, on every dialect, exactly what its field form gives,
     * under every macro, in nested comprehensions and over a list reached by index.
     */
    @Test
    void loopElementIndexFormsGiveTheFieldChainSQL() throws Exception {
        String[][] pairs = {
            {"tree.rows.exists(r, r[\"a\"][\"b\"] == \"x\")", "tree.rows.exists(r, r.a.b == \"x\")"},
            {"tree[\"rows\"].all(r, r[\"a\"].b != \"x\")", "tree.rows.all(r, r.a.b != \"x\")"},
            {"tree.rows.exists_one(r, r[\"n\"] > 1)", "tree.rows.exists_one(r, r.n > 1)"},
            {"size(tree.rows.filter(r, r[\"n\"] > 1)) == 1", "size(tree.rows.filter(r, r.n > 1)) == 1"},
            {"tree.rows.exists(r, !has(r[\"a\"].b))", "tree.rows.exists(r, !has(r.a.b))"},
            {"tree.rows.exists(r, r[\"labels\"].exists(l, l[\"k\"] == \"x\"))",
                "tree.rows.exists(r, r.labels.exists(l, l.k == \"x\"))"},
            {"product.metadata[\"variants\"].exists(v, v[\"color\"] == \"red\")",
                "product.metadata.variants.exists(v, v.color == \"red\")"},
            {"product.attributes.variants.exists(v, size(v[\"tags\"]) > 0)",
                "product.attributes.variants.exists(v, size(v.tags) > 0)"},
            {"t.rows.exists(r, \"q\" in r[\"a\"][\"labels\"])", "t.rows.exists(r, \"q\" in r.a.labels)"},
        };
        for (Dialect d : DIALECTS) {
            for (String[] pair : pairs) {
                assertThat(convert(pair[0], d)).as(d.name() + ": " + pair[0]).isEqualTo(convert(pair[1], d));
            }
        }
        assertThat(convert(pairs[0][0], DIALECTS.get(0)))
            .isEqualTo("EXISTS (SELECT 1 FROM jsonb_array_elements(tree->'rows') AS r WHERE r->'a'->>'b' = 'x')");
        assertThat(convert("product.attributes.variants.exists(v, v[\"color\"] == \"red\")", DIALECTS.get(0)))
            .isEqualTo("EXISTS (SELECT 1 FROM json_array_elements(product.attributes->'variants') AS v "
                + "WHERE v->>'color' = 'red')");
    }

    /** An element of a list of strings is text, even with the name of a JSON variable. */
    @Test
    void stringElementsAreNotJSON() throws Exception {
        assertThat(convert("tree[\"a\"][\"labels\"].exists(tree, tree == \"p\")", DIALECTS.get(0)))
            .isEqualTo("EXISTS (SELECT 1 FROM jsonb_array_elements_text(tree->'a'->'labels') AS tree(tree) "
                + "WHERE tree = 'p')");
    }

    /**
     * A key after a literal list index continues the path, by index or by field, after a second
     * index and on a json column; a list index that ends the path keeps its text form.
     */
    @Test
    void chainsAfterAListIndexAreOnePath() throws Exception {
        for (Dialect d : DIALECTS) {
            assertThat(convert("tree[\"rows\"][0][\"a\"][\"b\"] == \"r\"", d)).as(d.name().toString())
                .isEqualTo(convert("tree.rows[0].a.b == \"r\"", d));
        }
        assertThat(convert("tree.rows[0][1].a == \"x\"", DIALECTS.get(0))).isEqualTo("CASE WHEN jsonb_typeof(tree->'rows') = 'array' THEN tree->'rows'->0->1->>'a' END = 'x'");
        assertThat(convert("tree.rows[0][1].a == \"x\"", DIALECTS.get(1))).isEqualTo("CASE WHEN JSON_TYPE(tree->'$.rows') = 'ARRAY' AND JSON_TYPE(tree->'$.rows[0]') = 'ARRAY' "
                + "THEN tree->>'$.rows[0][1].a' END = 'x'");
        assertThat(convert("tree.rows[1].a.labels[0] == \"x\"", DIALECTS.get(0)))
            .isEqualTo("CASE WHEN jsonb_typeof(tree->'rows'->1->'a'->'labels') = 'array' THEN tree->'rows'->1->'a'->'labels'->>0 END = 'x'");
        assertThat(convert("product.attributes.rows[0].a.b == \"x\"", DIALECTS.get(0)))
            .isEqualTo("product.attributes->'rows'->0->'a'->>'b' = 'x'");
        assertThat(convert("tree.rows[0] == \"x\"", DIALECTS.get(0))).isEqualTo("CASE WHEN jsonb_typeof(tree->'rows') = 'array' THEN tree->'rows'->>0 END = 'x'");
        assertThat(convert("tree.rows[0].a.b == \"x\"", DIALECTS.get(6))).contains("Unsupported dialect feature");
    }

    /**
     * has() is guarded wherever it is not at the top, not only under NOT: as an operand of OR under
     * NOT, compared with false, in all(); at the top of an OR it is not. A json column takes
     * json_typeof.
     */
    @Test
    void hasIsGuardedAwayFromTheTop() throws Exception {
        Dialect pg = DIALECTS.get(0);
        assertThat(convert("has(tree.a.b) || has(tree.a.c)", pg))
            .isEqualTo("jsonb_extract_path(tree, 'a', 'b') IS NOT NULL OR jsonb_extract_path(tree, 'a', 'c') IS NOT NULL");
        assertThat(convert("has(tree.a.b) == false", pg)).isEqualTo(
            "CASE WHEN jsonb_typeof(tree->'a') = 'object' THEN jsonb_extract_path(tree, 'a', 'b') IS NOT NULL END IS FALSE");
        assertThat(convert("!has(product.attributes.a.b)", pg)).isEqualTo(
            "NOT (CASE WHEN json_typeof(product.attributes->'a') = 'object' THEN product.attributes->'a'->'b' IS NOT NULL END)");
        assertThat(convert("!has(product.attributes.a)", pg)).isEqualTo(
            "NOT (CASE WHEN json_typeof(product.attributes) = 'object' THEN product.attributes->'a' IS NOT NULL END)");
        assertThat(convert("!has(tree.a.b)", DIALECTS.get(5)))
            .isEqualTo("NOT map_contains_key(from_json(tree, 'STRUCT<`a`: MAP<STRING, STRING>>').`a`, 'b')");
    }

    /**
     * has() after a list index: PostgreSQL's chain of -> on jsonb too, MySQL's list tests at the top
     * and joined to the guard, Spark's element read by itself; Spark has no form for a key of the
     * element itself.
     */
    @Test
    void hasAfterAListIndex() throws Exception {
        assertThat(convert("has(tree.rows[0].a.labels[1].k)", DIALECTS.get(0)))
            .isEqualTo("tree->'rows'->0->'a'->'labels'->1->'k' IS NOT NULL");
        assertThat(convert("!has(tree.rows[0].a.b)", DIALECTS.get(1))).isEqualTo(
            "NOT (CASE WHEN JSON_TYPE(tree->'$.rows') = 'ARRAY' AND JSON_TYPE(tree->'$.rows[0].a') = 'OBJECT' "
                + "THEN JSON_CONTAINS_PATH(tree, 'one', '$.rows[0].a.b') END)");
        assertThat(convert("has(tree.rows[0].a.c.d)", DIALECTS.get(5))).isEqualTo(
            "CASE WHEN get_json_object(tree, '$.rows[0].a.c') IS NOT NULL THEN map_contains_key(from_json("
                + "get_json_object(tree, '$.rows[0]'), 'STRUCT<`a`: STRUCT<`c`: MAP<STRING, STRING>>>').`a`.`c`, 'd') END");
        assertThat(convert("has(tree.rows[0].b)", DIALECTS.get(5))).contains("Unsupported dialect feature");
        assertThat(convert("has(tree.a)", DIALECTS.get(0))).isEqualTo("tree->'a' IS NOT NULL");
    }

    /** A list index is a step: chains of 200 and 10,000 of them fail fast with the depth limit. */
    @Test
    void longIndexChainsFailFastWithTheDepthLimit() throws Exception {
        for (int steps : new int[] {200, 10_000}) {
            String chain = "tree" + "[0]".repeat(steps);
            for (String cel : List.of(chain + " == \"x\"", "!has(" + chain + ".a)", chain + ".a == \"x\"")) {
                CelAbstractSyntaxTree ast = steps > 1_000 ? parseDeep(cel) : COMPILER.compile(cel).getAst();
                for (Dialect d : DIALECTS) {
                    long start = System.nanoTime();
                    assertThatThrownBy(() -> Cel2Sql.convert(ast, options(d)))
                        .as(d.name() + ": " + steps + " steps")
                        .isInstanceOf(ConversionException.class)
                        .satisfies(e -> assertThat(((ConversionException) e).getInternalDetails())
                            .contains("maximum recursion depth"));
                    assertThat((System.nanoTime() - start) / 1_000_000).as("milliseconds").isLessThan(2_000);
                }
            }
        }
    }

    /**
     * The parsed AST of {@code cel}, parsed on a thread with a large stack: cel-java's parser
     * recurses once per step, and its checker is quadratic in a chain of fields, so a chain of
     * 10,000 keys is converted unchecked, as the library accepts.
     */
    private static CelAbstractSyntaxTree parseDeep(String cel) throws Exception {
        CelAbstractSyntaxTree[] ast = new CelAbstractSyntaxTree[1];
        Exception[] failure = new Exception[1];
        Thread parser = new Thread(null, () -> {
            try {
                ast[0] = COMPILER.parse(cel).getAst();
            } catch (Exception e) {
                failure[0] = e;
            }
        }, "parse-deep", 1L << 28);
        parser.start();
        parser.join();
        if (failure[0] != null) {
            throw failure[0];
        }
        return ast[0];
    }

}
