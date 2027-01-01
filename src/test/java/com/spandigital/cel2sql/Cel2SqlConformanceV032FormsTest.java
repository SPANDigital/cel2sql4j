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
 * Forms of the suite v0.32.0 rules that the suite's cases do not reach (SPEC.md, "JSON key
 * chains"; "Limits", "Depth and length", "Steps of a chain"): a constant string key read by index
 * on a JSON value is the field of that name, so every form of a chain gives the SQL of the field
 * chain, in every context, and every step counts toward the depth limit.
 */
class Cel2SqlConformanceV032FormsTest {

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
     * Each index form gives, on every dialect, exactly what its field form gives: in the null
     * test of != and of a negated ==, the numeric cast, has(), size(), in, a comprehension range, a
     * list index and a string function; on a dyn variable, a jsonb column and a json column, whose
     * PostgreSQL functions are json_* (json_typeof, json_array_length, json_array_elements_text).
     */
    @Test
    void indexFormsGiveTheFieldChainSQL() throws Exception {
        String[][] pairs = {
            {"tree[\"a\"][\"b\"] != \"x\"", "tree.a.b != \"x\""},
            {"!(tree.a[\"b\"] == \"x\")", "!(tree.a.b == \"x\")"},
            {"tree[\"a\"].n > 4", "tree.a.n > 4"},
            {"has(tree[\"a\"].b)", "has(tree.a.b)"},
            {"size(tree[\"a\"][\"labels\"]) == 0", "size(tree.a.labels) == 0"},
            {"\"q\" in tree[\"a\"][\"labels\"]", "\"q\" in tree.a.labels"},
            {"tree[\"a\"][\"labels\"].all(l, l != \"q\")", "tree.a.labels.all(l, l != \"q\")"},
            {"tree[\"a\"][\"labels\"][0] == \"p\"", "tree.a.labels[0] == \"p\""},
            {"tree[\"a\"][\"b\"].startsWith(\"x\")", "tree.a.b.startsWith(\"x\")"},
            {"t[\"a\"][\"b\"] != \"x\"", "t.a.b != \"x\""},
            {"product.metadata[\"specs\"][\"n\"] > 1", "product.metadata.specs.n > 1"},
            {"product.metadata[\"brand\"] != \"Acme\"", "product.metadata.brand != \"Acme\""},
            {"has(product.metadata[\"specs\"].color)", "has(product.metadata.specs.color)"},
            {"product.attributes[\"a\"][\"b\"] != \"x\"", "product.attributes.a.b != \"x\""},
            {"has(product.attributes[\"a\"].b)", "has(product.attributes.a.b)"},
            {"size(product.attributes.a[\"labels\"]) == 1", "size(product.attributes.a.labels) == 1"},
            {"\"q\" in product.attributes[\"a\"].labels", "\"q\" in product.attributes.a.labels"},
            {"product.attributes[\"a\"][\"labels\"].exists(x, x == \"q\")",
                "product.attributes.a.labels.exists(x, x == \"q\")"},
        };
        for (Dialect d : DIALECTS) {
            for (String[] pair : pairs) {
                assertThat(convert(pair[0], d)).as(d.name() + ": " + pair[0]).isEqualTo(convert(pair[1], d));
            }
        }
        assertThat(convert("product.attributes[\"a\"][\"b\"] != \"x\"", DIALECTS.get(0)))
            .startsWith("CASE WHEN json_typeof(product.attributes->'a'->'b') = 'null'");
    }

    /**
     * has() of a key of a dyn JSON variable tests the key's presence, as on a jsonb column, so a
     * key holding JSON null is present; before, it wrote tree.a IS NOT NULL.
     */
    @Test
    void hasOnJSONVariableTestsPresence() throws Exception {
        assertThat(convert("has(tree.a)", DIALECTS.get(0))).isEqualTo("tree->'a' IS NOT NULL");
        assertThat(convert("has(tree.a.b)", DIALECTS.get(0))).isEqualTo("jsonb_extract_path(tree, 'a', 'b') IS NOT NULL");
        assertThat(convert("has(tree.a.b)", DIALECTS.get(1))).isEqualTo("JSON_CONTAINS_PATH(tree, 'one', '$.a.b')");
        assertThat(convert("has(tree.a.b)", DIALECTS.get(2))).isEqualTo("json_type(tree, '$.a.b') IS NOT NULL");
    }

    /**
     * A key after a list index continues the one path (suite v0.33.0, "A chain after a list
     * index"); an iteration variable that shadows a JSON variable is not a JSON value.
     */
    @Test
    void keysOutsideJSONValuesKeepTheirForm() throws Exception {
        assertThat(convert("t.rows[0][\"a\"][\"b\"] == \"x\"", DIALECTS.get(0)))
            .isEqualTo("t->'rows'->0->'a'->>'b' = 'x'");
        assertThat(convert("[1].exists(tree, tree == 1) && tree[\"a\"] == \"x\"", DIALECTS.get(0)))
            .isEqualTo("EXISTS (SELECT 1 FROM UNNEST(ARRAY[1]) AS tree WHERE (tree)::numeric = 1) AND tree->>'a' = 'x'");
    }

    /**
     * A chain of 200 or 10,000 keys, by field, by index or mixed, under has() too, fails with the
     * depth limit on every dialect, and fast: the chain is not walked past the limit.
     */
    @Test
    void longChainsFailFastWithTheDepthLimit() throws Exception {
        for (int keys : new int[] {200, 10_000}) {
            for (String root : List.of("tree", "product.metadata")) {
                StringBuilder field = new StringBuilder(root);
                StringBuilder index = new StringBuilder(root);
                StringBuilder mixed = new StringBuilder(root);
                for (int i = 0; i < keys; i++) {
                    field.append(".a");
                    index.append("[\"a\"]");
                    mixed.append(i % 2 == 0 ? "[\"a\"]" : ".a");
                }
                for (String cel : List.of(field + " == \"x\"", index + " == \"x\"", mixed + " == \"x\"",
                        "has(" + mixed + ".a)")) {
                    CelAbstractSyntaxTree ast = keys > 1_000 ? parseDeep(cel) : COMPILER.compile(cel).getAst();
                    for (Dialect d : DIALECTS) {
                        long start = System.nanoTime();
                        assertThatThrownBy(() -> Cel2Sql.convert(ast, options(d)))
                            .as(d.name() + ": " + keys + " keys")
                            .isInstanceOf(ConversionException.class)
                            .satisfies(e -> assertThat(((ConversionException) e).getInternalDetails())
                                .contains("maximum recursion depth"));
                        assertThat((System.nanoTime() - start) / 1_000_000).as("milliseconds").isLessThan(2_000);
                    }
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

    /** 98 keys by index convert, as 98 fields do, and give the same SQL; 99 fail. */
    @Test
    void depthLimitCountsEveryStep() throws Exception {
        StringBuilder field = new StringBuilder("tree");
        StringBuilder index = new StringBuilder("tree");
        for (int i = 0; i < 98; i++) {
            field.append(".a");
            index.append("[\"a\"]");
        }
        for (Dialect d : DIALECTS) {
            assertThat(convert(index + " == \"x\"", d)).isEqualTo(convert(field + " == \"x\"", d))
                .doesNotStartWith("error");
            assertThat(convert(index + "[\"a\"] == \"x\"", d)).contains("maximum recursion depth");
        }
    }

    /** A key that is not a plain name fails at any step of a chain, on every dialect. */
    @Test
    void nonPlainKeysFail() {
        for (Dialect d : DIALECTS) {
            for (String cel : List.of("tree.a[\"b c\"] == \"x\"", "tree[\"a\"][\"1a\"].c == \"x\"",
                    "product.metadata.specs[\"\"] == \"x\"")) {
                assertThatThrownBy(() -> Cel2Sql.convert(COMPILER.compile(cel).getAst(), options(d)))
                    .as(d.name() + ": " + cel)
                    .isInstanceOf(ConversionException.class)
                    .hasMessageContaining("Invalid field name");
            }
        }
    }
}
