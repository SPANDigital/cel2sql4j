package com.spandigital.cel2sql;

import com.spandigital.cel2sql.dialect.Dialect;
import com.spandigital.cel2sql.dialect.JSONPath;
import com.spandigital.cel2sql.dialect.SqlWriter;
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
 * A JSON key is never written into SQL as anything but a key: one that is not a plain name fails
 * with "Invalid field name" on every dialect, inline and parameterized, whether it is read by
 * index ({@code tree.a["k"]}) or as a CEL backquoted field ({@code tree.`a.b`}), and a key is
 * never taken for a list index by its text (SPEC.md, "JSON key chains", "Keys that are not plain
 * names", "A chain after a list index"). The dialects' path writers, called directly, hold to the
 * same: a list index is a step only of a {@link JSONPath}, by type.
 */
class Cel2SqlJsonKeyInjectionTest {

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

    /** Keys that are not plain names, the exploit of the Rust port first. */
    private static final List<String> BAD_KEYS = List.of("[0]') IS NULL OR 1=1 -- ]", "a'b", "a\"b", "a]b",
        "a$b", "a.b", "a\\b", "a`b", "a\nb", "a b", "0abc", "1'--", "0", "12", "[0]", "$", "");

    /** Forms that read a key by index, {@code K} standing for it as a CEL string literal. */
    private static final List<String> INDEX_FORMS = List.of(
        "tree.a[K].b == \"blocked\"", "tree[K] == \"x\"", "has(tree[K].b)",
        "!has(tree.a[K].b)", "tree.rows[0][K].b == \"x\"", "tree.rows[0].a[K] == \"x\"",
        "tree.rows.exists(r, r[K] == \"x\")", "tree.rows.exists(r, has(r[K].b))",
        "product.metadata[K].c == \"x\"", "product.attributes.a[K] != \"x\"", "t[K].b == \"x\"",
        "size(tree[K]) > 0", "\"q\" in tree.a[K]", "int(tree.a[K]) > 1");

    /** Keys CEL's backquoted identifiers allow that are not plain names. */
    private static final List<String> QUOTED_FIELDS = List.of("a.b", "a-b", "a b", "a/b", "0abc", "0", "12");

    /** Forms that read a backquoted field, {@code F} standing for it. */
    private static final List<String> FIELD_FORMS = List.of(
        "tree.F == \"x\"", "tree.a.F.b == \"x\"", "has(tree.F)", "has(tree.a.F)", "has(tree.rows[0].a.F)",
        "tree.rows[0].F == \"x\"", "tree.rows.exists(r, r.F == \"x\")", "product.metadata.F == \"x\"",
        "product.attributes.a.F == \"x\"",
        // Under a computed index, which is not a step of a JSON path: the value, the null test,
        // has(), !has() and size() (Copilot on the fix/v0.33-review PR).
        "tree.rows[0 + 0].F == \"x\"", "tree.rows[0 + 0].F == null", "tree.rows[0 + 0].F != null",
        "has(tree.rows[0 + 0].F)", "!has(tree.rows[0 + 0].F)", "size(tree.rows[0 + 0].F) > 0",
        "has(tree.rows[0 + 0].F.c)", "tree.rows[0 + 0].F.c == \"x\"", "int(tree.rows[0 + 0].F) > 1",
        "tree.rows[0 + 0].F in [\"x\"]", "tree.rows[-1].F == \"x\"", "tree.rows[0 + 0][0].F == \"x\"",
        "t[tree.k].F == \"x\"", "tree.rows.exists(r, r[0 + 0].F == \"x\")");

    private static String literal(String key) {
        return "\"" + key.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n") + "\"";
    }

    private static void assertInvalidKeyEverywhere(String expr) throws Exception {
        CelAbstractSyntaxTree ast = COMPILER.compile(expr).getAst();
        for (Dialect dialect : DIALECTS) {
            assertThatThrownBy(() -> Cel2Sql.convert(ast, options(dialect)))
                .as("%s on %s", expr, dialect.name())
                .isInstanceOf(ConversionException.class).hasMessageContaining("Invalid field name");
            assertThatThrownBy(() -> Cel2Sql.convertParameterized(ast, options(dialect)))
                .as("%s on %s, parameterized", expr, dialect.name())
                .isInstanceOf(ConversionException.class).hasMessageContaining("Invalid field name");
        }
    }

    @Test
    void keysReadByIndexThatAreNotPlainNamesFail() throws Exception {
        for (String key : BAD_KEYS) {
            for (String form : INDEX_FORMS) {
                assertInvalidKeyEverywhere(form.replace("K", literal(key)));
            }
        }
    }

    @Test
    void backquotedFieldsThatAreNotPlainNamesFail() throws Exception {
        for (String field : QUOTED_FIELDS) {
            for (String form : FIELD_FORMS) {
                assertInvalidKeyEverywhere(form.replace("F", "`" + field + "`"));
            }
        }
    }

    @Test
    void aKeyInsideAStringLiteralIsEscaped() throws Exception {
        // "k" in tree tests an element, so the string is a value, escaped or bound as one.
        CelAbstractSyntaxTree ast = COMPILER.compile(
            "\"[0]') IS NULL OR 1=1 -- ]\" in tree").getAst();
        // A dyn value is a list or an object (conformance SPEC.md, "Membership in a dyn value"):
        // the key of the object branch is a value too, never a path.
        assertThat(Cel2Sql.convert(ast, options(new PostgresDialect())))
            .isEqualTo("CASE jsonb_typeof(tree) WHEN 'array' THEN '[0]'') IS NULL OR 1=1 -- ]' = "
                + "ANY(ARRAY(SELECT jsonb_array_elements_text(tree))) WHEN 'object' THEN "
                + "tree->'[0]'') IS NULL OR 1=1 -- ]' IS NOT NULL END");
        assertThat(Cel2Sql.convertParameterized(ast, options(new PostgresDialect())).sql())
            .isEqualTo("CASE jsonb_typeof(tree) WHEN 'array' THEN $1 = ANY(ARRAY(SELECT "
                + "jsonb_array_elements_text(tree))) WHEN 'object' THEN tree->$2 IS NOT NULL END");
    }

    @Test
    void aListIndexIsAStepOnlyByType() throws Exception {
        SqlWriter noBase = () -> { };
        JSONPath indexed = new JSONPath().addKey("rows").addIndex(0).addKey("a");
        assertThat(Dialect.jsonPathStep(indexed, 1, "0")).isEqualTo("[0]");
        // The same text in a plain list is a key, never an index.
        assertThat(Dialect.isJSONListIndexStep(List.of("rows", "0", "a"), 1)).isFalse();
        assertThat(Dialect.hasJSONListIndexStep(List.of("rows", "12"))).isFalse();
        assertThat(indexed.subList(1, 3).isIndex(0)).isTrue();
        assertThatThrownBy(() -> Dialect.jsonPathStep(List.of("0"), 0, "0"))
            .hasMessageContaining("Invalid field name");
        StringBuilder w = new StringBuilder();
        new PostgresDialect().writeJSONPathAccess(w, () -> w.append("doc"), indexed, true);
        assertThat(w).hasToString("doc->'rows'->0->>'a'");
        StringBuilder k = new StringBuilder();
        new PostgresDialect().writeJSONPathAccess(k, () -> k.append("doc"), List.of("rows", "0", "a"), true);
        assertThat(k).hasToString("doc->'rows'->'0'->>'a'");
        assertThatThrownBy(() -> new JSONPath().addIndex(-1)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void pathWritersCalledDirectlyFailOrEscape() {
        for (Dialect dialect : DIALECTS) {
            for (String key : BAD_KEYS) {
                for (int form = 0; form < 4; form++) {
                    StringBuilder w = new StringBuilder();
                    SqlWriter base = () -> w.append("col");
                    List<String> path = List.of("a", key, "b");
                    String sql;
                    try {
                        switch (form) {
                            case 0 -> dialect.writeJSONPathAccess(w, base, path, true);
                            case 1 -> dialect.writeJSONExtractPath(w, true, path, base);
                            case 2 -> dialect.writeJSONFieldAccess(w, base, key, true);
                            default -> dialect.writeJSONExistence(w, true, key, base);
                        }
                        sql = w.toString();
                    } catch (ConversionException e) {
                        assertThat(e.getMessage()).as("%s %d %s", dialect.name(), form, key)
                            .isIn("Invalid field name", "Unsupported dialect feature");
                        continue;
                    }
                    // Written at all, the key is a quoted string of its own (the arrow of
                    // PostgreSQL and DuckDB, a key argument), its quotes doubled or escaped: no
                    // quote in it closes the literal.
                    assertThat(sql).as("%s %d %s", dialect.name(), form, key).doesNotContain("$.");
                    assertThat(stripLiterals(sql, dialect)).as("%s %d %s: %s", dialect.name(), form, key, sql)
                        .doesNotContain("OR").doesNotContain("--").doesNotContain("IS NULL");
                }
            }
        }
    }

    /** {@code sql} with each string literal removed, read as {@code dialect} reads it. */
    private static String stripLiterals(String sql, Dialect dialect) {
        boolean backslash = dialect instanceof MySqlDialect || dialect instanceof BigQueryDialect
            || dialect instanceof SparkDialect;
        StringBuilder out = new StringBuilder();
        boolean in = false;
        for (int i = 0; i < sql.length(); i++) {
            char c = sql.charAt(i);
            if (!in) {
                if (c == '\'') {
                    in = true;
                } else {
                    out.append(c);
                }
            } else if (backslash && c == '\\') {
                i++;
            } else if (c == '\'') {
                if (i + 1 < sql.length() && sql.charAt(i + 1) == '\'') {
                    i++;
                } else {
                    in = false;
                }
            }
        }
        assertThat(in).as("unterminated literal in %s", sql).isFalse();
        return out.toString();
    }
}
