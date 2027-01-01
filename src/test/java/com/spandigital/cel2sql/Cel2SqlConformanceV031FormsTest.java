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
import dev.cel.common.types.ListType;
import dev.cel.common.types.MapType;
import dev.cel.common.types.SimpleType;
import dev.cel.compiler.CelCompiler;
import dev.cel.compiler.CelCompilerFactory;
import dev.cel.parser.CelStandardMacro;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Forms of the suite v0.31.0 rules that the suite's cases do not reach: a JSON key meets no
 * reserved word and no column limit on the six SQL dialects, wherever it is read (SPEC.md,
 * "Reserved words", "JSON keys"), and a column name meets its dialect's limit, none on Spark
 * ("Limits", "Column names").
 */
class Cel2SqlConformanceV031FormsTest {

    private static final List<Dialect> SQL_DIALECTS = List.of(new PostgresDialect(), new MySqlDialect(),
        new SqliteDialect(), new DuckDbDialect(), new BigQueryDialect(), new SparkDialect());
    private static final Dialect OPENSEARCH = new OpenSearchDialect();

    private static final CelCompiler COMPILER = CelCompilerFactory.standardCelCompilerBuilder()
        .setStandardMacros(CelStandardMacro.STANDARD_MACROS)
        .addVar("doc", MapType.create(SimpleType.STRING, SimpleType.DYN))
        .addVar("docs", ListType.create(MapType.create(SimpleType.STRING, SimpleType.DYN)))
        .addVar("c".repeat(1000), SimpleType.INT)
        .build();

    private static String convert(String cel, Dialect dialect) throws Exception {
        return Cel2Sql.convert(COMPILER.compile(cel).getAst(),
            ConvertOptions.defaults().withDialect(dialect).withJsonVariables("doc"));
    }

    /** A reserved word as a key by index, under has(), as a list index path and a concat operand. */
    @Test
    void reservedKeysConvertOnSqlDialects() throws Exception {
        String[] exprs = {
            "doc[\"select\"] == \"yes\"",
            "doc[\"select\"] + \"x\" == \"yesx\"",
            "doc.order[0] == \"x\"",
            "has(doc.update)",
            "doc[\"table\"] == \"yes\"",
        };
        for (Dialect d : SQL_DIALECTS) {
            for (String e : exprs) {
                assertThat(convert(e, d)).as(d.getClass().getSimpleName() + ": " + e).isNotEmpty();
            }
        }
    }

    /**
     * Keys read by index, by field or both, are one JSON path, the same SQL as the field form
     * doc.from.where: every step but the last stays JSON. Before, doc["from"]["where"] read the
     * first step as text and wrote a raw {@code ->} after it (doc->>'from'->'where' on
     * PostgreSQL, which has no {@code ->} of text, and json_extract(doc, '$.from')->'where' on
     * SQLite), as doc["a"]["b"] did for any keys.
     */
    @Test
    void keyIndexesAreOneJSONPath() throws Exception {
        java.util.Map<Dialect, String> want = new java.util.LinkedHashMap<>();
        want.put(SQL_DIALECTS.get(0), "doc->'from'->>'where' = 'x'");
        want.put(SQL_DIALECTS.get(1), "doc->>'$.from.where' = 'x'");
        want.put(SQL_DIALECTS.get(2), "json_extract(doc, '$.from.where') = 'x'");
        want.put(SQL_DIALECTS.get(3), "(doc->'from'->>'where') = 'x'");
        want.put(SQL_DIALECTS.get(4), "JSON_VALUE(JSON_QUERY(doc, '$.from'), '$.where') = 'x'");
        want.put(SQL_DIALECTS.get(5), "get_json_object(doc, '$.from.where') = 'x'");
        String[] forms = {
            "doc[\"from\"][\"where\"] == \"x\"",
            "doc.from[\"where\"] == \"x\"",
            "doc[\"from\"].where == \"x\"",
            "doc.from.where == \"x\"",
        };
        for (var entry : want.entrySet()) {
            for (String form : forms) {
                assertThat(convert(form, entry.getKey())).as(entry.getKey().getClass().getSimpleName() + ": " + form)
                    .isEqualTo(entry.getValue());
            }
        }
        // OpenSearch writes the keys bare, doc.from.where, and from is on its list.
        for (String form : forms) {
            assertThatThrownBy(() -> convert(form, OPENSEARCH)).as(form)
                .isInstanceOf(ConversionException.class).hasMessageContaining("Invalid field name");
        }
        assertThat(convert("doc[\"a\"][\"b\"] == \"x\"", OPENSEARCH)).isEqualTo("doc.a.b = 'x'");
        assertThat(convert("doc[\"a\"][\"b\"] == \"x\"", SQL_DIALECTS.get(0))).isEqualTo("doc->'a'->>'b' = 'x'");
        // Inside, as the field form: a JSON-null guard, a number, a list index, a comprehension range.
        Dialect pg = SQL_DIALECTS.get(0);
        assertThat(convert("doc[\"a\"][\"b\"] != \"x\"", pg)).isEqualTo(convert("doc.a.b != \"x\"", pg))
            .isEqualTo("CASE WHEN jsonb_typeof(doc->'a'->'b') = 'null' THEN TRUE ELSE doc->'a'->>'b' != 'x' END");
        assertThat(convert("doc[\"a\"][\"n\"] > 1", pg)).isEqualTo("(doc->'a'->>'n')::numeric > 1");
        assertThat(convert("doc[\"a\"][\"labels\"][0] == \"x\"", pg)).isEqualTo("CASE WHEN jsonb_typeof(doc->'a'->'labels') = 'array' THEN doc->'a'->'labels'->>0 END = 'x'");
        assertThat(convert("doc[\"a\"][\"l\"].exists(v, v == \"x\")", pg))
            .isEqualTo("EXISTS (SELECT 1 FROM jsonb_array_elements_text(doc->'a'->'l') AS v WHERE v = 'x')");
    }

    /** A key past the column limit is not a column: it converts on PostgreSQL, whose limit is 63. */
    @Test
    void longKeyMeetsNoColumnLimit() throws Exception {
        String key = "k".repeat(100);
        assertThat(convert("doc." + key + " == \"x\"", new PostgresDialect())).contains(key);
        assertThat(convert("doc[\"" + key + "\"] == \"x\"", new PostgresDialect())).contains(key);
    }

    /** A key that is not a plain name is still refused, as before: the suite does not yet say. */
    @Test
    void keyThatIsNotAPlainNameIsRefused() {
        for (Dialect d : SQL_DIALECTS) {
            assertThatThrownBy(() -> convert("doc[\"a'b\"] == \"x\"", d))
                .isInstanceOf(ConversionException.class).hasMessageContaining("Invalid field name");
        }
    }

    /** OpenSearch writes a key bare, so a key on its list fails there, by field and by index. */
    @Test
    void openSearchRefusesReservedKeys() {
        assertThatThrownBy(() -> convert("doc.score == \"high\"", OPENSEARCH))
            .isInstanceOf(ConversionException.class).hasMessageContaining("Invalid field name");
        assertThatThrownBy(() -> convert("doc[\"select\"] == \"yes\"", OPENSEARCH))
            .isInstanceOf(ConversionException.class).hasMessageContaining("Invalid field name");
    }

    /** Spark has no column limit: a column of 1,000 characters converts, as on SQLite and DuckDB. */
    @Test
    void sparkHasNoColumnLimit() throws Exception {
        String col = "c".repeat(1000);
        assertThat(convert(col + " == 2", new SparkDialect())).isEqualTo(col + " = 2");
        assertThat(convert(col + " == 2", new SqliteDialect())).isEqualTo(col + " = 2");
        assertThat(convert(col + " == 2", new DuckDbDialect())).isEqualTo(col + " = 2");
        assertThat(convert(col + " == 2", OPENSEARCH)).isEqualTo(col + " = 2");
    }

    /**
     * A chain of keys meets the depth limit (100) as any other nesting does, by index and by
     * field alike, in a comparison, a JSON-null test and a list index: each key is an AST level.
     * 98 keys below a comparison at the top convert; 99 and 200 fail.
     */
    @Test
    void keyChainsMeetTheDepthLimit() throws Exception {
        for (Dialect d : List.of(SQL_DIALECTS.get(0), SQL_DIALECTS.get(1), SQL_DIALECTS.get(4), OPENSEARCH)) {
            for (String step : List.of("[\"a\"]", ".a")) {
                for (String tail : List.of(" == \"x\"", " != \"x\"", "[0] == \"x\"")) {
                    if (d == OPENSEARCH && !tail.equals(" == \"x\"")) {
                        continue;
                    }
                    int under = tail.startsWith("[") ? 97 : 98;
                    assertThat(convert("doc" + step.repeat(under) + tail, d)).as(d.name() + step + tail).isNotEmpty();
                    for (int n : new int[] {under + 1, 200}) {
                        String cel = "doc" + step.repeat(n) + tail;
                        assertThatThrownBy(() -> convert(cel, d)).as(d.name() + " " + n + step + tail)
                            .isInstanceOfSatisfying(ConversionException.class,
                                e -> assertThat(e.getInternalDetails()).contains("maximum recursion depth"));
                    }
                }
            }
        }
    }
}
