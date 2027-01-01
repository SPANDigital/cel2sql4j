package com.spandigital.cel2sql;

import com.spandigital.cel2sql.dialect.Dialect;
import com.spandigital.cel2sql.dialect.bigquery.BigQueryDialect;
import com.spandigital.cel2sql.dialect.duckdb.DuckDbDialect;
import com.spandigital.cel2sql.dialect.mysql.MySqlDialect;
import com.spandigital.cel2sql.dialect.opensearch.OpenSearchDialect;
import com.spandigital.cel2sql.error.ConversionException;
import com.spandigital.cel2sql.dialect.postgres.PostgresDialect;
import com.spandigital.cel2sql.dialect.spark.SparkDialect;
import com.spandigital.cel2sql.dialect.sqlite.SqliteDialect;
import dev.cel.common.types.ListType;
import dev.cel.common.types.MapType;
import dev.cel.common.types.SimpleType;
import dev.cel.compiler.CelCompiler;
import dev.cel.compiler.CelCompilerFactory;
import dev.cel.extensions.CelExtensions;
import dev.cel.parser.CelStandardMacro;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Follow-ups to the suite v0.22.1 round, from the review of the other ports: forms the suite does
 * not cover. The SQL of each was run on PostgreSQL 17, MySQL 8.4, SQLite and DuckDB 1.4.5, 1.5.6
 * and 2.0.0 where the dialect is one of those; Spark's was not run.
 */
class Cel2SqlReviewFollowupsV0221Test {

    private static final Dialect PG = new PostgresDialect();
    private static final Dialect MYSQL = new MySqlDialect();
    private static final Dialect SQLITE = new SqliteDialect();
    private static final Dialect DUCKDB = new DuckDbDialect();
    private static final Dialect BQ = new BigQueryDialect();
    private static final Dialect SPARK = new SparkDialect();

    private static final CelCompiler COMPILER = CelCompilerFactory.standardCelCompilerBuilder()
        .setStandardMacros(CelStandardMacro.STANDARD_MACROS)
        .addLibraries(CelExtensions.strings())
        .addVar("string_list", ListType.create(SimpleType.STRING))
        .addVar("matrix", ListType.create(ListType.create(SimpleType.STRING)))
        .addVar("page", MapType.create(SimpleType.STRING, SimpleType.STRING))
        .addVar("nums_doc", MapType.create(SimpleType.STRING, ListType.create(SimpleType.INT)))
        .addVar("labels_doc", MapType.create(SimpleType.STRING, ListType.create(SimpleType.STRING)))
        .addVar("adult", SimpleType.BOOL)
        .addVar("created_at", SimpleType.TIMESTAMP)
        .addVar("updated_at", SimpleType.TIMESTAMP)
        .addVar("doc", MapType.create(SimpleType.STRING, ListType.create(SimpleType.STRING)))
        .addVar("doubles_doc", MapType.create(SimpleType.STRING, ListType.create(SimpleType.DOUBLE)))
        .addVar("uints_doc", MapType.create(SimpleType.STRING, ListType.create(SimpleType.UINT)))
        .addVar("labels", ListType.create(SimpleType.STRING))
        .addVar("name", SimpleType.STRING)
        .addVar("age", SimpleType.INT)
        .build();

    private static ConvertOptions options(Dialect dialect) {
        return ConvertOptions.defaults().withDialect(dialect).withJsonVariables("page", "nums_doc", "labels_doc", "doc", "doubles_doc", "uints_doc", "labels");
    }

    private static String convert(String cel, Dialect dialect) throws Exception {
        return Cel2Sql.convert(COMPILER.compile(cel).getAst(), options(dialect));
    }

    private static ConvertResult convertParameterized(String cel, Dialect dialect) throws Exception {
        return Cel2Sql.convertParameterized(COMPILER.compile(cel).getAst(), options(dialect));
    }

    private static final String DUCK_30S = "epoch_us(INTERVAL 30 SECOND) // 1000000";
    private static final String PG_30S = "TRUNC(EXTRACT(EPOCH FROM INTERVAL '30 SECOND'))";

    /**
     * DuckDB's duration total is a DOUBLE, which its {@code //} divides exactly (30.0 // 4 is
     * 7.5): in integer {@code /} and {@code %} it is cast to BIGINT, as on PostgreSQL, where it is
     * numeric. Elsewhere it is not cast.
     */
    @Test
    void durationTotalIsCastInIntegerDivisionOnDuckDb() throws Exception {
        // Suite v0.23.0: epoch_us(d) // N is a BIGINT, in parentheses as an operand of arithmetic.
        assertThat(convert("duration(\"30s\").getSeconds() / 4 == 7", DUCKDB))
            .isEqualTo("(" + DUCK_30S + ") // 4 = 7");
        assertThat(convert("duration(\"30s\").getSeconds() % 4 == 2", DUCKDB))
            .isEqualTo("MOD(" + DUCK_30S + ", 4) = 2");
        assertThat(convert("duration(\"90m\").getMinutes() / 4 == 22", DUCKDB))
            .isEqualTo("(epoch_us(INTERVAL 90 MINUTE) // 60000000) // 4 = 22");
        assertThat(convert("(updated_at - created_at).getSeconds() / 4 == 18", DUCKDB))
            .isEqualTo("(epoch_us(updated_at - created_at) // 1000000) // 4 = 18");
        assertThat(convert("duration(\"30s\").getSeconds() == 30", DUCKDB)).isEqualTo(DUCK_30S + " = 30");
        assertThat(convert("duration(\"30s\").getSeconds() * 2 == 60", DUCKDB)).isEqualTo("(" + DUCK_30S + ") * 2 = 60");
        // A timestamp accessor is a BIGINT on DuckDB already.
        assertThat(convert("created_at.getSeconds() / 4 == 1", DUCKDB))
            .isEqualTo("EXTRACT(SECOND FROM created_at) // 4 = 1");
    }

    @Test
    void durationTotalCastOnPostgresAndNotWhereItIsAnInteger() throws Exception {
        assertThat(convert("duration(\"30s\").getSeconds() / 4 == 7", PG))
            .isEqualTo("CAST(" + PG_30S + " AS BIGINT) / 4 = 7");
        assertThat(convert("duration(\"30s\").getSeconds() % 4 == 2", PG))
            .isEqualTo("MOD(CAST(" + PG_30S + " AS BIGINT), 4) = 2");
        assertThat(convert("duration(\"30s\").getSeconds() % 4 == 2", BQ))
            .isEqualTo("MOD(DIV(UNIX_MICROS(TIMESTAMP_MICROS(0) + INTERVAL 30 SECOND), 1000000), 4) = 2");
        assertThat(convert("duration(\"30s\").getSeconds() / 4 == 7", SPARK))
            .isEqualTo("(unix_micros(timestamp_micros(0) + INTERVAL 30 SECOND) div 1000000) div 4 = 7");
    }

    @Test
    void durationTotalCastParameterized() throws Exception {
        ConvertResult r = convertParameterized("duration(\"30s\").getSeconds() / 4 == 7", DUCKDB);
        assertThat(r.sql()).isEqualTo("(" + DUCK_30S + ") // $1 = $2");
        assertThat(r.parameters()).containsExactly(4L, 7L);
    }

    private static final String TITLE = "get_json_object(page, '$.title')";
    private static final String NE_X = "CASE WHEN " + TITLE + " IS NOT NULL THEN NOT (x <=> " + TITLE + ") END";
    private static final String NE_Y = "CASE WHEN " + TITLE + " IS NOT NULL THEN NOT (y <=> " + TITLE + ") END";
    private static final String INNER = "aggregate(string_list, CAST(array() AS ARRAY<STRING>), (__result__, x) -> CASE "
        + NE_X + " WHEN TRUE THEN concat(__result__, array(x)) WHEN FALSE THEN __result__ END)";

    /**
     * On Spark only the failure tests written in a filter()'s own predicate make it the
     * single-pass aggregate() (suite v0.23.0): those of an inner filter() in its list do not, and
     * the list and the predicate are each written once, so nested filters grow linearly.
     */
    @Test
    void sparkFilterChainGuardsOnlyAFailingPredicate() throws Exception {
        assertThat(convert("string_list.filter(x, x != page.title).filter(y, true).size() == 0", SPARK))
            .isEqualTo("array_size(filter(" + INNER + ", y -> TRUE)) = 0");
        assertThat(convert("string_list.filter(x, true).filter(y, y != page.title).size() == 0", SPARK))
            .isEqualTo("array_size(aggregate(filter(string_list, x -> TRUE), CAST(array() AS ARRAY<STRING>), "
                + "(__result__, y) -> CASE " + NE_Y + " WHEN TRUE THEN concat(__result__, array(y)) WHEN FALSE THEN "
                + "__result__ END)) = 0");
        assertThat(convert("string_list.filter(x, x != page.title).filter(y, y != page.title).size() == 0", SPARK))
            .isEqualTo("array_size(aggregate(" + INNER + ", CAST(array() AS ARRAY<STRING>), (__result__, y) -> CASE "
                + NE_Y + " WHEN TRUE THEN concat(__result__, array(y)) WHEN FALSE THEN __result__ END)) = 0");
    }

    @Test
    void sparkFilterChainParameterized() throws Exception {
        ConvertResult r = convertParameterized(
            "string_list.filter(x, x != page.title).filter(y, y != \"a\").size() == 0", SPARK);
        assertThat(r.sql()).doesNotContain("forall(");
        assertThat(r.sql().split("aggregate\\(", -1)).hasSize(2);
        assertThat(r.parameters()).containsExactly("a", 0L);
    }

    private static final String MY_FILTER = "SELECT JSON_ARRAYAGG(x.value) FROM JSON_TABLE(string_list, '$[*]' "
        + "COLUMNS(value TEXT PATH '$')) AS x WHERE NOT (x.value <=> 'unique')";
    private static final String DUCK_FILTER =
        "ARRAY(SELECT x FROM UNNEST(string_list) AS _t(x) WHERE x IS DISTINCT FROM 'unique')";

    /**
     * An empty literal operand is left out before a concatenation operand is classified, so a
     * filter() behind one keeps MySQL's COALESCE(..., JSON_ARRAY()) and the MySQL and DuckDB guard
     * of a NULL source list, in a conditional's branches too.
     */
    @Test
    void emptyConcatenationDoesNotHideAComprehensionOperand() throws Exception {
        String my = "JSON_LENGTH(JSON_MERGE_PRESERVE(CASE WHEN string_list IS NOT NULL THEN COALESCE((" + MY_FILTER
            + "), JSON_ARRAY()) END, JSON_ARRAY('z'))) = 1";
        String duck = "array_length(CASE WHEN string_list IS NOT NULL THEN " + DUCK_FILTER + " END || ['z']) = 1";
        for (String cel : List.of("size((string_list.filter(x, x != \"unique\") + []) + [\"z\"]) == 1",
                "size(([] + string_list.filter(x, x != \"unique\")) + [\"z\"]) == 1",
                "size(string_list.filter(x, x != \"unique\") + [\"z\"]) == 1")) {
            assertThat(convert(cel, MYSQL)).as(cel).isEqualTo(my);
            assertThat(convert(cel, DUCKDB)).as(cel).isEqualTo(duck);
        }
        String branch = "size((adult ? string_list.filter(x, x != \"unique\") + [] : []) + [\"z\"]) == 1";
        assertThat(convert(branch, MYSQL)).isEqualTo("JSON_LENGTH(JSON_MERGE_PRESERVE(CASE adult WHEN TRUE THEN "
            + "CASE WHEN string_list IS NOT NULL THEN COALESCE((" + MY_FILTER + "), JSON_ARRAY()) END "
            + "WHEN FALSE THEN JSON_ARRAY() END, JSON_ARRAY('z'))) = 1");
        assertThat(convert(branch, DUCKDB)).isEqualTo("array_length((CASE adult WHEN TRUE THEN "
            + "CASE WHEN string_list IS NOT NULL THEN " + DUCK_FILTER + " END WHEN FALSE THEN []::TEXT[] END) "
            + "|| ['z']) = 1");
    }

    /**
     * Membership and comprehensions over {@code l + []} are those over {@code l}: the empty
     * literal operands are left out before the list is classified, so it keeps the guard of a
     * NULL list (SQLite and DuckDB membership; exists() and all() on every dialect).
     */
    @Test
    void emptyConcatenationKeepsTheNullListGuard() throws Exception {
        List<List<String>> same = List.of(
            List.of("!(\"a\" in string_list + [])", "!(\"a\" in string_list)"),
            List.of("!(\"a\" in [] + string_list)", "!(\"a\" in string_list)"),
            List.of("!(\"a\" in (string_list + []) + [])", "!(\"a\" in string_list)"),
            List.of("!(string_list + []).exists(x, x == \"a\")", "!string_list.exists(x, x == \"a\")"),
            List.of("(string_list + []).all(x, x != \"a\")", "string_list.all(x, x != \"a\")"),
            List.of("(string_list + []).exists_one(x, x == \"a\")", "string_list.exists_one(x, x == \"a\")"),
            List.of("size((string_list + []).filter(x, x == \"a\")) == 0", "size(string_list.filter(x, x == \"a\")) == 0"),
            List.of("size((string_list + []).map(x, x + \"a\")) == 0", "size(string_list.map(x, x + \"a\")) == 0"));
        for (Dialect d : List.of(PG, MYSQL, SQLITE, DUCKDB)) {
            for (List<String> pair : same) {
                assertThat(convert(pair.get(0), d)).as(d.name() + ": " + pair.get(0)).isEqualTo(convert(pair.get(1), d));
            }
        }
        assertThat(convert("!(\"a\" in string_list + [])", SQLITE)).isEqualTo(
            "NOT (CASE WHEN string_list IS NOT NULL THEN 'a' IN (SELECT value FROM json_each(string_list)) END)");
        assertThat(convert("!(\"a\" in string_list + [])", DUCKDB)).isEqualTo(
            "NOT (CASE WHEN string_list IS NOT NULL THEN 'a' = ANY(string_list) END)");
        assertThat(convert("!(string_list + []).exists(x, x == \"a\")", PG)).isEqualTo(
            "NOT (CASE WHEN string_list IS NOT NULL THEN EXISTS (SELECT 1 FROM UNNEST(string_list) AS x WHERE x = 'a') END)");
    }

    /**
     * On PostgreSQL {@code ||}, {@code ->} and {@code ->>} bind alike, from the left: an element of
     * a list held in JSON on the right of {@code ||} is parenthesized, or {@code 'prefix'} would
     * be concatenated with the document. A typed JSON list element compares as a number.
     */
    @Test
    void jsonListElementsInConcatenationAndComparison() throws Exception {
        assertThat(convert("\"prefix\" + labels_doc.labels[0] == \"prefixa\"", PG))
            .isEqualTo("'prefix' || (CASE WHEN jsonb_typeof(labels_doc->'labels') = 'array' THEN labels_doc->'labels'->>0 END) = 'prefixa'");
        assertThat(convert("\"x\" + labels_doc.labels[0] + \"y\" == \"xay\"", PG))
            .isEqualTo("'x' || (CASE WHEN jsonb_typeof(labels_doc->'labels') = 'array' THEN labels_doc->'labels'->>0 END) || 'y' = 'xay'");
        assertThat(convert("labels_doc.labels[0] + \"suffix\" == \"asuffix\"", PG))
            .isEqualTo("CASE WHEN jsonb_typeof(labels_doc->'labels') = 'array' THEN labels_doc->'labels'->>0 END || 'suffix' = 'asuffix'");
        assertThat(convert("\"prefix\" + labels_doc.labels[0] == \"prefixa\"", DUCKDB))
            .isEqualTo("'prefix' || (labels_doc->'labels'->>0) = 'prefixa'");
        assertThat(convert("\"prefix\" + labels_doc.labels[0] == \"prefixa\"", MYSQL))
            .isEqualTo("CONCAT('prefix', CASE WHEN JSON_TYPE(labels_doc->'$.labels') = 'ARRAY' THEN labels_doc->>'$.labels[0]' END) = 'prefixa'");
        assertThat(convert("\"prefix\" + labels_doc.labels[0] == \"prefixa\"", SQLITE))
            .isEqualTo("'prefix' || json_extract(labels_doc, '$.labels[0]') = 'prefixa'");
        assertThat(convert("nums_doc.nums[0] == 1", PG)).isEqualTo("(CASE WHEN jsonb_typeof(nums_doc->'nums') = 'array' THEN nums_doc->'nums'->>0 END)::numeric = 1");
        assertThat(convert("1 == nums_doc.nums[0]", PG)).isEqualTo("1 = (CASE WHEN jsonb_typeof(nums_doc->'nums') = 'array' THEN nums_doc->'nums'->>0 END)::numeric");
    }

    /**
     * Pinned: a concatenation written more than once keeps its NULL guard in every copy
     * (PostgreSQL's nested-list length writes it twice, a split with a limit four times), and a
     * list column joined with an empty list stays NULL for a NULL list.
     */
    @Test
    void repeatedAndEmptyConcatenationsStayNull() throws Exception {
        String concat = "CASE WHEN matrix IS NOT NULL THEN matrix || ARRAY[ARRAY['x', 'y']] END";
        assertThat(convert("size(matrix + [[\"x\",\"y\"]]) == 2", PG))
            .isEqualTo("COALESCE(ARRAY_LENGTH(" + concat + ", 1), CARDINALITY(" + concat + ")) = 2");
        String split = convert("([\"x\"] + string_list).join(\",\").split(\" \", 2)[0] == \"x\"", PG);
        assertThat(split.split("ARRAY\\['x'\\] \\|\\| string_list", -1)).hasSize(5);
        assertThat(split.split("CASE WHEN string_list IS NOT NULL THEN ARRAY\\['x'\\] \\|\\| string_list END", -1))
            .hasSize(5);
        assertThat(convert("size(string_list + []) == 0", PG)).isEqualTo("CARDINALITY(string_list) = 0");
        assertThat(convert("size([] + string_list) == 0", MYSQL)).isEqualTo("JSON_LENGTH(string_list) = 0");
        assertThat(convert("size(string_list + []) == 0", SQLITE)).isEqualTo("json_array_length(string_list) = 0");
        assertThat(convert("size(string_list + []) == 0", DUCKDB)).isEqualTo("array_length(string_list) = 0");
    }

    /**
     * A list held in JSON is the dialect's native list of its elements before it is concatenated
     * (PostgreSQL has no {@code jsonb || text[]}, DuckDB no JSON || VARCHAR[]); MySQL keeps the
     * JSON array. The concatenation's NULL test still guards it.
     */
    @Test
    void jsonListKeyInConcatenationIsANativeList() throws Exception {
        assertThat(convert("size(doc.labels + [\"z\"]) == 1", PG)).isEqualTo("CARDINALITY(CASE WHEN doc->'labels' IS "
            + "NOT NULL THEN ARRAY(SELECT jsonb_array_elements_text(doc->'labels')) || ARRAY['z'] END) = 1");
        assertThat(convert("size(doc.labels + string_list) == 1", PG)).isEqualTo("CARDINALITY(CASE WHEN doc->'labels' "
            + "IS NOT NULL AND string_list IS NOT NULL THEN ARRAY(SELECT jsonb_array_elements_text(doc->'labels')) "
            + "|| string_list END) = 1");
        assertThat(convert("size(doc.labels + [\"z\"]) == 1", DUCKDB))
            .isEqualTo("array_length((CAST(doc->'labels' AS VARCHAR[])) || ['z']) = 1");
        assertThat(convert("size(doc.labels + [\"z\"]) == 1", BQ))
            .isEqualTo("ARRAY_LENGTH(JSON_VALUE_ARRAY(JSON_QUERY(doc, '$.labels')) || ['z']) = 1");
        assertThat(convert("size(doc.labels + [\"z\"]) == 1", SPARK))
            .isEqualTo("array_size(from_json(get_json_object(doc, '$.labels'), 'ARRAY<STRING>') || array('z')) = 1");
        assertThat(convert("size(doc.labels + [\"z\"]) == 1", MYSQL))
            .isEqualTo("JSON_LENGTH(JSON_MERGE_PRESERVE(doc->'$.labels', JSON_ARRAY('z'))) = 1");
        assertThat(convert("\"y\" in doc.labels + [\"z\"]", PG)).isEqualTo("'y' = ANY(CASE WHEN doc->'labels' IS NOT "
            + "NULL THEN ARRAY(SELECT jsonb_array_elements_text(doc->'labels')) || ARRAY['z'] END)");
        assertThat(convert("\"y\" in doc.labels + [\"z\"]", DUCKDB))
            .isEqualTo("'y' = ANY((CAST(doc->'labels' AS VARCHAR[])) || ['z'])");
    }

    /**
     * Away from the top, DuckDB's {@code = ANY(NULL)} is false: membership in a concatenation is
     * guarded by its NULL test, as membership in a list column is.
     */
    @Test
    void duckDbMembershipInAConcatenationKeepsTheNullGuard() throws Exception {
        assertThat(convert("!(\"y\" in doc.labels + [\"z\"])", DUCKDB)).isEqualTo("NOT (CASE WHEN (doc->'labels') IS NOT "
            + "NULL THEN 'y' = ANY((CAST(doc->'labels' AS VARCHAR[])) || ['z']) END)");
        assertThat(convert("!(\"y\" in string_list + [\"z\"])", DUCKDB))
            .isEqualTo("NOT (CASE WHEN string_list IS NOT NULL THEN 'y' = ANY(string_list || ['z']) END)");
        // A literal concatenation has no NULL test.
        assertThat(convert("!(\"y\" in [\"a\"] + [\"z\"])", DUCKDB)).doesNotContain("CASE");
    }

    /**
     * The same for a repeated JSON column of a row-typed variable, in the suite's {@code product}
     * environment: {@code product.notes} is jsonb.
     */
    @Test
    void repeatedJsonColumnInConcatenationIsANativeList() throws Exception {
        com.spandigital.cel2sql.conformance.Suite suite = com.spandigital.cel2sql.conformance.Suite.load(
            com.spandigital.cel2sql.conformance.Suite.defaultDir());
        com.spandigital.cel2sql.conformance.Environments.Built env = com.spandigital.cel2sql.conformance.Environments
            .build("product", suite.environments().get("product"), false);
        var ast = env.compiler().compile("size(product.notes + [\"x\"]) == 1").getAst();
        assertThat(Cel2Sql.convert(ast, env.options(PG))).isEqualTo("CARDINALITY(CASE WHEN product.notes IS NOT NULL "
            + "THEN ARRAY(SELECT jsonb_array_elements_text(product.notes)) || ARRAY['x'] END) = 1");
        assertThat(Cel2Sql.convert(ast, env.options(DUCKDB)))
            .isEqualTo("array_length((CAST(product.notes AS VARCHAR[])) || ['x']) = 1");
        assertThat(Cel2Sql.convert(ast, env.options(BQ)))
            .isEqualTo("ARRAY_LENGTH(JSON_VALUE_ARRAY(product.notes) || ['x']) = 1");
        assertThat(Cel2Sql.convert(ast, env.options(SPARK)))
            .isEqualTo("array_size(from_json(product.notes, 'ARRAY<STRING>') || array('x')) = 1");
        assertThat(Cel2Sql.convert(ast, env.options(MYSQL)))
            .isEqualTo("JSON_LENGTH(JSON_MERGE_PRESERVE(product.notes, JSON_ARRAY('x'))) = 1");
        var in = env.compiler().compile("!(\"y\" in product.notes + [\"z\"])").getAst();
        assertThat(Cel2Sql.convert(in, env.options(DUCKDB))).isEqualTo("NOT (CASE WHEN product.notes IS NOT NULL THEN "
            + "'y' = ANY((CAST(product.notes AS VARCHAR[])) || ['z']) END)");
        assertThat(Cel2Sql.convert(in, env.options(PG))).isEqualTo("NOT ('y' = ANY(CASE WHEN product.notes IS NOT NULL "
            + "THEN ARRAY(SELECT jsonb_array_elements_text(product.notes)) || ARRAY['z'] END))");
    }

    /**
     * A list of numbers held in JSON would be read as text and concatenated with a list of
     * numbers ({@code text[] || integer[]} on PostgreSQL, STRING and INT64 arrays on BigQuery): it
     * is refused where the dialect converts the list. MySQL keeps the JSON array.
     */
    @Test
    void jsonListOfNumbersInConcatenationIsRefused() throws Exception {
        // Suite v0.23.0: a JSON list of ints or doubles is a typed native array; uints, whose
        // values may exceed BIGINT, are still refused.
        for (Dialect d : List.of(PG, DUCKDB, BQ, SPARK)) {
            assertThatThrownBy(() -> convert("size(uints_doc.us + [1u]) == 3", d)).as(d.name().toString())
                .isInstanceOf(ConversionException.class)
                .hasMessage("Unsupported dialect feature");
        }
        assertThat(convert("size(nums_doc.nums + [1]) == 3", DUCKDB))
            .isEqualTo("array_length((CAST(nums_doc->'nums' AS BIGINT[])) || [1]) = 3");
        assertThat(convert("size(doubles_doc.xs + [1.5]) == 3", SPARK))
            .isEqualTo("array_size(from_json(get_json_object(doubles_doc, '$.xs'), 'ARRAY<DOUBLE>') || array(1.5)) = 3");
        assertThat(convert("size(nums_doc.nums + [1]) == 3", MYSQL))
            .isEqualTo("JSON_LENGTH(JSON_MERGE_PRESERVE(nums_doc->'$.nums', JSON_ARRAY(1))) = 3");
        // A list of strings is still converted.
        assertThat(convert("size(labels_doc.labels + [\"z\"]) == 1", PG)).contains("jsonb_array_elements_text");
    }

    /**
     * {@code [] + []} is the empty list wherever an empty list is classified: on OpenSearch
     * {@code name in ([] + [])} is the condition {@code 1 = 0}, as {@code name in []} is, not a
     * literal FALSE the plugin drops (which selected every row).
     */
    @Test
    void membershipInAnEmptyConcatenationIsAConstantCondition() throws Exception {
        Dialect os = new OpenSearchDialect();
        assertThat(convert("name in ([] + [])", os)).isEqualTo("1 = 0").isEqualTo(convert("name in []", os));
        assertThat(convert("!(name in ([] + []))", os)).isEqualTo("1 = 1").isEqualTo(convert("!(name in [])", os));
        assertThat(convert("name in ([] + []) || age > 1", os)).isEqualTo("1 = 0 OR age > 1");
        assertThat(convert("name in ([] + [])", PG)).isEqualTo("FALSE");
        assertThat(convert("!(name in ([] + []))", PG)).isEqualTo(convert("!(name in [])", PG));
    }

    /**
     * A JSON variable of list type may be SQL NULL: it keeps the NULL guard in a concatenation,
     * where PostgreSQL's ARRAY(SELECT jsonb_array_elements_text(NULL)) is an empty array (size(labels
     * + ["z"]) == 1 selected the NULL rows), in DuckDB's membership in one, and in comprehensions.
     */
    @Test
    void jsonListVariableKeepsTheNullGuard() throws Exception {
        assertThat(convert("size(labels + [\"z\"]) == 1", PG)).isEqualTo("CARDINALITY(CASE WHEN labels IS NOT NULL THEN "
            + "ARRAY(SELECT jsonb_array_elements_text(labels)) || ARRAY['z'] END) = 1");
        assertThat(convert("\"z\" in labels + [\"y\"]", PG)).isEqualTo("'z' = ANY(CASE WHEN labels IS NOT NULL THEN "
            + "ARRAY(SELECT jsonb_array_elements_text(labels)) || ARRAY['y'] END)");
        assertThat(convert("!(\"z\" in labels + [\"y\"])", PG)).isEqualTo("NOT ('z' = ANY(CASE WHEN labels IS NOT NULL "
            + "THEN ARRAY(SELECT jsonb_array_elements_text(labels)) || ARRAY['y'] END))");
        assertThat(convert("!(\"z\" in labels + [\"y\"])", DUCKDB)).isEqualTo("NOT (CASE WHEN labels IS NOT NULL THEN "
            + "'z' = ANY((CAST(labels AS VARCHAR[])) || ['y']) END)");
        assertThat(convert("!labels.exists(x, x == \"z\")", PG)).isEqualTo("NOT (CASE WHEN labels IS NOT NULL THEN "
            + "EXISTS (SELECT 1 FROM jsonb_array_elements_text(labels) AS x WHERE x = 'z') END)");
        assertThat(convert("size(labels.filter(x, x == \"z\")) == 0", PG)).startsWith("CASE WHEN labels IS NOT NULL THEN ");
        assertThat(convert("size(labels + [\"z\"]) == 1", MYSQL))
            .isEqualTo("JSON_LENGTH(JSON_MERGE_PRESERVE(labels, JSON_ARRAY('z'))) = 1");
    }
}
