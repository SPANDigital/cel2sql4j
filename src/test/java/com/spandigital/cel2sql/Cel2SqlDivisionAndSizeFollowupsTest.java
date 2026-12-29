package com.spandigital.cel2sql;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.spandigital.cel2sql.dialect.Dialect;
import com.spandigital.cel2sql.error.ConversionException;
import com.spandigital.cel2sql.dialect.bigquery.BigQueryDialect;
import com.spandigital.cel2sql.dialect.duckdb.DuckDbDialect;
import com.spandigital.cel2sql.dialect.mysql.MySqlDialect;
import com.spandigital.cel2sql.dialect.opensearch.OpenSearchDialect;
import com.spandigital.cel2sql.dialect.postgres.PostgresDialect;
import com.spandigital.cel2sql.dialect.spark.SparkDialect;
import com.spandigital.cel2sql.dialect.sqlite.SqliteDialect;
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

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Follow-ups to the suite v0.21.0 round, from the review of the other ports: forms the suite does
 * not cover. The SQL of each was run on PostgreSQL 16 and 17, MySQL 8.0 and 8.4, SQLite and
 * DuckDB 1.4.5, 1.5.6 and 2.0.0 where the dialect is one of those.
 */
class Cel2SqlDivisionAndSizeFollowupsTest {

    private static final Dialect PG = new PostgresDialect();
    private static final Dialect MYSQL = new MySqlDialect();
    private static final Dialect SQLITE = new SqliteDialect();
    private static final Dialect DUCKDB = new DuckDbDialect();
    private static final Dialect BQ = new BigQueryDialect();
    private static final Dialect SPARK = new SparkDialect();
    private static final Dialect OPENSEARCH = new OpenSearchDialect();

    private static final Map<String, CelType> RECORD_FIELDS = Map.of("name", SimpleType.STRING, "qty", SimpleType.INT);
    private static final StructType RECORD = StructType.create("record",
        ImmutableSet.copyOf(RECORD_FIELDS.keySet()), f -> Optional.ofNullable(RECORD_FIELDS.get(f)));

    private static final CelCompiler COMPILER = CelCompilerFactory.standardCelCompilerBuilder()
        .setStandardMacros(CelStandardMacro.STANDARD_MACROS)
        .setTypeProvider(new CelTypeProvider() {
            @Override
            public ImmutableList<CelType> types() {
                return ImmutableList.of(RECORD);
            }

            @Override
            public Optional<CelType> findType(String typeName) {
                return "record".equals(typeName) ? Optional.of(RECORD) : Optional.empty();
            }
        })
        .addVar("m", MapType.create(SimpleType.STRING, SimpleType.INT))
        .addVar("active", SimpleType.BOOL)
        .addVar("name", SimpleType.STRING)
        .addVar("age", SimpleType.INT)
        .addVar("tags", ListType.create(SimpleType.STRING))
        .addVar("recs", ListType.create(RECORD))
        .addVar("nested", ListType.create(ListType.create(SimpleType.INT)))
        .addVar("created_at", SimpleType.TIMESTAMP)
        .build();

    private static String convert(String cel, Dialect dialect) throws Exception {
        return Cel2Sql.convert(COMPILER.compile(cel).getAst(),
            ConvertOptions.defaults().withDialect(dialect).withJsonVariables("m"));
    }

    /**
     * size() of a concatenation of lists of lists counts the lists: PostgreSQL's CARDINALITY
     * counts every scalar (6 for the example), so it is the first dimension, 0 for an empty array
     * and NULL for a NULL one. A list of scalars keeps CARDINALITY.
     */
    @Test
    void sizeOfAConcatenationOfNestedListsCountsTheLists() throws Exception {
        assertThat(convert("size([[1, 2], [3, 4]] + [[5, 6]]) == 3", PG)).isEqualTo(
            "COALESCE(ARRAY_LENGTH(ARRAY[ARRAY[1, 2], ARRAY[3, 4]] || ARRAY[ARRAY[5, 6]], 1), "
                + "CARDINALITY(ARRAY[ARRAY[1, 2], ARRAY[3, 4]] || ARRAY[ARRAY[5, 6]])) = 3");
        assertThat(convert("size(nested + nested) == 0", PG)).isEqualTo(
            "COALESCE(ARRAY_LENGTH(CASE WHEN nested IS NOT NULL AND nested IS NOT NULL THEN nested || nested END, 1), "
                + "CARDINALITY(CASE WHEN nested IS NOT NULL AND nested IS NOT NULL THEN nested || nested END)) = 0");
        // A list of lists that is a column counts its lists too (SPEC.md, "Lists of lists").
        assertThat(convert("size(nested) == 0", PG)).isEqualTo("COALESCE(ARRAY_LENGTH(nested, 1), CARDINALITY(nested)) = 0");
        assertThat(convert("size(tags + tags) == 0", PG))
            .isEqualTo("CARDINALITY(CASE WHEN tags IS NOT NULL AND tags IS NOT NULL THEN tags || tags END) = 0");
        assertThat(convert("size(nested + nested) == 0", DUCKDB)).isEqualTo("array_length(nested || nested) = 0");
    }

    /**
     * MySQL: JSON_ARRAYAGG of no rows is NULL, so an empty map() or filter() result in a
     * concatenation is COALESCE(..., JSON_ARRAY()); its source list, where it may be NULL, guards
     * it, so that a NULL list stays NULL.
     */
    @Test
    void mysqlEmptyAggregateInAConcatenationIsAnEmptyArray() throws Exception {
        assertThat(convert("size([1].filter(x, x > 1) + [2]) == 1", MYSQL)).isEqualTo(
            "JSON_LENGTH(JSON_MERGE_PRESERVE(COALESCE((SELECT JSON_ARRAYAGG(x.value) FROM JSON_TABLE(JSON_ARRAY(1), "
                + "'$[*]' COLUMNS(value TEXT PATH '$')) AS x WHERE x.value > 1), JSON_ARRAY()), JSON_ARRAY(2))) = 1");
        assertThat(convert("size(tags.filter(t, t == \"a\") + [\"b\"]) == 1", MYSQL)).isEqualTo(
            "JSON_LENGTH(JSON_MERGE_PRESERVE(CASE WHEN tags IS NOT NULL THEN COALESCE((SELECT JSON_ARRAYAGG(t.value) "
                + "FROM JSON_TABLE(tags, '$[*]' COLUMNS(value TEXT PATH '$')) AS t WHERE t.value = 'a'), JSON_ARRAY()) "
                + "END, JSON_ARRAY('b'))) = 1");
        // An empty literal operand is left out, on every dialect (SPEC.md, "NULL lists in a concatenation").
        assertThat(convert("size([1].filter(x, x > 1) + []) == 0", PG)).isEqualTo(
            "COALESCE(ARRAY_LENGTH(ARRAY(SELECT x FROM UNNEST(ARRAY[1]) AS x WHERE x > 1), 1), 0) = 0");
        assertThat(convert("size([] + tags) == 0", MYSQL)).isEqualTo("JSON_LENGTH(tags) = 0");
        assertThat(convert("size([] + []) == 0", PG)).isEqualTo("0 = 0");
    }

    /**
     * SQLite's MOD() is a REAL, wrong above 2^53, so % is SQLite's % operator everywhere, which
     * takes two INTEGERs, its operands parenthesized as for / (SPEC.md, "Integer division").
     */
    @Test
    void sqliteModuloIsTheOperator() throws Exception {
        assertThat(convert("(7 % 4) / 2 == 1", SQLITE)).isEqualTo("7 % 4 / 2 = 1");
        assertThat(convert("(age % 4 + 1) / 2 == 1", SQLITE)).isEqualTo("(age % 4 + 1) / 2 = 1");
        assertThat(convert("7 / (age % 4) == 1", SQLITE)).isEqualTo("7 / NULLIF(age % 4, 0) = 1");
        assertThat(convert("age % 4 == 3", SQLITE)).isEqualTo("age % 4 = 3");
        assertThat(convert("age % 4 % 3 == 0", SQLITE)).isEqualTo("age % 4 % 3 = 0");
        assertThat(convert("age % (4 % 3) == 0", SQLITE)).isEqualTo("age % NULLIF(4 % 3, 0) = 0");
        assertThat(convert("(7 % 4) / 2 == 1", PG)).isEqualTo("MOD(7, 4) / 2 = 1");
    }

    /** Spark: the failure test of a conditional whose condition is a negation is (NOT c) IS NOT NULL. */
    @Test
    void sparkFailureTestOfANegatedCondition() throws Exception {
        assertThat(convert("![\"a\"].exists(x, x == (!active ? name : \"x\"))", SPARK)).isEqualTo(
            "NOT exists(array('a'), x -> CASE WHEN (NOT active) IS NOT NULL THEN x <=> "
                + "(CASE NOT active WHEN TRUE THEN name WHEN FALSE THEN 'x' END) END)");
    }

    /**
     * The branches of a conditional of JSON ints are cast to the integer type in integer division
     * and in timestamp(); its condition is not.
     */
    @Test
    void conditionalOfJsonIntsIsCastInDivisionAndTimestamp() throws Exception {
        assertThat(convert("(active ? m.one : m.two) / 2 == 0", PG)).isEqualTo(
            "(CASE active WHEN TRUE THEN CAST(m->>'one' AS BIGINT) WHEN FALSE THEN CAST(m->>'two' AS BIGINT) END) / 2 = 0");
        assertThat(convert("(active ? m.one : m.two) / 2 == 0", BQ)).isEqualTo(
            "DIV(CASE active WHEN TRUE THEN CAST(JSON_VALUE(m, '$.one') AS INT64) "
                + "WHEN FALSE THEN CAST(JSON_VALUE(m, '$.two') AS INT64) END, 2) = 0");
        assertThat(convert("timestamp(active ? m.one : m.two) < created_at", MYSQL)).isEqualTo(
            "TIMESTAMP '1970-01-01 00:00:00' + INTERVAL CASE active WHEN TRUE THEN CAST(m->>'$.one' AS SIGNED) "
                + "WHEN FALSE THEN CAST(m->>'$.two' AS SIGNED) END SECOND < created_at");
        assertThat(convert("(m.one > 1 ? m.one : m.two) / 2 == 0", PG)).isEqualTo(
            "(CASE (m->>'one')::numeric > 1 WHEN TRUE THEN CAST(m->>'one' AS BIGINT) "
                + "WHEN FALSE THEN CAST(m->>'two' AS BIGINT) END) / 2 = 0");
        assertThat(convert("(active ? created_at.getFullYear() : 0) / 100 == 20", PG)).isEqualTo(
            "(CASE active WHEN TRUE THEN CAST(EXTRACT(YEAR FROM created_at) AS BIGINT) WHEN FALSE THEN 0 END) / 100 = 20");
    }

    /** A conditional of durations as the element of "in" is a duration outside timestamp arithmetic. */
    @Test
    void conditionalDurationInAListIsRefusedWithoutIntervals() throws Exception {
        String cel = "(active ? duration(\"1h\") : duration(\"2h\")) in [duration(\"1h\")]";
        for (Dialect d : List.of(MYSQL, SQLITE, OPENSEARCH)) {
            assertThatThrownBy(() -> convert(cel, d)).as(d.name().toString())
                .isInstanceOf(ConversionException.class)
                .hasMessage("Unsupported dialect feature");
        }
        assertThat(convert(cel, PG)).isEqualTo(
            "CASE active WHEN TRUE THEN INTERVAL '1 HOUR' WHEN FALSE THEN INTERVAL '2 HOUR' END = ANY(ARRAY[INTERVAL '1 HOUR'])");
    }

    /**
     * Spark: the failure test of a field of a native row-typed element is a test of the row,
     * r IS NOT NULL, as CEL fails on a field of a null row but a NULL field of a row that is
     * present is CEL's null (SPEC.md, "Comprehensions on Spark").
     */
    @Test
    void sparkFieldOfARowElementTestsTheRow() throws Exception {
        assertThat(convert("!recs.exists(r, [\"a\"].exists(x, x == r.name))", SPARK))
            .isEqualTo("NOT exists(recs, r -> exists(array('a'), x -> CASE WHEN r IS NOT NULL THEN x <=> r.name END))");
        assertThat(convert("!recs.exists(r, [\"a\"].exists(x, x == r.name + \"!\"))", SPARK))
            .isEqualTo("NOT exists(recs, r -> exists(array('a'), x -> CASE WHEN concat(r.name, '!') IS NOT NULL "
                + "THEN x <=> concat(r.name, '!') END))");
    }
}
