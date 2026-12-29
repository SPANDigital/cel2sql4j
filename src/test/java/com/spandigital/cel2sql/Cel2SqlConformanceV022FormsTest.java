package com.spandigital.cel2sql;

import com.spandigital.cel2sql.dialect.Dialect;
import com.spandigital.cel2sql.dialect.bigquery.BigQueryDialect;
import com.spandigital.cel2sql.dialect.duckdb.DuckDbDialect;
import com.spandigital.cel2sql.dialect.mysql.MySqlDialect;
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

import java.math.BigInteger;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Forms of the suite v0.22.0 rules that the suite's cases do not reach: JSON uints in other
 * places, nested and chained concatenations, and Spark's guarded filter().
 */
class Cel2SqlConformanceV022FormsTest {

    private static final Dialect PG = new PostgresDialect();
    private static final Dialect MYSQL = new MySqlDialect();
    private static final Dialect SQLITE = new SqliteDialect();
    private static final Dialect DUCKDB = new DuckDbDialect();
    private static final Dialect BQ = new BigQueryDialect();
    private static final Dialect SPARK = new SparkDialect();

    private static final CelCompiler COMPILER = CelCompilerFactory.standardCelCompilerBuilder()
        .setStandardMacros(CelStandardMacro.STANDARD_MACROS)
        .addVar("u", MapType.create(SimpleType.STRING, SimpleType.UINT))
        .addVar("page", MapType.create(SimpleType.STRING, SimpleType.STRING))
        .addVar("adult", SimpleType.BOOL)
        .addVar("tags", ListType.create(SimpleType.STRING))
        .addVar("string_list", ListType.create(SimpleType.STRING))
        .build();

    private static ConvertOptions options(Dialect dialect) {
        return ConvertOptions.defaults().withDialect(dialect).withJsonVariables("u", "page");
    }

    private static String convert(String cel, Dialect dialect) throws Exception {
        return Cel2Sql.convert(COMPILER.compile(cel).getAst(), options(dialect));
    }

    /** A JSON uint is cast to an exact type wherever it is: a membership element, a divisor. */
    @Test
    void jsonUintIsExactWhereverItIs() throws Exception {
        assertThat(convert("u.big in [1u, 2u]", MYSQL))
            .isEqualTo("CAST(u->>'$.big' AS UNSIGNED) MEMBER OF(JSON_ARRAY(1, 2))");
        assertThat(convert("10u / u.big == 1u", PG))
            .isEqualTo("DIV(10, NULLIF(CAST(u->>'big' AS NUMERIC), 0)) = 1");
        assertThat(convert("u.big / u.small == 1u", DUCKDB))
            .isEqualTo("CAST(u->>'big' AS UBIGINT) // NULLIF(CAST(u->>'small' AS UBIGINT), 0) = 1");
        assertThat(convert("u.big + 1u == 2u", SPARK))
            .isEqualTo("CAST(get_json_object(u, '$.big') AS DECIMAL(20, 0)) + 1 = 2");
        assertThatThrownBy(() -> convert("u.big / 2u == 1u", SPARK)).isInstanceOf(ConversionException.class);
        assertThatThrownBy(() -> convert("u.big == 1u", SQLITE)).isInstanceOf(ConversionException.class);
    }

    /** A uint literal is its digits; on BigQuery one above 2^63 - 1 is a NUMERIC literal, and bound it is exact. */
    @Test
    void uintLiterals() throws Exception {
        assertThat(convert("u.big == 18446744073709551615u", PG))
            .isEqualTo("CAST(u->>'big' AS NUMERIC) = 18446744073709551615");
        assertThat(convert("u.big == 9223372036854775807u", BQ))
            .isEqualTo("CAST(JSON_VALUE(u, '$.big') AS NUMERIC) = 9223372036854775807");
        assertThat(convert("u.big == 9223372036854775808u", BQ))
            .isEqualTo("CAST(JSON_VALUE(u, '$.big') AS NUMERIC) = NUMERIC '9223372036854775808'");
        ConvertResult bound = Cel2Sql.convertParameterized(
            COMPILER.compile("u.big == 18446744073709551615u").getAst(), options(PG));
        assertThat(bound.sql()).isEqualTo("CAST(u->>'big' AS NUMERIC) = $1");
        assertThat(bound.parameters()).isEqualTo(List.of(new BigInteger("18446744073709551615")));
    }

    /** A guarded concatenation tests every list once; the concatenations inside it are not guarded again. */
    @Test
    void nestedConcatenationIsGuardedOnce() throws Exception {
        assertThat(convert("size(string_list + tags + [\"x\"]) == 1", PG)).isEqualTo(
            "CARDINALITY(CASE WHEN string_list IS NOT NULL AND tags IS NOT NULL "
                + "THEN string_list || tags || ARRAY['x'] END) = 1");
        assertThat(convert("size([\"a\"] + [\"b\"]) == 2", PG)).isEqualTo("CARDINALITY(ARRAY['a'] || ARRAY['b']) = 2");
        // A chain L.filter(...).map(...) as an operand is tested by its source list.
        assertThat(convert("\"z\" in string_list.filter(x, x != \"a\").map(x, x) + [\"z\"]", DUCKDB)).isEqualTo(
            "'z' = ANY(CASE WHEN string_list IS NOT NULL THEN ARRAY(SELECT x FROM UNNEST(ARRAY(SELECT x FROM "
                + "UNNEST(string_list) AS _t(x) WHERE x IS DISTINCT FROM 'a')) AS _t(x)) END || ['z'])");
    }

    /** Spark: a filter() whose predicate has no failure test is not guarded; one that has is, bound again. */
    @Test
    void sparkFilterGuard() throws Exception {
        assertThat(convert("size(string_list.filter(x, x != \"a\")) == 0", SPARK))
            .isEqualTo("array_size(filter(string_list, x -> NOT (x <=> 'a'))) = 0");
        ConvertResult bound = Cel2Sql.convertParameterized(
            COMPILER.compile("size(string_list.filter(x, x != page.title + \"!\")) == 0").getAst(), options(SPARK));
        // Suite v0.23.0: the single-pass aggregate(), the predicate written (and bound) once.
        assertThat(bound.sql()).isEqualTo("array_size(aggregate(string_list, CAST(array() AS ARRAY<STRING>), "
            + "(__result__, x) -> CASE CASE WHEN concat(get_json_object(page, '$.title'), ?) IS NOT NULL THEN "
            + "NOT (x <=> concat(get_json_object(page, '$.title'), ?)) END WHEN TRUE THEN concat(__result__, array(x)) "
            + "WHEN FALSE THEN __result__ END)) = ?");
        assertThat(bound.parameters()).isEqualTo(List.of("!", "!", 0L));
    }
}
