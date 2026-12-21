package com.spandigital.cel2sql;

import com.spandigital.cel2sql.dialect.Dialect;
import com.spandigital.cel2sql.dialect.bigquery.BigQueryDialect;
import com.spandigital.cel2sql.dialect.duckdb.DuckDbDialect;
import com.spandigital.cel2sql.dialect.mysql.MySqlDialect;
import com.spandigital.cel2sql.dialect.postgres.PostgresDialect;
import com.spandigital.cel2sql.dialect.sqlite.SqliteDialect;
import com.spandigital.cel2sql.testutil.CelHelper;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Comprehension tests covering all(), exists(), exists_one(), filter(), and map()
 * macros on lists across PostgreSQL, MySQL, SQLite, DuckDB, and BigQuery.
 * Mirrors the test cases from Go's testcases/comprehension_tests.go.
 */
class Cel2SqlComprehensionTest {

    private static final Dialect PG = new PostgresDialect();
    private static final Dialect MYSQL = new MySqlDialect();
    private static final Dialect SQLITE = new SqliteDialect();
    private static final Dialect DUCKDB = new DuckDbDialect();
    private static final Dialect BQ = new BigQueryDialect();

    static Stream<Arguments> comprehensionTests() {
        return Stream.of(
            // The conformance suite asserts every dialect but MySQL for filter() and map() on their
            // own (conformance/cases/comprehensions.yaml). The element is the value column of the
            // JSON_TABLE row.
            Arguments.of("filter", "string_list.filter(x, x != \"bad\")", "MySQL", MYSQL,
                "(SELECT JSON_ARRAYAGG(x.value) FROM JSON_TABLE(string_list, '$[*]' COLUMNS(value TEXT PATH '$')) AS x WHERE NOT (x.value <=> 'bad'))"),
            Arguments.of("map_transform", "string_list.map(x, x + \"_suffix\")", "MySQL", MYSQL,
                "(SELECT JSON_ARRAYAGG(CONCAT(x.value, '_suffix')) FROM JSON_TABLE(string_list, '$[*]' COLUMNS(value TEXT PATH '$')) AS x)"),

            // A map() or filter() that is the range of another comprehension is a derived table on
            // MySQL, which cannot pass a subquery referring to the outer row to JSON_TABLE; two
            // levels deep, each one's rows are the value column of the next.
            Arguments.of("map_of_filter_exists",
                "string_list.filter(x, x != \"bad\").map(y, y + \"!\").exists(z, z == \"good!\")", "MySQL", MYSQL,
                "(SELECT COUNT(*) FROM (SELECT CONCAT(y.value, '!') AS value FROM (SELECT x.value AS value FROM JSON_TABLE(string_list, '$[*]' COLUMNS(value TEXT PATH '$')) AS x WHERE NOT (x.value <=> 'bad')) AS y) AS z WHERE z.value = 'good!') > 0"),
            Arguments.of("map_of_filter_exists",
                "string_list.filter(x, x != \"bad\").map(y, y + \"!\").exists(z, z == \"good!\")", "PostgreSQL", PG,
                "EXISTS (SELECT 1 FROM UNNEST(ARRAY(SELECT y || '!' FROM UNNEST(ARRAY(SELECT x FROM UNNEST(string_list) AS x WHERE x IS DISTINCT FROM 'bad')) AS y)) AS z WHERE z = 'good!')")
        );
    }

    @ParameterizedTest(name = "{0} [{2}]")
    @MethodSource("comprehensionTests")
    void testComprehension(String name, String celExpr, String dialectName, Dialect dialect,
                           String expectedSql) throws Exception {
        var ast = CelHelper.compile(celExpr);
        ConvertOptions opts = ConvertOptions.defaults().withDialect(dialect);
        String sql = Cel2Sql.convert(ast, opts);
        assertThat(sql).as("%s: CEL '%s' [%s]", name, celExpr, dialectName)
            .isEqualTo(expectedSql);
    }
}
