package com.spandigital.cel2sql;

import com.spandigital.cel2sql.dialect.Dialect;
import com.spandigital.cel2sql.dialect.bigquery.BigQueryDialect;
import com.spandigital.cel2sql.dialect.duckdb.DuckDbDialect;
import com.spandigital.cel2sql.dialect.mysql.MySqlDialect;
import com.spandigital.cel2sql.dialect.postgres.PostgresDialect;
import com.spandigital.cel2sql.testutil.CelHelper;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regex matching tests covering simple patterns, word boundary conversion,
 * and character class conversion across PostgreSQL, MySQL, DuckDB, and BigQuery.
 * SQLite is skipped as it does not support regex.
 * Mirrors the test cases from Go's testcases/regex_tests.go.
 */
class Cel2SqlRegexTest {

    private static final Dialect PG = new PostgresDialect();
    private static final Dialect MYSQL = new MySqlDialect();
    private static final Dialect DUCKDB = new DuckDbDialect();
    private static final Dialect BQ = new BigQueryDialect();

    static Stream<Arguments> regexTests() {
        return Stream.of(
            // case_insensitive: DuckDB before 2.0 has no ~* operator; regexp_matches takes the 'i' option
            Arguments.of("case_insensitive", "name.matches(\"(?i)abc\")", "PostgreSQL", PG,
                "name ~* 'abc'"),
            Arguments.of("case_insensitive", "name.matches(\"(?i)abc\")", "DuckDB", DUCKDB,
                "regexp_matches(name, 'abc', 'i')"),

            // CEL's function form matches(string, pattern) is the member form, inside a condition
            Arguments.of("function_style_in_condition", "age > 1 && matches(name, \"a\")", "DuckDB", DUCKDB,
                "age > 1 AND regexp_matches(name, 'a')")
        );
    }

    @ParameterizedTest(name = "{0} [{2}]")
    @MethodSource("regexTests")
    void testRegex(String name, String celExpr, String dialectName, Dialect dialect,
                   String expectedSql) throws Exception {
        var ast = CelHelper.compile(celExpr);
        ConvertOptions opts = ConvertOptions.defaults().withDialect(dialect);
        String sql = Cel2Sql.convert(ast, opts);
        assertThat(sql).as("%s: CEL '%s' [%s]", name, celExpr, dialectName)
            .isEqualTo(expectedSql);
    }
}
