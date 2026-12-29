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
 * Operator tests covering logical AND/OR, arithmetic, parenthesization,
 * and string concatenation across all 5 SQL dialects.
 * Mirrors the test cases from Go's testcases/operator_tests.go.
 */
class Cel2SqlOperatorTest {

    private static final Dialect PG = new PostgresDialect();
    private static final Dialect MYSQL = new MySqlDialect();
    private static final Dialect SQLITE = new SqliteDialect();
    private static final Dialect DUCKDB = new DuckDbDialect();
    private static final Dialect BQ = new BigQueryDialect();

    private static Stream<Arguments> allDialects(String name, String celExpr, String sql) {
        return Stream.of(
            Arguments.of(name, celExpr, "PostgreSQL", PG, sql),
            Arguments.of(name, celExpr, "MySQL", MYSQL, sql),
            Arguments.of(name, celExpr, "SQLite", SQLITE, sql),
            Arguments.of(name, celExpr, "DuckDB", DUCKDB, sql),
            Arguments.of(name, celExpr, "BigQuery", BQ, sql)
        );
    }

    private static Stream<Arguments> allDialectsBut(String except, String name, String celExpr, String sql) {
        return allDialects(name, celExpr, sql).filter(a -> !except.equals(a.get()[2]));
    }

    static Stream<Arguments> operatorTests() {
        return Stream.of(
            allDialects("parenthesized_and_inside_or",
                "(age >= 10 && name == \"a\") || name == \"b\"",
                "age >= 10 AND name = 'a' OR name = 'b'"),
            // CEL's parser nests a chain of 5 or more && (or ||) on the right as well as the
            // left; AND and OR are associative, so neither side is parenthesized.
            allDialects("and_chain_of_five",
                "age > 1 && age > 2 && age > 3 && age > 4 && age > 5",
                "age > 1 AND age > 2 AND age > 3 AND age > 4 AND age > 5"),
            allDialects("or_chain_of_five",
                "age == 1 || age == 2 || age == 3 || age == 4 || age == 5",
                "age = 1 OR age = 2 OR age = 3 OR age = 4 OR age = 5"),
            allDialects("and_grouped_on_the_right", "age > 1 && (age > 2 && age > 3)",
                "age > 1 AND age > 2 AND age > 3"),
            // Subtraction is not associative: a right-hand difference keeps its parentheses.
            allDialects("subtraction_grouped_on_the_right", "age - (age - 1) == 1",
                "age - (age - 1) = 1"),
            allDialects("subtraction", "10 - 5 == 5", "10 - 5 = 5"),
            allDialects("multiplication", "3 * 4 == 12", "3 * 4 = 12"),
            // Integer division truncates toward zero: / where it does, DIV on MySQL, // on DuckDB,
            // DIV(a, b) on BigQuery (suite SPEC.md, "Integer division").
            Stream.of(
                Arguments.of("division", "10 / 2 == 5", "PostgreSQL", PG, "10 / 2 = 5"),
                Arguments.of("division", "10 / 2 == 5", "MySQL", MYSQL, "10 DIV 2 = 5"),
                Arguments.of("division", "10 / 2 == 5", "SQLite", SQLITE, "10 / 2 = 5"),
                Arguments.of("division", "10 / 2 == 5", "DuckDB", DUCKDB, "10 // 2 = 5"),
                Arguments.of("division", "10 / 2 == 5", "BigQuery", BQ, "DIV(10, 2) = 5")),
            allDialects("double_division", "height / 2.0 == 0.8", "height / 2.0 = 0.8"),
            // % is MOD(x, y) on every dialect but OpenSearch (BigQuery has no % operator). The
            // operands are arguments, without parentheses of their own; the call keeps the
            // parentheses it would have beside %: redundant, but valid.
            allDialectsBut("SQLite", "modulo", "5 % 3 == 2", "MOD(5, 3) = 2"),
            allDialectsBut("SQLite", "modulo_nested", "(age + 1) % 3 == 2 * (age % 2)",
                "MOD(age + 1, 3) = 2 * (MOD(age, 2))"),
            // SQLite's MOD() is a REAL, wrong above 2^53: % is its operator, which takes two
            // INTEGERs, operands parenthesized as for / (suite SPEC.md, "Integer division").
            Stream.of(Arguments.of("modulo", "5 % 3 == 2", "SQLite", SQLITE, "5 % 3 = 2"),
                Arguments.of("modulo_nested", "(age + 1) % 3 == 2 * (age % 2)", "SQLite", SQLITE,
                    "(age + 1) % 3 = 2 * (age % 2)"))
        ).flatMap(s -> s);
    }

    @ParameterizedTest(name = "{0} [{2}]")
    @MethodSource("operatorTests")
    void testOperator(String name, String celExpr, String dialectName, Dialect dialect,
                      String expectedSql) throws Exception {
        var ast = CelHelper.compile(celExpr);
        ConvertOptions opts = ConvertOptions.defaults().withDialect(dialect);
        String sql = Cel2Sql.convert(ast, opts);
        assertThat(sql).as("%s: CEL '%s' [%s]", name, celExpr, dialectName)
            .isEqualTo(expectedSql);
    }
}
