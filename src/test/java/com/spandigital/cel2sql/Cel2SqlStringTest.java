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
 * String size tests across all 5 SQL dialects. startsWith, endsWith, contains and
 * size of a string literal are covered by the conformance suite (conformance/cases/strings.yaml).
 */
class Cel2SqlStringTest {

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

    private static Stream<Arguments> sizeOfString(String name, String celExpr, String operand) {
        return Stream.of(
            Arguments.of(name, celExpr, "PostgreSQL", PG, "LENGTH(" + operand + ")"),
            Arguments.of(name, celExpr, "MySQL", MYSQL, "CHAR_LENGTH(" + operand + ")"),
            Arguments.of(name, celExpr, "SQLite", SQLITE, "LENGTH(" + operand + ")"),
            Arguments.of(name, celExpr, "DuckDB", DUCKDB, "LENGTH(" + operand + ")"),
            Arguments.of(name, celExpr, "BigQuery", BQ, "LENGTH(" + operand + ")")
        );
    }

    static Stream<Arguments> stringTests() {
        return Stream.of(
            // size of a string: LENGTH, except on MySQL, where LENGTH counts bytes
            sizeOfString("size_string_var", "name.size()", "name"),
            sizeOfString("size_string_global", "size(name)", "name")
        ).flatMap(s -> s);
    }

    @ParameterizedTest(name = "{0} [{2}]")
    @MethodSource("stringTests")
    void testString(String name, String celExpr, String dialectName, Dialect dialect,
                    String expectedSql) throws Exception {
        var ast = CelHelper.compile(celExpr);
        ConvertOptions opts = ConvertOptions.defaults().withDialect(dialect);
        String sql = Cel2Sql.convert(ast, opts);
        assertThat(sql).as("%s: CEL '%s' [%s]", name, celExpr, dialectName)
            .isEqualTo(expectedSql);
    }
}
