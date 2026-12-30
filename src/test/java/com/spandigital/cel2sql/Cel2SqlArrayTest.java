package com.spandigital.cel2sql;

import com.spandigital.cel2sql.dialect.Dialect;
import com.spandigital.cel2sql.dialect.bigquery.BigQueryDialect;
import com.spandigital.cel2sql.dialect.duckdb.DuckDbDialect;
import com.spandigital.cel2sql.dialect.mysql.MySqlDialect;
import com.spandigital.cel2sql.dialect.postgres.PostgresDialect;
import com.spandigital.cel2sql.dialect.sqlite.SqliteDialect;
import com.spandigital.cel2sql.testutil.CelHelper;
import com.spandigital.cel2sql.dialect.spark.SparkDialect;
import com.spandigital.cel2sql.error.ConversionException;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Array/list tests covering list indexing, size, and the IN operator across
 * supported dialects. MySQL/SQLite are skipped for array indexing and size
 * (no native array support). IN-list is tested across all 5 dialects.
 * Mirrors the test cases from Go's testcases/array_tests.go.
 */
class Cel2SqlArrayTest {

    private static final Dialect PG = new PostgresDialect();
    private static final Dialect MYSQL = new MySqlDialect();
    private static final Dialect SQLITE = new SqliteDialect();
    private static final Dialect DUCKDB = new DuckDbDialect();
    private static final Dialect BQ = new BigQueryDialect();

    static Stream<Arguments> arrayTests() {
        return Stream.of(
            // size_list: BigQuery (PostgreSQL and DuckDB are in the conformance suite)
            Arguments.of("size_list", "size(string_list)", "BigQuery", BQ,
                "ARRAY_LENGTH(string_list)"),

            // size_list_var_method: array size via .size() method
            Arguments.of("size_list_var_method", "string_list.size()", "PostgreSQL", PG,
                "CARDINALITY(string_list)"),
            Arguments.of("size_list_var_method", "string_list.size()", "DuckDB", DUCKDB,
                "array_length(string_list)"),
            Arguments.of("size_list_var_method", "string_list.size()", "BigQuery", BQ,
                "ARRAY_LENGTH(string_list)")
        );
    }

    @ParameterizedTest(name = "{0} [{2}]")
    @MethodSource("arrayTests")
    void testArray(String name, String celExpr, String dialectName, Dialect dialect,
                   String expectedSql) throws Exception {
        var ast = CelHelper.compile(celExpr);
        ConvertOptions opts = ConvertOptions.defaults().withDialect(dialect);
        String sql = Cel2Sql.convert(ast, opts);
        assertThat(sql).as("%s: CEL '%s' [%s]", name, celExpr, dialectName)
            .isEqualTo(expectedSql);
    }

    static Stream<Arguments> invalidConstantIndexes() {
        List<Dialect> dialects = List.of(PG, MYSQL, SQLITE, DUCKDB, BQ, new SparkDialect());
        return Stream.of("string_list[-1] == \"a\"", "string_list[-9223372036854775808] == \"a\"",
                "string_list[9223372036854775807] == \"a\"", "[1, 2, 3][-1] == 1")
            .flatMap(cel -> dialects.stream().map(d -> Arguments.of(cel, d)));
    }

    /**
     * CEL has no element at a negative index, and the largest int has no 1-based equivalent:
     * a constant index of either kind is rejected on every dialect, inline and parameterized.
     */
    @ParameterizedTest(name = "{0} [{1}]")
    @MethodSource("invalidConstantIndexes")
    void invalidConstantIndexIsRejected(String celExpr, Dialect dialect) {
        var ast = CelHelper.compile(celExpr);
        ConvertOptions opts = ConvertOptions.defaults().withDialect(dialect);
        assertThatThrownBy(() -> Cel2Sql.convert(ast, opts))
            .isInstanceOf(ConversionException.class)
            .hasMessage("Invalid function arguments");
        assertThatThrownBy(() -> Cel2Sql.convertParameterized(ast, opts))
            .isInstanceOf(ConversionException.class);
    }

    /** The largest index that is still valid on every dialect converts. */
    @ParameterizedTest(name = "{0}")
    @MethodSource("validLargeIndexes")
    void largeValidIndexConverts(String dialectName, Dialect dialect, String expected) throws Exception {
        var ast = CelHelper.compile("string_list[9223372036854775806] == \"a\"");
        assertThat(Cel2Sql.convert(ast, ConvertOptions.defaults().withDialect(dialect))).isEqualTo(expected);
    }

    /**
     * The list being indexed is parenthesized when it is an operator expression, on every
     * dialect, and on PostgreSQL also when it is anything but a variable or a field
     * ({@code ARRAY[1, 2][1]} does not parse there).
     */
    @ParameterizedTest(name = "{0} [{1}]")
    @MethodSource("indexOperands")
    void indexOperandParentheses(String celExpr, String dialectName, Dialect dialect, String expected) throws Exception {
        var ast = CelHelper.compile(celExpr);
        assertThat(Cel2Sql.convert(ast, ConvertOptions.defaults().withDialect(dialect))).isEqualTo(expected);
    }

    static Stream<Arguments> indexOperands() {
        return Stream.of(
            Arguments.of("string_list[0] == \"a\"", "PostgreSQL", PG, "string_list[1] = 'a'"),
            Arguments.of("string_list[age] == \"a\"", "PostgreSQL", PG, "string_list[age + 1] = 'a'"),
            Arguments.of("[1, 2][0] == 1", "PostgreSQL", PG, "(ARRAY[1, 2])[1] = 1"),
            Arguments.of("(string_list + [\"b\"])[0] == \"a\"", "PostgreSQL", PG,
                "(CASE WHEN string_list IS NOT NULL THEN string_list || ARRAY['b'] END)[1] = 'a'"),
            Arguments.of("[1, 2][0] == 1", "DuckDB", DUCKDB, "[1, 2][1] = 1"),
            Arguments.of("(string_list + [\"b\"])[0] == \"a\"", "DuckDB", DUCKDB,
                "(string_list || ['b'])[1] = 'a'"),
            Arguments.of("(string_list + [\"b\"])[0] == \"a\"", "BigQuery", BQ,
                "(string_list || ['b'])[SAFE_OFFSET(0)] = 'a'"));
    }

    static Stream<Arguments> validLargeIndexes() {
        return Stream.of(
            Arguments.of("PostgreSQL", PG, "string_list[9223372036854775807] = 'a'"),
            Arguments.of("DuckDB", DUCKDB, "string_list[9223372036854775807] = 'a'"),
            Arguments.of("BigQuery", BQ, "string_list[SAFE_OFFSET(9223372036854775806)] = 'a'"));
    }
}
