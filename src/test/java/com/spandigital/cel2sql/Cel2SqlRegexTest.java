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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
                "age > 1 AND regexp_matches(name, 'a')"),

            // PostgreSQL rewrites a class escape only outside bracket expressions, other escapes
            // and \Q...\E (conformance SPEC.md, "Rewriting regular expressions"); the suite covers
            // [\d-], [(?:] and \(?:. A ] first in the set and a [:class:] are members.
            Arguments.of("class_escape_after_bracket_first", "name.matches(\"[]\\\\d]\\\\d\")", "PostgreSQL", PG,
                "name ~ '[]\\d][[:digit:]]'"),
            Arguments.of("class_escape_after_negated_bracket_first", "name.matches(\"[^]\\\\s]\\\\s\")", "PostgreSQL", PG,
                "name ~ '[^]\\s][[:space:]]'"),
            Arguments.of("posix_class_in_bracket", "name.matches(\"[[:alpha:]\\\\w]+\\\\w\")", "PostgreSQL", PG,
                "name ~ '[[:alpha:]\\w]+[[:alnum:]_]'"),
            Arguments.of("quoted_text", "name.matches(\"\\\\Q\\\\d\\\\E\\\\d\")", "PostgreSQL", PG,
                "name ~ '\\Q\\d\\E[[:digit:]]'"),
            Arguments.of("escaped_backslash", "name.matches(\"\\\\\\\\d\")", "PostgreSQL", PG,
                "name ~ '\\\\d'"),
            Arguments.of("word_boundaries", "name.matches(\"\\\\ba\\\\B\")", "PostgreSQL", PG,
                "name ~ '\\ya\\Y'"),
            Arguments.of("non_capturing_group_kept", "name.matches(\"(?:\\\\d)+x\")", "PostgreSQL", PG,
                "name ~ '(?:[[:digit:]])+x'"),

            // The ? of (?: and (?i) opens a group, and is not a quantifier: these convert.
            Arguments.of("non_capturing_group_star", "name.matches(\"^(?:ab)*$\")", "MySQL", MYSQL,
                "name REGEXP '^(?:ab)*$'"),
            Arguments.of("non_capturing_group_case_insensitive", "name.matches(\"(?i)(?:ab)+\")", "DuckDB", DUCKDB,
                "regexp_matches(name, '(?:ab)+', 'i')"),
            Arguments.of("non_capturing_group_optional", "name.matches(\"(?:ab)?c\")", "BigQuery", BQ,
                "REGEXP_CONTAINS(name, '(?:ab)?c')")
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

    /** A quantified group that holds a quantifier is refused, a non-capturing one too. */
    @ParameterizedTest(name = "{0}")
    @org.junit.jupiter.params.provider.ValueSource(strings = {"(?:a+)+", "(?:a*)*", "((?:ab)+)+", "(?i)(?:a+)+"})
    void nestedQuantifierIsRefused(String pattern) {
        for (Dialect dialect : new Dialect[] {PG, MYSQL, DUCKDB, BQ}) {
            assertThatThrownBy(() -> Cel2Sql.convert(CelHelper.compile("name.matches(\"" + pattern + "\")"),
                    ConvertOptions.defaults().withDialect(dialect)))
                .as("%s [%s]", pattern, dialect.name())
                .isInstanceOf(com.spandigital.cel2sql.error.ConversionException.class);
        }
    }
}
