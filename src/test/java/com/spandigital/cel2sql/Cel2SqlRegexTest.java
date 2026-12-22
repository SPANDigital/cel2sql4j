package com.spandigital.cel2sql;

import com.spandigital.cel2sql.dialect.Dialect;
import com.spandigital.cel2sql.dialect.bigquery.BigQueryDialect;
import com.spandigital.cel2sql.dialect.duckdb.DuckDbDialect;
import com.spandigital.cel2sql.dialect.mysql.MySqlDialect;
import com.spandigital.cel2sql.dialect.opensearch.OpenSearchDialect;
import com.spandigital.cel2sql.dialect.postgres.PostgresDialect;
import com.spandigital.cel2sql.dialect.spark.SparkDialect;
import com.spandigital.cel2sql.error.ConversionException;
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
    private static final Dialect SPARK = new SparkDialect();
    private static final Dialect OPENSEARCH = new OpenSearchDialect();

    /** Every dialect with regular expressions. */
    private static final Dialect[] REGEX_DIALECTS = {PG, MYSQL, DUCKDB, BQ, SPARK, OPENSEARCH};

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

    /** {@code name.matches("<pattern>")}, the pattern written as a CEL string literal. */
    private static String matches(String pattern) {
        return "name.matches(\"" + pattern.replace("\\", "\\\\") + "\")";
    }

    /**
     * A group holding an alternation, at its own level or in a nested group, followed by
     * {@code *}, {@code +}, {@code {n,}} or {@code {n,m}} is refused on every dialect: each
     * tries every way of splitting a run of {@code a} among the alternatives.
     */
    @ParameterizedTest(name = "{0}")
    @org.junit.jupiter.params.provider.ValueSource(strings = {
        "(a|a)*b",
        "(a|(aa))+b", "((aa)|a)+b", "(x(a|aa))+b",
        "(a|(?:aa))+b", "(?:a|(?:aa))*b", "(?:(?:aa)|a)+b",
        "(a|(?:aa)){1,}b", "(a|(aa)){1,}b", "(a|aa){2,}b", "(a|aa){2,5}b"})
    void quantifiedAlternationIsRefused(String pattern) {
        for (Dialect dialect : REGEX_DIALECTS) {
            assertThatThrownBy(() -> Cel2Sql.convert(CelHelper.compile(matches(pattern)),
                    ConvertOptions.defaults().withDialect(dialect)))
                .as("%s [%s]", pattern, dialect.name())
                .isInstanceOf(ConversionException.class)
                .satisfies(e -> assertThat(((ConversionException) e).getInternalDetails())
                    .contains("quantified alternation"));
        }
    }

    /**
     * A repeated group without an alternation, an alternation that is bounded ({@code {n}},
     * {@code ?}) or not repeated, a {@code |} outside every group, in a bracket expression or
     * after a backslash: none is a quantified alternation, and each converts on every dialect.
     */
    @ParameterizedTest(name = "{0}")
    @org.junit.jupiter.params.provider.ValueSource(strings = {
        "(?:ab)+", "(abc)+", "a+b+c+", "(a|b){3}", "(a|b)?", "(?:a|b)c+", "a|b+",
        "((a)(b))+", "([|]a)+", "(\\|a)+"})
    void boundedOrUnrepeatedAlternationConverts(String pattern) throws Exception {
        for (Dialect dialect : REGEX_DIALECTS) {
            String sql = Cel2Sql.convert(CelHelper.compile(matches(pattern)),
                ConvertOptions.defaults().withDialect(dialect));
            assertThat(sql).as("%s [%s]", pattern, dialect.name()).isNotEmpty();
        }
    }

    /**
     * A brace that opens no counted repetition ({@code {n}}, {@code {n,}}, {@code {n,m}}) is
     * literal text in RE2, not a quantifier: no quantified alternation and no nested quantifier.
     * They convert on PostgreSQL. Every other dialect first compiles the pattern with
     * java.util.regex, which refuses each of these ("Illegal repetition"), so they are not
     * converted there.
     */
    @ParameterizedTest(name = "{0}")
    @org.junit.jupiter.params.provider.ValueSource(strings = {
        "(a|b){red,blue}", "(a|b){,3}x", "(a|b){x}", "(a|b){2,x}", "(a{x}b)+", "(a+){x}"})
    void braceThatOpensNoRepetitionIsNoQuantifier(String pattern) throws Exception {
        com.spandigital.cel2sql.dialect.RegexSafety.checkReDoS(pattern);
        String sql = Cel2Sql.convert(CelHelper.compile(matches(pattern)),
            ConvertOptions.defaults().withDialect(PG));
        assertThat(sql).as(pattern).isNotEmpty();
    }
}
