package com.spandigital.cel2sql;

import com.spandigital.cel2sql.dialect.Dialect;
import com.spandigital.cel2sql.dialect.RegexSafety;
import com.spandigital.cel2sql.dialect.bigquery.BigQueryDialect;
import com.spandigital.cel2sql.dialect.duckdb.DuckDbDialect;
import com.spandigital.cel2sql.dialect.mysql.MySqlDialect;
import com.spandigital.cel2sql.dialect.opensearch.OpenSearchDialect;
import com.spandigital.cel2sql.dialect.postgres.PostgresDialect;
import com.spandigital.cel2sql.dialect.spark.SparkDialect;
import com.spandigital.cel2sql.error.ConversionException;
import com.spandigital.cel2sql.error.ErrorMessages;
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

            // PostgreSQL rewrites a class escape only outside bracket expressions and other
            // escapes (conformance SPEC.md, "Rewriting regular expressions"); the suite covers
            // [\d-], [(?:] and \(?:. A ] first in the set and a [:class:] are members.
            Arguments.of("class_escape_after_bracket_first", "name.matches(\"[]\\\\d]\\\\d\")", "PostgreSQL", PG,
                "name ~ '[]\\d][[:digit:]]'"),
            Arguments.of("class_escape_after_negated_bracket_first", "name.matches(\"[^]\\\\s]\\\\s\")", "PostgreSQL", PG,
                "name ~ '[^]\\s][[:space:]]'"),
            Arguments.of("posix_class_in_bracket", "name.matches(\"[[:alpha:]\\\\w]+\\\\w\")", "PostgreSQL", PG,
                "name ~ '[[:alpha:]\\w]+[[:alnum:]_]'"),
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

    private static void assertRefused(String pattern, Dialect... dialects) {
        for (Dialect dialect : dialects) {
            assertThatThrownBy(() -> Cel2Sql.convert(CelHelper.compile(matches(pattern)),
                    ConvertOptions.defaults().withDialect(dialect)))
                .as("%s [%s]", pattern, dialect.name())
                .isInstanceOf(ConversionException.class)
                // MySQL and BigQuery word a pattern java.util.regex rejects "Invalid regex pattern".
                .satisfies(e -> assertThat(e.getMessage()).isIn(ErrorMessages.INVALID_PATTERN, "Invalid regex pattern"));
        }
    }

    private static void assertConverts(String pattern, Dialect... dialects) throws Exception {
        for (Dialect dialect : dialects) {
            String sql = Cel2Sql.convert(CelHelper.compile(matches(pattern)),
                ConvertOptions.defaults().withDialect(dialect));
            assertThat(sql).as("%s [%s]", pattern, dialect.name()).isNotEmpty();
        }
    }

    /**
     * An inline flag group is allowed only at the start of the pattern: after an atom RE2
     * attaches a following quantifier to the atom, so {@code (a+)(?i)+b} is {@code (a+)+b}, and
     * PostgreSQL, MySQL and Java reject the pattern.
     */
    @ParameterizedTest(name = "{0}")
    @org.junit.jupiter.params.provider.ValueSource(strings = {
        "abc(?i)", "(a+)(?i)+b", "(a|aa)(?i)+b", "a(?U)b", "a(?i)b"})
    void inlineFlagGroupAfterTheStartIsRefused(String pattern) {
        assertRefused(pattern, REGEX_DIALECTS);
    }

    /**
     * Extended mode {@code (?x)} is refused on every dialect: Java and PostgreSQL ignore the
     * space in {@code (a+){1, }}, which RE2 reads as literal text, so it would hide a nested
     * quantifier there.
     */
    @ParameterizedTest(name = "{0}")
    @org.junit.jupiter.params.provider.ValueSource(strings = {
        "(?x)abc", "(?x)(a+){1, }b", "(?ix)abc", "(?x:a b)", "a(?x)"})
    void extendedModeIsRefused(String pattern) {
        for (Dialect dialect : REGEX_DIALECTS) {
            assertThatThrownBy(() -> Cel2Sql.convert(CelHelper.compile(matches(pattern)),
                    ConvertOptions.defaults().withDialect(dialect)))
                .as("%s [%s]", pattern, dialect.name())
                .isInstanceOf(ConversionException.class)
                .satisfies(e -> assertThat(((ConversionException) e).getInternalDetails())
                    .contains("extended mode"));
        }
    }

    /**
     * A flag group with white space in it, {@code (?x )}, {@code (?x :...)}, {@code (? i)} or
     * {@code (?i x)}, is refused on every dialect: Java skips the space once {@code x} is on, so
     * {@code (?x )(a+) +b} is {@code (a+)+b} on Spark and OpenSearch.
     */
    @ParameterizedTest(name = "{0}")
    @org.junit.jupiter.params.provider.ValueSource(strings = {
        "(?x )(a+) +b", "(?x :(a+) +b)", "(?ix)a", "(? i)a", "(?i x)a", "(?i :a)", "(?i\t)a"})
    void whiteSpaceOrXInAFlagGroupIsRefused(String pattern) {
        assertRefused(pattern, REGEX_DIALECTS);
    }

    /**
     * Quoted text {@code \Q...\E}, empty or not, is refused on every dialect: read as one
     * character, an empty quote hid the quantifier on the group before it, so
     * {@code (a+)\Q\E+b}, which is {@code (a+)+b}, passed.
     */
    @ParameterizedTest(name = "{0}")
    @org.junit.jupiter.params.provider.ValueSource(strings = {
        "(a+)\\Q\\E+b", "(a|aa)\\Q\\E+b", "a\\Qb\\Ec", "\\Q[\\E(a+)+]", "\\Q\\d\\E\\d", "a\\Qb", "[\\Q]\\E]"})
    void quotedTextIsRefused(String pattern) {
        for (Dialect dialect : REGEX_DIALECTS) {
            assertThatThrownBy(() -> Cel2Sql.convert(CelHelper.compile(matches(pattern)),
                    ConvertOptions.defaults().withDialect(dialect)))
                .as("%s [%s]", pattern, dialect.name())
                .isInstanceOf(ConversionException.class)
                .satisfies(e -> assertThat(e.getMessage()).isIn(ErrorMessages.INVALID_PATTERN, "Invalid regex pattern"));
        }
        assertThatThrownBy(() -> RegexSafety.checkReDoS(pattern, RegexSafety.BraceMode.LITERAL)).as(pattern)
            .isInstanceOf(ConversionException.class)
            .satisfies(e -> assertThat(((ConversionException) e).getInternalDetails()).contains("quoted text"));
    }

    /** An escaped backslash before Q is no quoted text, and a space in a group is no flag. */
    @org.junit.jupiter.api.Test
    void escapedBackslashBeforeQAndSpaceInAGroupConvert() throws Exception {
        assertConverts("\\\\Q", REGEX_DIALECTS);
        assertConverts("(?:a b)", REGEX_DIALECTS);
    }

    /**
     * A count with a leading zero or a space is literal text in RE2 and a count or an error in
     * PostgreSQL, MySQL and Java, so it is refused on every dialect.
     */
    @ParameterizedTest(name = "{0}")
    @org.junit.jupiter.params.provider.ValueSource(strings = {
        "(a|b){01,2}", "a{01}", "a{00}", "a{1,02}", "a{1, }", "a{ 1}"})
    void countWithLeadingZeroOrSpaceIsRefused(String pattern) {
        assertRefused(pattern, REGEX_DIALECTS);
    }

    /** A well-formed count, and a flag group at the start, convert on every dialect. */
    @ParameterizedTest(name = "{0}")
    @org.junit.jupiter.params.provider.ValueSource(strings = {
        "(?i)abc", "(?:ab)+", "a{3}", "a{0,10}", "a{10,}", "(a|b){3}"})
    void wellFormedCountAndLeadingFlagConvert(String pattern) throws Exception {
        assertConverts(pattern, REGEX_DIALECTS);
    }

    /**
     * A brace that opens no counted repetition and is not followed by a digit is literal text
     * in RE2 (DuckDB, BigQuery) and in PostgreSQL's ARE, and converts there, unchanged. Java
     * (Spark, OpenSearch) and ICU (MySQL) reject it ("Illegal repetition"), so it is refused.
     */
    @ParameterizedTest(name = "{0}")
    @org.junit.jupiter.params.provider.ValueSource(strings = {
        "(a{x}b)+", "(a+){x}", "(a|b){red,blue}", "(a|b){,3}x", "(a|b){x}", "a{"})
    void braceBeforeANonDigitIsLiteralOnlyWhereTheEngineReadsItSo(String pattern) throws Exception {
        assertConverts(pattern, PG, DUCKDB, BQ);
        assertThat(Cel2Sql.convert(CelHelper.compile(matches(pattern)),
            ConvertOptions.defaults().withDialect(DUCKDB))).contains(pattern);
        assertRefused(pattern, MYSQL, SPARK, OPENSEARCH);
    }

    /**
     * A brace followed by a digit that opens no well-formed count is literal text in RE2 only:
     * PostgreSQL reads it as a bound, which does not compile, as do MySQL and Java.
     */
    @ParameterizedTest(name = "{0}")
    @org.junit.jupiter.params.provider.ValueSource(strings = {"(a|b){2,x}", "a{2", "a{1,2,3}"})
    void braceBeforeADigitIsLiteralOnlyInRe2(String pattern) throws Exception {
        assertConverts(pattern, DUCKDB, BQ);
        assertRefused(pattern, PG, MYSQL, SPARK, OPENSEARCH);
    }

    /** Each brace mode of {@link RegexSafety#checkReDoS(String, RegexSafety.BraceMode)}. */
    @org.junit.jupiter.api.Test
    void braceModes() throws Exception {
        for (String p : new String[] {"(a{x}b)+", "(a+){x}", "(a|b){red,blue}", "a{"}) {
            RegexSafety.checkReDoS(p, RegexSafety.BraceMode.LITERAL);
            RegexSafety.checkReDoS(p, RegexSafety.BraceMode.LITERAL_BEFORE_NON_DIGIT);
            assertThatThrownBy(() -> RegexSafety.checkReDoS(p, RegexSafety.BraceMode.COUNT_ONLY)).as(p)
                .isInstanceOf(ConversionException.class);
        }
        for (String p : new String[] {"(a|b){2,x}", "a{2"}) {
            RegexSafety.checkReDoS(p, RegexSafety.BraceMode.LITERAL);
            assertThatThrownBy(() -> RegexSafety.checkReDoS(p, RegexSafety.BraceMode.LITERAL_BEFORE_NON_DIGIT))
                .as(p).isInstanceOf(ConversionException.class);
        }
        for (RegexSafety.BraceMode mode : RegexSafety.BraceMode.values()) {
            RegexSafety.checkReDoS("a{3}b{0,10}c{2,}", mode);
            RegexSafety.checkReDoS("a\\{01,2}[{]x", mode); // an escaped brace, a brace in a set
            assertThatThrownBy(() -> RegexSafety.checkReDoS("(a|b){01,2}", mode)).as("%s", mode)
                .isInstanceOf(ConversionException.class);
        }
        assertThat(RegexSafety.escapeLiteralBraces("(a{x}b)+a{3}\\{[{]")).isEqualTo("(a\\{x}b)+a{3}\\{[{]");
    }

    /**
     * A pattern that does not compile as RE2 is refused on every dialect, whatever its engine
     * (SPEC.md, "Regular expression safety", rule 9): constructs that java.util.regex, ICU or
     * PostgreSQL have and RE2 does not, beyond the suite's backreference and nested class. A
     * backslash and a digit 1 to 9 is refused even where RE2 reads an octal escape, \12.
     */
    @ParameterizedTest(name = "{0}")
    @org.junit.jupiter.params.provider.ValueSource(strings = {
        "a\\12", "[\\1]", "a++b", "a?+b", "a{2}+b", "a{2}{3}", "a**", "(?>ab)c", "a\\Z", "\\Gab",
        "(?<n>a)\\k<n>", "a\\R", "[[:foo:]]", "a{1001}", "\\p{Klingon}", "a\\C", "[z-a]", "(?d)ab",
        "(?U)ab", "(?#c)ab", "a)", "(a"})
    void patternThatIsNotRe2IsRefused(String pattern) {
        assertRefused(pattern, REGEX_DIALECTS);
    }

    /**
     * RE2 constructs that java.util.regex reads otherwise, or not at all, convert where nothing
     * else refuses them: a [ and && in a set are members on PostgreSQL, DuckDB and BigQuery,
     * \\p{Greek} and \\pL are classes, and an octal escape \\0 is NUL.
     */
    @org.junit.jupiter.api.Test
    void re2ConstructsConvert() throws Exception {
        assertConverts("^[[(]", PG, DUCKDB, BQ);
        assertConverts("^[a&&b]", PG, DUCKDB, BQ);
        assertConverts("^[[:alpha:][:^digit:]]", PG, DUCKDB, BQ);
        assertConverts("\\p{Greek}\\pL", DUCKDB, BQ);
        assertConverts("a\\0b", DUCKDB, BQ);
        assertConverts("a*?b{2,3}?", REGEX_DIALECTS);
    }

    /**
     * On MySQL, Spark and OpenSearch a [ in a set, a POSIX class among them, or && is refused,
     * as ICU and Java read a nested class or an intersection (rule 8); an escaped \\[ or a single
     * & converts.
     */
    @org.junit.jupiter.api.Test
    void nestedSetSyntaxIsRefusedWhereTheEngineNestsSets() throws Exception {
        for (String p : new String[] {"^[[(]", "[^a[]", "[[:alpha:]]", "[a&&b]", "[]&&]"}) {
            assertRefused(p, MYSQL, SPARK, OPENSEARCH);
        }
        assertConverts("^[\\[(]", REGEX_DIALECTS);
        assertConverts("^[a&b]", REGEX_DIALECTS);
        assertConverts("^[a\\&&b]", PG, DUCKDB, BQ);
    }
}
