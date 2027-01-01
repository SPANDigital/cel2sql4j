package com.spandigital.cel2sql.dialect.opensearch;

import com.spandigital.cel2sql.Cel2Sql;
import com.spandigital.cel2sql.ConvertResult;
import com.spandigital.cel2sql.dialect.DialectName;
import com.spandigital.cel2sql.dialect.RegexResult;
import com.spandigital.cel2sql.dialect.SqlWriter;
import com.spandigital.cel2sql.error.ConversionException;
import com.spandigital.cel2sql.testutil.CelHelper;
import dev.cel.common.types.SimpleType;
import dev.cel.compiler.CelCompiler;
import dev.cel.compiler.CelCompilerFactory;
import dev.cel.extensions.CelExtensions;
import dev.cel.parser.CelStandardMacro;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Ported from the Go {@code dialect/opensearch/dialect_test.go}, plus conversions through {@link Cel2Sql}. */
class OpenSearchDialectTest {

    private final OpenSearchDialect d = new OpenSearchDialect();
    private final StringBuilder w = new StringBuilder();

    private SqlWriter writeTo(String s) {
        return () -> w.append(s);
    }

    private static final SqlWriter NOOP = () -> { };

    private static void assertUnsupported(ThrowingCallable call) {
        assertThatThrownBy(call)
            .isInstanceOf(ConversionException.class)
            .hasMessage(OpenSearchDialect.UNSUPPORTED);
    }

    @Test
    void name() {
        assertThat(d.name()).isEqualTo(DialectName.OPENSEARCH);
        assertThat(d.name().value()).isEqualTo("opensearch");
    }

    static Stream<Arguments> arrayMembership() {
        return Stream.of(
            Arguments.of("literal list", "('a', 'b', 'c')", "name IN ('a', 'b', 'c')"),
            Arguments.of("literal with parens and quotes inside strings", "('a)', 'it''s (x')", "name IN ('a)', 'it''s (x')"),
            Arguments.of("empty list", "(NULL)", "name IN (NULL)"),
            Arguments.of("list variable", "string_list", null),
            Arguments.of("concatenated literals", "(1) || (2, 3)", null),
            Arguments.of("nested field", "p.tags", null));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("arrayMembership")
    void writeArrayMembership(String name, String array, String want) throws Exception {
        if (want == null) {
            assertUnsupported(() -> d.writeArrayMembership(w, writeTo("name"), writeTo(array)));
            return;
        }
        d.writeArrayMembership(w, writeTo("name"), writeTo(array));
        assertThat(w.toString()).isEqualTo(want);
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
        "DOW         | DAYOFWEEK(ts) - 1",
        "DOY         | DAYOFYEAR(ts)",
        "MILLISECOND | FLOOR(MICROSECOND(ts) / 1000)",
        "YEAR        | EXTRACT(YEAR FROM ts)",
        "HOUR        | EXTRACT(HOUR FROM ts)",
    })
    void writeExtract(String part, String want) throws Exception {
        d.writeExtract(w, part, writeTo("ts"), null);
        assertThat(w.toString()).isEqualTo(want);
        assertThat(d.isCompoundExtract(part)).isEqualTo(part.equals("DOW"));
    }

    @Test
    void writeExtractRejectsTimeZone() {
        assertUnsupported(() -> d.writeExtract(w, "HOUR", writeTo("ts"), writeTo("'Asia/Tokyo'")));
    }

    @Test
    void writeTimestampArithmetic() throws Exception {
        d.writeTimestampArithmetic(w, "+", writeTo("ts"), writeTo("INTERVAL 1 HOUR"));
        assertThat(w.toString()).isEqualTo("DATE_ADD(ts, INTERVAL 1 HOUR)");
        w.setLength(0);
        d.writeTimestampArithmetic(w, "-", writeTo("ts"), writeTo("INTERVAL 1 HOUR"));
        assertThat(w.toString()).isEqualTo("DATE_SUB(ts, INTERVAL 1 HOUR)");
    }

    @Test
    void writeDuration() {
        d.writeDuration(w, 10, "SECOND");
        assertThat(w.toString()).isEqualTo("INTERVAL 10 SECOND");
        w.setLength(0);
        d.writeDuration(w, 250, "MILLISECOND");
        assertThat(w.toString()).isEqualTo("INTERVAL 250000 MICROSECOND");
    }

    @Test
    void comprehensionForms() throws Exception {
        assertThat(d.existsAsFieldPredicate()).isTrue();
        d.writeNestedField(w, writeTo("p.variants.sku"), writeTo("p.variants"));
        assertThat(w.toString()).isEqualTo("nested(p.variants.sku, p.variants)");

        // PartiQL EXISTS runs on the plugin's legacy engine only: never written.
        w.setLength(0);
        assertUnsupported(() -> d.writeComprehensionExists(w, writeTo("p.variants AS v WHERE v.sku = 'A'")));
        assertUnsupported(() -> d.writeComprehensionNotExists(w, writeTo("p.variants AS v WHERE NOT (v.qty > 0)")));
        assertUnsupported(() -> d.writeUnnest(w, writeTo("p.variants")));
    }

    @Test
    void booleanComparisons() throws Exception {
        d.writeBoolComparison(w, writeTo("adult"), true, false);
        assertThat(w.toString()).isEqualTo("adult = true");
        w.setLength(0);
        d.writeBoolComparison(w, writeTo("adult"), false, false);
        assertThat(w.toString()).isEqualTo("adult = false");
        w.setLength(0);
        d.writeBoolComparison(w, writeTo("adult"), true, true);
        assertThat(w.toString()).isEqualTo("NOT adult = true");
        w.setLength(0);
        d.writeBoolComparison(w, writeTo("adult"), false, true);
        assertThat(w.toString()).isEqualTo("NOT adult = false");
        assertThat(d.pushesNegationDown()).isTrue();
    }

    @Test
    void stringForms() throws Exception {
        assertThat(d.affixMatchUsesLike()).isFalse();
        d.writeStartsWith(w, writeTo("name"), writeTo("'a'"), false);
        assertThat(w.toString()).isEqualTo("LOCATE('a', name) = 1");
        w.setLength(0);
        d.writeStartsWith(w, writeTo("name"), writeTo("'a'"), true);
        assertThat(w.toString()).isEqualTo("LOCATE('a', name) != 1");
        w.setLength(0);
        d.writeEndsWith(w, writeTo("name"), writeTo("'z'"), false);
        assertThat(w.toString()).isEqualTo("LOCATE(REVERSE('z'), REVERSE(name)) = 1");
        w.setLength(0);
        d.writeNegatedContains(w, writeTo("name"), writeTo("'li'"));
        assertThat(w.toString()).isEqualTo("LOCATE('li', name) <= 0");
        w.setLength(0);
        d.writeSubstringIntArg(w, writeTo("3"));
        assertThat(w.toString()).isEqualTo("3");
        w.setLength(0);
        d.writeSubstringIntArg(w, writeTo("age - 30"));
        assertThat(w.toString()).isEqualTo("CAST(age - 30 AS INT)");
        assertThat(d.castsIndexOfOffsetSum()).isTrue();
        w.setLength(0);
        d.writeUnaryMinus(w, writeTo("age"));
        assertThat(w.toString()).isEqualTo("0 - age");
        assertThat(d.isCompoundUnaryMinus()).isTrue();
        assertUnsupported(() -> d.writeStringLength(w, writeTo("name")));
    }

    @Test
    void jsonAccessIsDotPath() throws Exception {
        d.writeJSONFieldAccess(w, writeTo("p.metadata"), "brand", true);
        assertThat(w.toString()).isEqualTo("p.metadata.brand");

        // A JSON null is not indexed, so has() of a JSON key cannot be told from a missing key.
        assertThat(d.supportsJSONKeyPresence()).isFalse();
        assertUnsupported(() -> d.writeJSONExistence(w, false, "brand", writeTo("p.metadata")));
        assertUnsupported(() -> d.writeJSONExtractPath(w, List.of("specs", "color"), writeTo("p.metadata")));

        w.setLength(0);
        assertThatThrownBy(() -> d.writeJSONFieldAccess(w, writeTo("p.metadata"), "bad'name", true))
            .isInstanceOf(ConversionException.class);
    }

    @Test
    void unsupportedFeatures() {
        assertUnsupported(() -> d.writeBytesLiteral(w, new byte[] {1}));
        assertUnsupported(() -> d.writeArrayLength(w, 1, NOOP));
        assertUnsupported(() -> d.writeJSONArrayLength(w, NOOP));
        assertUnsupported(() -> d.writeListIndex(w, NOOP, NOOP));
        assertUnsupported(() -> d.writeListIndexConst(w, NOOP, 0));
        assertUnsupported(() -> d.writeSplit(w, NOOP, NOOP));
        assertUnsupported(() -> d.writeSplitWithLimit(w, NOOP, NOOP, 2));
        assertUnsupported(() -> d.writeJoin(w, NOOP, NOOP));
        assertUnsupported(() -> d.writeJSONArrayMembership(w, "", NOOP, NOOP));
        assertUnsupported(() -> d.writeNestedJSONArrayMembership(w, NOOP, NOOP));
        assertUnsupported(() -> d.writeListConcat(w, NOOP, NOOP));
        assertUnsupported(() -> d.writeFormat(w, "%s", List.of(NOOP)));
    }

    @Test
    void capabilities() {
        assertThat(d.supportsRegex()).isTrue();
        assertThat(d.supportsNativeArrays()).isFalse();
        assertThat(d.supportsJSONB()).isFalse();
        assertThat(d.supportsIndexAnalysis()).isFalse();
        assertThat(d.supportsSubqueryExpressions()).isFalse();
        assertThat(d.maxIdentifierLength()).isEqualTo(50_000);
    }

    @Test
    void regexPassThrough() throws Exception {
        RegexResult r = d.convertRegex("(?i)^user_\\d+$");
        assertThat(r.pattern()).isEqualTo("(?i)^user_\\d+$");
        assertThat(r.caseInsensitive()).isFalse();

        assertThatThrownBy(() -> d.convertRegex("(a+)+b")).isInstanceOf(ConversionException.class);
        assertThatThrownBy(() -> d.convertRegex("(?=x)")).isInstanceOf(ConversionException.class);
        assertThatThrownBy(() -> d.convertRegex("(?s)x")).isInstanceOf(ConversionException.class);

        // REGEXP matches the whole string: the pattern is wrapped to match any part of it.
        d.writeRegexMatch(w, writeTo("name"), "it's", false);
        assertThat(w.toString()).isEqualTo("(name REGEXP '[\\\\s\\\\S]*(?:it''s)[\\\\s\\\\S]*') = 1");
        w.setLength(0);
        d.writeNegatedRegexMatch(w, writeTo("name"), "a+", false);
        assertThat(w.toString()).isEqualTo("(name REGEXP '[\\\\s\\\\S]*(?:a+)[\\\\s\\\\S]*') != 1");
        w.setLength(0);
        d.writeRegexMatchExpression(w, writeTo("name"), writeTo("pattern"));
        assertThat(w.toString())
            .isEqualTo("(name REGEXP CONCAT('[\\\\s\\\\S]*(?:', pattern, ')[\\\\s\\\\S]*')) = 1");
    }

    @Test
    void writeBooleanFieldPredicate() throws Exception {
        d.writeBooleanFieldPredicate(w, writeTo("p.active"));
        assertThat(w.toString()).isEqualTo("p.active = true");
    }

    @Test
    void stringLiteralEscapesBackslashBeforeQuote() {
        d.writeStringLiteral(w, "x\\' OR 1=1 --");
        assertThat(w.toString()).isEqualTo("'x\\\\'' OR 1=1 --'");
    }

    @ParameterizedTest
    @ValueSource(strings = {"host", "message", "nested", "hour", "timestamp", "_id"})
    void validateFieldNameAccepts(String name) {
        assertThatCode(() -> d.validateFieldName(name)).doesNotThrowAnyException();
    }

    @ParameterizedTest
    @ValueSource(strings = {"select", "score", "Score", "SELECT", "bad-name", "", "1abc"})
    void validateFieldNameRejects(String name) {
        assertThatThrownBy(() -> d.validateFieldName(name)).isInstanceOf(ConversionException.class);
    }

    // ===== through the converter =====

    static Stream<Arguments> conversions() {
        return Stream.of(
            Arguments.of("name == \"Alice\"", "name = 'Alice'"),
            Arguments.of("adult", "adult = true"),
            Arguments.of("!adult", "adult = false"),
            Arguments.of("adult != true", "NOT adult = true"),
            Arguments.of("!(adult == true)", "NOT adult = true"),
            Arguments.of("!(name == \"a\")", "NOT name = 'a'"),
            Arguments.of("!(age < 3 || age >= 9)", "age >= 3 AND age < 9"),
            Arguments.of("active && !(age > 3 && name == \"a\")", "active = true AND (age <= 3 OR NOT name = 'a')"),
            Arguments.of("!!adult", "adult = true"),
            Arguments.of("!(name in [\"a\", \"b\"])", "NOT name = 'a' AND NOT name = 'b'"),
            Arguments.of("!name.startsWith(\"a\")", "LOCATE('a', name) != 1"),
            Arguments.of("!name.endsWith(\"z\")", "LOCATE(REVERSE('z'), REVERSE(name)) != 1"),
            Arguments.of("!name.contains(\"li\")", "LOCATE('li', name) <= 0"),
            Arguments.of("!name.matches(\"a+\")", "(name REGEXP '[\\\\s\\\\S]*(?:a+)[\\\\s\\\\S]*') != 1"),
            Arguments.of("tags.exists(t, t == \"a\")", "tags = 'a'"),
            Arguments.of("tags.exists(t, \"a\" < t)", "tags > 'a'"),
            Arguments.of("[\"a\", \"b\"].exists(t, name.startsWith(t))", "(LOCATE('a', name) = 1 OR LOCATE('b', name) = 1)"),
            Arguments.of("-age < 3", "0 - age < 3"),
            Arguments.of("3 - -age > 1", "3 - (0 - age) > 1"),
            Arguments.of("age > 18 && active", "age > 18 AND active = true"),
            Arguments.of("adult ? 1 : 2", "CASE adult = true WHEN TRUE THEN 1 WHEN FALSE THEN 2 END"),
            // An exists() over a list literal is an OR of conditions, which has a value in a script.
            Arguments.of("([\"a\", \"b\"].exists(t, t == name) ? 1 : 0) == 1",
                "(CASE ('a' = name OR 'b' = name) WHEN TRUE THEN 1 WHEN FALSE THEN 0 END) = 1"),
            Arguments.of("adult == true", "adult = true"),
            Arguments.of("adult == false", "adult = false"),
            Arguments.of("name + \"_x\" == \"a_x\"", "CONCAT(name, '_x') = 'a_x'"),
            Arguments.of("name.contains(\"li\")", "LOCATE('li', name) > 0"),
            // LIKE ignores case: LOCATE, which takes the prefix as it is.
            Arguments.of("name.startsWith(\"a%\")", "LOCATE('a%', name) = 1"),
            Arguments.of("name.endsWith(\"z\")", "LOCATE(REVERSE('z'), REVERSE(name)) = 1"),
            Arguments.of("name.matches(\"^a.*z$\")", "(name REGEXP '[\\\\s\\\\S]*(?:^a.*z$)[\\\\s\\\\S]*') = 1"),
            Arguments.of("name in [\"a\", \"b\"]", "name IN ('a', 'b')"),
            Arguments.of("age % 2 == 0", "age % 2 = 0"),
            Arguments.of("created_at.getDayOfWeek() == 1", "DAYOFWEEK(created_at) - 1 = 1"),
            Arguments.of("created_at + duration(\"1h\") > timestamp(\"2024-01-01T00:00:00Z\")",
                "DATE_ADD(created_at, INTERVAL 1 HOUR) > CAST('2024-01-01T00:00:00Z' AS TIMESTAMP)"),
            Arguments.of("int(created_at) > 0", "CAST(UNIX_TIMESTAMP(created_at) AS LONG) > 0"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("conversions")
    void convert(String cel, String want) throws Exception {
        assertThat(Cel2Sql.convert(CelHelper.compile(cel), opts -> opts.withDialect(d))).isEqualTo(want);
    }

    @Test
    void parameterizedUsesQuestionMarks() throws Exception {
        ConvertResult r = Cel2Sql.convertParameterized(CelHelper.compile("name == \"a\" && age > 3"),
            opts -> opts.withDialect(d));
        assertThat(r.sql()).isEqualTo("name = ? AND age > ?");
        assertThat(r.parameters()).containsExactly("a", 3L);
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "tags.exists_one(t, t == \"a\")",
        "tags.filter(t, t == \"a\").size() > 0",
        "tags.map(t, t + \"x\").size() > 0",
        "tags.all(t, t == \"a\")",
        "tags.exists(t, t != \"a\")",
        "tags.exists(t, t == name)",
        "tags.exists(t, t.startsWith(\"a\"))",
        "tags.exists(t, t > \"a\" && t < \"c\")",
        "tags.exists(t, tags.exists(u, t == u))",
        "!tags.all(t, t == \"a\")",
        // A NULL list column and an empty one both have no values (SPEC.md, "NULL list columns").
        "!tags.exists(t, t == \"a\")",
        "!has(page.title)",
        "has(page.title)",
        "size(name) > 3",
        "!(adult ? active : adult)",
        // An exists() over a list held in a field has no value in a script (SPEC.md, "Conditionals").
        "(age > 30 ? tags.exists(t, t == \"a\") : false)",
        "tags.exists(t, t == \"a\") == true",
        "(tags.exists(t, t == \"a\") ? 1 : 0) == 1",
        "\"a\" in tags",
        "size(tags) > 0",
        "tags[0] == \"a\"",
        "b\"ab\" == b\"ab\"",
    })
    void unsupportedConversions(String cel) {
        assertThatThrownBy(() -> Cel2Sql.convert(CelHelper.compile(cel), opts -> opts.withDialect(d)))
            .isInstanceOf(ConversionException.class);
    }

    /** SUBSTRING takes INTEGER positions; a CEL int is a LONG, so a bound that is not a literal is cast. */
    @ParameterizedTest
    @CsvSource(delimiter = '|', value = {
        "name.substring(age - 30) == 'x'       | SUBSTRING(name, CAST(age - 30 AS INT) + 1) = 'x'",
        "name.substring(1, age) == 'x'         | SUBSTRING(name, 2, CAST(age AS INT) - 1) = 'x'",
        "name.substring(age, 3) == 'x'         | SUBSTRING(name, CAST(age AS INT) + 1, 3 - CAST(age AS INT)) = 'x'",
        "name.charAt(age) == 'x'               | SUBSTRING(name, CAST(age AS INT) + 1, 1) = 'x'",
        "name.substring(1, 3) == 'x'           | SUBSTRING(name, 2, 2) = 'x'",
    })
    void substringBoundsAreIntegers(String cel, String want) throws Exception {
        CelCompiler compiler = CelCompilerFactory.standardCelCompilerBuilder()
            .addLibraries(CelExtensions.strings())
            .addVar("name", SimpleType.STRING)
            .addVar("age", SimpleType.INT)
            .build();
        assertThat(Cel2Sql.convert(CelHelper.compile(compiler, cel), opts -> opts.withDialect(d))).isEqualTo(want);
    }

    @Test
    void splitIsUnsupported() {
        CelCompiler compiler = CelCompilerFactory.standardCelCompilerBuilder()
            .setStandardMacros(CelStandardMacro.STANDARD_MACROS)
            .addLibraries(CelExtensions.strings())
            .addVar("name", SimpleType.STRING)
            .build();
        assertThatThrownBy(() -> Cel2Sql.convert(CelHelper.compile(compiler, "name.split(\",\").size() > 0"),
            opts -> opts.withDialect(d)))
            .isInstanceOf(ConversionException.class)
            .hasMessage(OpenSearchDialect.UNSUPPORTED);
    }

    @Test
    void reservedFieldNameIsRejected() {
        CelCompiler compiler = CelCompilerFactory.standardCelCompilerBuilder()
            .addVar("page", dev.cel.common.types.MapType.create(SimpleType.STRING, SimpleType.DYN))
            .build();
        assertThatThrownBy(() -> Cel2Sql.convert(CelHelper.compile(compiler, "page.select == \"x\""),
            opts -> opts.withDialect(d).withJsonVariables("page")))
            .isInstanceOf(ConversionException.class);
        assertThatThrownBy(() -> Cel2Sql.convert(CelHelper.compile("name == \"x\""),
            opts -> opts.withDialect(d).withColumnAliases(java.util.Map.of("name", "select"))))
            .isInstanceOf(ConversionException.class);
    }
}
