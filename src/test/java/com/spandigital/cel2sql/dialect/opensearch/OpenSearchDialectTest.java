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
        d.writeComprehensionExists(w, () -> {
            d.writeUnnest(w, writeTo("p.variants"));
            w.append(" AS v WHERE v.sku = 'A'");
        });
        assertThat(w.toString()).isEqualTo("EXISTS (SELECT * FROM p.variants AS v WHERE v.sku = 'A')");

        w.setLength(0);
        assertUnsupported(() -> d.writeComprehensionNotExists(w, writeTo("p.variants AS v WHERE NOT (v.qty > 0)")));

        w.setLength(0);
        d.writeComprehensionElement(w, "v");
        assertThat(w.toString()).isEqualTo("v");
    }

    @Test
    void jsonAccessIsDotPath() throws Exception {
        d.writeJSONFieldAccess(w, writeTo("p.metadata"), "brand", true);
        assertThat(w.toString()).isEqualTo("p.metadata.brand");

        w.setLength(0);
        d.writeJSONExistence(w, false, "brand", writeTo("p.metadata"));
        assertThat(w.toString()).isEqualTo("p.metadata.brand IS NOT NULL");

        w.setLength(0);
        d.writeJSONExtractPath(w, List.of("specs", "color"), writeTo("p.metadata"));
        assertThat(w.toString()).isEqualTo("p.metadata.specs.color IS NOT NULL");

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
        assertThat(d.maxIdentifierLength()).isZero();
    }

    @Test
    void regexPassThrough() throws Exception {
        RegexResult r = d.convertRegex("(?i)^user_\\d+$");
        assertThat(r.pattern()).isEqualTo("(?i)^user_\\d+$");
        assertThat(r.caseInsensitive()).isFalse();

        assertThatThrownBy(() -> d.convertRegex("(a+)+b")).isInstanceOf(ConversionException.class);
        assertThatThrownBy(() -> d.convertRegex("(?=x)")).isInstanceOf(ConversionException.class);
        assertThatThrownBy(() -> d.convertRegex("(?s)x")).isInstanceOf(ConversionException.class);

        d.writeRegexMatch(w, writeTo("name"), "it's", false);
        assertThat(w.toString()).isEqualTo("(name REGEXP 'it''s') = 1");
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
    @ValueSource(strings = {"host", "message", "nested", "score", "_id"})
    void validateFieldNameAccepts(String name) {
        assertThatCode(() -> d.validateFieldName(name)).doesNotThrowAnyException();
    }

    @ParameterizedTest
    @ValueSource(strings = {"select", "timestamp", "SELECT", "bad-name", "", "1abc"})
    void validateFieldNameRejects(String name) {
        assertThatThrownBy(() -> d.validateFieldName(name)).isInstanceOf(ConversionException.class);
    }

    // ===== through the converter =====

    static Stream<Arguments> conversions() {
        return Stream.of(
            Arguments.of("name == \"Alice\"", "name = 'Alice'"),
            Arguments.of("adult", "adult = true"),
            Arguments.of("!adult", "NOT adult = true"),
            Arguments.of("age > 18 && active", "age > 18 AND active = true"),
            Arguments.of("adult ? 1 : 2", "CASE WHEN adult = true THEN 1 ELSE 2 END"),
            Arguments.of("adult == true", "adult IS TRUE"),
            Arguments.of("name + \"_x\" == \"a_x\"", "CONCAT(name, '_x') = 'a_x'"),
            Arguments.of("name.contains(\"li\")", "LOCATE('li', name) > 0"),
            // The LIKE escape goes through the string literal, whose backslash is doubled, as in Go.
            Arguments.of("name.startsWith(\"a%\")", "name LIKE 'a\\\\%%'"),
            Arguments.of("name.matches(\"^a.*z$\")", "(name REGEXP '^a.*z$') = 1"),
            Arguments.of("name in [\"a\", \"b\"]", "name IN ('a', 'b')"),
            Arguments.of("age % 2 == 0", "MOD(age, 2) = 0"),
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
        "\"a\" in tags",
        "size(tags) > 0",
        "tags[0] == \"a\"",
        "b\"ab\" == b\"ab\"",
    })
    void unsupportedConversions(String cel) {
        assertThatThrownBy(() -> Cel2Sql.convert(CelHelper.compile(cel), opts -> opts.withDialect(d)))
            .isInstanceOf(ConversionException.class);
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
