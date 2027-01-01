package com.spandigital.cel2sql;

import com.spandigital.cel2sql.dialect.Dialect;
import com.spandigital.cel2sql.dialect.duckdb.DuckDbDialect;
import com.spandigital.cel2sql.dialect.postgres.PostgresDialect;
import com.spandigital.cel2sql.dialect.spark.SparkDialect;
import com.spandigital.cel2sql.error.ConversionException;
import dev.cel.common.types.ListType;
import dev.cel.common.types.MapType;
import dev.cel.common.types.SimpleType;
import dev.cel.compiler.CelCompiler;
import dev.cel.compiler.CelCompilerFactory;
import dev.cel.parser.CelStandardMacro;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Forms of the suite v0.25.0 rules that the suite's cases do not reach: the variable names
 * counted as taken without {@code withVariables} (SPEC.md, "Environments", "Variable names"),
 * names compared without regard to ASCII case, a JSON value beside other operands that may fail,
 * and the output limit where such an operand is written twice.
 */
class Cel2SqlConformanceV025FormsTest {

    private static final Dialect PG = new PostgresDialect();

    private static final CelCompiler COMPILER = CelCompilerFactory.standardCelCompilerBuilder()
        .setStandardMacros(CelStandardMacro.STANDARD_MACROS)
        .addVar("age", SimpleType.INT)
        .addVar("name", SimpleType.STRING)
        .addVar("page", MapType.create(SimpleType.STRING, SimpleType.STRING))
        .addVar("labels", SimpleType.DYN)
        .addVar("slots", SimpleType.DYN)
        .addVar("string_list", ListType.create(SimpleType.STRING))
        .build();

    private static final String[] ALL_VARIABLES = {"age", "name", "page", "labels", "slots", "string_list"};

    private static String convert(String cel, Dialect dialect, String... variables) throws Exception {
        ConvertOptions options = ConvertOptions.defaults().withDialect(dialect)
            .withJsonVariables("page", "labels", "slots");
        if (variables.length > 0) {
            options.withVariables(variables);
        }
        return Cel2Sql.convert(COMPILER.compile(cel).getAst(), options);
    }

    /**
     * Without declared names only the expression's own names count as taken: the variables it
     * uses and its enclosing iteration variables, not a JSON variable or a variable it does not
     * use. With them, every declared variable counts.
     */
    @Test
    void variableNamesWithoutWithVariables() throws Exception {
        assertThat(convert("labels.exists(age, age == \"x\")", PG))
            .isEqualTo("EXISTS (SELECT 1 FROM jsonb_array_elements_text(labels) AS age WHERE age = 'x')");
        assertThat(convert("labels.exists(age, age == \"x\")", PG, ALL_VARIABLES))
            .isEqualTo("EXISTS (SELECT 1 FROM jsonb_array_elements_text(labels) AS age(age) WHERE age = 'x')");
        // A JSON variable the expression does not use.
        assertThat(convert("labels.exists(page, page == \"x\")", PG))
            .isEqualTo("EXISTS (SELECT 1 FROM jsonb_array_elements_text(labels) AS page WHERE page = 'x')");
        assertThat(convert("labels.exists(page, page == \"x\")", PG, ALL_VARIABLES))
            .isEqualTo("EXISTS (SELECT 1 FROM jsonb_array_elements_text(labels) AS page(page) WHERE page = 'x')");
        // A variable the expression uses, and an enclosing iteration variable, in another case.
        assertThat(convert("age > 1 && labels.exists(AGE, AGE == \"x\")", PG))
            .isEqualTo("age > 1 AND EXISTS (SELECT 1 FROM jsonb_array_elements_text(labels) AS AGE(AGE) WHERE AGE = 'x')");
        assertThat(convert("[\"o\"].exists(X, labels.exists(x, x == \"z\"))", PG))
            .isEqualTo("EXISTS (SELECT 1 FROM UNNEST(ARRAY['o']) AS X WHERE EXISTS (SELECT 1 FROM "
                + "jsonb_array_elements_text(labels) AS x(x) WHERE x = 'z'))");
    }

    /** Only A to Z fold: the Kelvin sign and dotted capital I are other names. */
    @Test
    void namesFoldAsciiOnly() {
        assertThat(Converter.asciiLower("__RESULT__")).isEqualTo("__result__");
        assertThat(Converter.asciiLower("Age_1")).isEqualTo("age_1");
        assertThat(Converter.asciiLower("\u212A")).isEqualTo("\u212A");
        assertThat(Converter.asciiLower("\u0130d")).isEqualTo("\u0130d");
    }

    /**
     * Beside a JSON value, an operand that is never null but may fail (arithmetic, a concatenation,
     * an index) is tested as present in the null branch; == at the top keeps its form.
     */
    @Test
    void besideAnOperandThatMayFail() throws Exception {
        assertThat(convert("slots[0] != age + 1", PG)).isEqualTo("CASE WHEN jsonb_typeof(CASE WHEN jsonb_typeof(slots) = 'array' THEN slots->0 END) = 'null' AND "
            + "age + 1 IS NOT NULL THEN TRUE ELSE (CASE WHEN jsonb_typeof(slots) = 'array' THEN slots->>0 END)::numeric != age + 1 END");
        assertThat(convert("slots[0] != name + \"x\"", PG)).isEqualTo("CASE WHEN jsonb_typeof(CASE WHEN jsonb_typeof(slots) = 'array' THEN slots->0 END) = 'null' AND "
            + "name || 'x' IS NOT NULL THEN TRUE ELSE CASE WHEN jsonb_typeof(slots) = 'array' THEN slots->>0 END != name || 'x' END");
        assertThat(convert("!(slots[0] == string_list[0])", PG)).isEqualTo("NOT (CASE WHEN jsonb_typeof(CASE WHEN jsonb_typeof(slots) = 'array' THEN slots->0 END) = "
            + "'null' AND string_list[1] IS NOT NULL THEN FALSE ELSE CASE WHEN jsonb_typeof(slots) = 'array' THEN slots->>0 END = string_list[1] END)");
        assertThat(convert("slots[0] == age + 1", PG)).isEqualTo("(CASE WHEN jsonb_typeof(slots) = 'array' THEN slots->>0 END)::numeric = age + 1");
        assertThat(convert("slots[0] != age + 1", new DuckDbDialect())).isEqualTo("CASE WHEN json_type(slots->0) = "
            + "'NULL' AND age + 1 IS NOT NULL THEN TRUE ELSE (slots->>0)::DOUBLE != age + 1 END");
    }

    /**
     * The element of a list of scalars beside a JSON value, and a JSON list element beside a
     * column on Spark, take the form for two values that can be null (SPEC.md, "Not covered").
     */
    @Test
    void twoValuesThatCanBeNull() throws Exception {
        assertThat(convert("string_list.exists(s, s == slots[0])", PG))
            .isEqualTo("EXISTS (SELECT 1 FROM UNNEST(string_list) AS s WHERE CASE WHEN s IS NULL OR "
                + "jsonb_typeof(CASE WHEN jsonb_typeof(slots) = 'array' THEN slots->0 END) = 'null' THEN s IS NULL AND jsonb_typeof(CASE WHEN jsonb_typeof(slots) = 'array' THEN slots->0 END) = 'null' "
                + "ELSE s = CASE WHEN jsonb_typeof(slots) = 'array' THEN slots->>0 END END)");
        assertThat(convert("slots[0] == name", new SparkDialect()))
            .isEqualTo("CASE WHEN schema_of_variant(variant_get(parse_json(slots), '$[0]')) = 'VOID' OR name IS NULL "
                + "THEN schema_of_variant(variant_get(parse_json(slots), '$[0]')) = 'VOID' AND name IS NULL "
                + "ELSE get_json_object(slots, '$[0]') = name END");
    }

    /**
     * An operand that may fail is written twice, so a chain of them doubles the output at each
     * step; the output limit is checked as it grows and stops it at once.
     */
    @Test
    @Timeout(10)
    void operandWrittenTwiceStopsAtTheOutputLimit() {
        String cel = "slots[0] != \"leaf\"";
        for (int i = 0; i < 40; i++) {
            cel = "slots[0] != (" + cel + " ? \"a\" : \"b\")";
        }
        String deep = cel;
        assertThatThrownBy(() -> convert(deep, PG))
            .isInstanceOfSatisfying(ConversionException.class,
                e -> assertThat(e.getInternalDetails()).contains("output length exceeds maximum"));
    }
}
