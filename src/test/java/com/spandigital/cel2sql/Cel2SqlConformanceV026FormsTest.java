package com.spandigital.cel2sql;

import com.spandigital.cel2sql.dialect.Dialect;
import com.spandigital.cel2sql.dialect.opensearch.OpenSearchDialect;
import com.spandigital.cel2sql.dialect.postgres.PostgresDialect;
import com.spandigital.cel2sql.dialect.spark.SparkDialect;
import com.spandigital.cel2sql.error.ConversionException;
import dev.cel.common.types.ListType;
import dev.cel.common.types.SimpleType;
import dev.cel.compiler.CelCompiler;
import dev.cel.compiler.CelCompilerFactory;
import dev.cel.parser.CelStandardMacro;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Forms of the suite v0.26.0 rules that the suite's cases do not reach: the generated names of
 * iteration variables that differ only in case from a name read inside their comprehension,
 * exists_one() over a list of scalars compared with a dyn value, the Spark filter() over the
 * constant JSON-null form, and OpenSearch's refusal of two columns.
 */
class Cel2SqlConformanceV026FormsTest {

    private static final Dialect PG = new PostgresDialect();
    private static final Dialect SPARK = new SparkDialect();
    private static final Dialect OPENSEARCH = new OpenSearchDialect();

    private static final CelCompiler COMPILER = CelCompilerFactory.standardCelCompilerBuilder()
        .setStandardMacros(CelStandardMacro.STANDARD_MACROS)
        .addVar("age", SimpleType.INT)
        .addVar("age_1", SimpleType.INT)
        .addVar("name", SimpleType.STRING)
        .addVar("mark", SimpleType.STRING)
        .addVar("labels", SimpleType.DYN)
        .addVar("slots", SimpleType.DYN)
        .addVar("string_list", ListType.create(SimpleType.STRING))
        .build();

    private static final String[] ALL_VARIABLES = {"age", "age_1", "name", "mark", "labels", "slots", "string_list"};

    private static String convert(String cel, Dialect dialect, String... variables) throws Exception {
        ConvertOptions options = ConvertOptions.defaults().withDialect(dialect).withJsonVariables("labels", "slots");
        if (variables.length > 0) {
            options.withVariables(variables);
        }
        return Cel2Sql.convert(COMPILER.compile(cel).getAst(), options);
    }

    /** A variable of the environment that is not read inside the comprehension renames nothing. */
    @Test
    void unreadVariableKeepsTheName() throws Exception {
        assertThat(convert("labels.exists(AGE, AGE == \"x\")", PG, ALL_VARIABLES))
            .isEqualTo("EXISTS (SELECT 1 FROM jsonb_array_elements_text(labels) AS AGE(AGE) WHERE AGE = 'x')");
    }

    /** A declared variable takes a generated name; without declared names only the expression's count. */
    @Test
    void generatedNameSkipsDeclaredVariables() throws Exception {
        assertThat(convert("labels.exists(AGE, AGE == \"x\" || age > 40)", PG, ALL_VARIABLES))
            .isEqualTo("EXISTS (SELECT 1 FROM jsonb_array_elements_text(labels) AS AGE_2 WHERE AGE_2 = 'x' OR age > 40)");
        assertThat(convert("labels.exists(AGE, AGE == \"x\" || age > 40)", PG))
            .isEqualTo("EXISTS (SELECT 1 FROM jsonb_array_elements_text(labels) AS AGE_1 WHERE AGE_1 = 'x' OR age > 40)");
    }

    /** A comprehension inside that binds the same name hides the outer one: nothing is renamed. */
    @Test
    void innerBindingHidesTheOuterName() throws Exception {
        assertThat(convert("[\"x\"].exists(y, labels.exists(Y, labels.exists(y, y == \"b\")))", PG))
            .isEqualTo("EXISTS (SELECT 1 FROM UNNEST(ARRAY['x']) AS y WHERE EXISTS (SELECT 1 FROM "
                + "jsonb_array_elements_text(labels) AS Y(Y) WHERE EXISTS (SELECT 1 FROM "
                + "jsonb_array_elements_text(labels) AS y(y) WHERE y = 'b')))");
    }

    /** The rename reaches map() and filter() bodies, and Spark lambdas. */
    @Test
    void renameInMapAndFilter() throws Exception {
        assertThat(convert("[\"x\"].exists(Y, labels.map(y, y + Y).exists(z, z == \"a\"))", PG))
            .isEqualTo("EXISTS (SELECT 1 FROM UNNEST(ARRAY['x']) AS Y WHERE EXISTS (SELECT 1 FROM "
                + "UNNEST(ARRAY(SELECT y_1 || Y FROM jsonb_array_elements_text(labels) AS y_1)) AS z WHERE z = 'a'))");
        assertThat(convert("[\"x\"].exists(Y, labels.filter(y, y != Y).size() == 1)", SPARK))
            .isEqualTo("exists(array('x'), Y -> array_size(filter(from_json(labels, 'ARRAY<STRING>'), "
                + "y_1 -> NOT (y_1 <=> Y))) = 1)");
    }

    /** exists_one() over scalars compared with a dyn value takes the scalar subquery of elements lacking a field. */
    @Test
    void existsOneOverScalarsVersusDynValue() throws Exception {
        String p = "CASE WHEN x IS NULL OR jsonb_typeof(CASE WHEN jsonb_typeof(slots) = 'array' THEN slots->0 END) = 'null' THEN x IS NULL AND "
            + "jsonb_typeof(CASE WHEN jsonb_typeof(slots) = 'array' THEN slots->0 END) = 'null' ELSE x = CASE WHEN jsonb_typeof(slots) = 'array' THEN slots->>0 END END";
        assertThat(convert("string_list.exists_one(x, x == slots[0])", PG))
            .isEqualTo("(SELECT CASE WHEN COUNT(*) = COUNT(" + p + ") THEN COUNT(CASE WHEN " + p
                + " THEN 1 END) = 1 END FROM UNNEST(string_list) AS x)");
        // exists() at the top keeps its EXISTS form.
        assertThat(convert("string_list.exists(x, x == slots[0])", PG))
            .isEqualTo("EXISTS (SELECT 1 FROM UNNEST(string_list) AS x WHERE " + p + ")");
    }

    /**
     * The constant JSON-null form, NULL for a missing key, takes the strict aggregate() on Spark
     * (suite v0.27.0, json/json_null_filter_constant_missing_key); before v0.27.0 it kept filter().
     */
    @Test
    void sparkFilterOverConstantFormIsStrict() throws Exception {
        assertThat(convert("string_list.filter(x, slots[0] != \"a\").size() == 0", SPARK))
            .isEqualTo("array_size(aggregate(string_list, CAST(array() AS ARRAY<STRING>), (__result__, x) -> CASE "
                + "CASE WHEN is_variant_null(variant_get(parse_json(slots), '$[0]')) THEN TRUE ELSE "
                + "get_json_object(slots, '$[0]') != 'a' END WHEN TRUE THEN concat(__result__, array(x)) "
                + "WHEN FALSE THEN __result__ END)) = 0");
    }

    /** OpenSearch refuses == and != of two columns wherever they are. */
    @Test
    void openSearchRefusesTwoColumns() {
        for (String cel : new String[] {"name == mark", "age == age", "age > 1 ? name != mark : true"}) {
            assertThatThrownBy(() -> convert(cel, OPENSEARCH))
                .isInstanceOf(ConversionException.class)
                .hasMessage("Unsupported dialect feature");
        }
    }
}
