package com.spandigital.cel2sql;

import com.spandigital.cel2sql.dialect.Dialect;
import com.spandigital.cel2sql.dialect.bigquery.BigQueryDialect;
import com.spandigital.cel2sql.dialect.duckdb.DuckDbDialect;
import com.spandigital.cel2sql.dialect.mysql.MySqlDialect;
import com.spandigital.cel2sql.dialect.postgres.PostgresDialect;
import com.spandigital.cel2sql.dialect.spark.SparkDialect;
import dev.cel.common.types.ListType;
import dev.cel.common.types.SimpleType;
import dev.cel.compiler.CelCompiler;
import dev.cel.compiler.CelCompilerFactory;
import dev.cel.parser.CelStandardMacro;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Forms of the suite v0.27.0 rules that the suite's cases do not reach: column names from
 * {@code withColumnAliases} counted as taken by a generated iteration variable, the truncation of
 * a long generated name to the dialect's limit, the Spark filter() and exists_one() rule for a
 * predicate that cannot be NULL where CEL fails, and == of two columns or elements at the top.
 */
class Cel2SqlConformanceV027FormsTest {

    private static final Dialect PG = new PostgresDialect();
    private static final Dialect MYSQL = new MySqlDialect();
    private static final Dialect DUCKDB = new DuckDbDialect();
    private static final Dialect BIGQUERY = new BigQueryDialect();
    private static final Dialect SPARK = new SparkDialect();

    private static final CelCompiler COMPILER = CelCompilerFactory.standardCelCompilerBuilder()
        .setStandardMacros(CelStandardMacro.STANDARD_MACROS)
        .addVar("age", SimpleType.INT)
        .addVar("name", SimpleType.STRING)
        .addVar("mark", SimpleType.STRING)
        .addVar("adult", SimpleType.BOOL)
        .addVar("labels", SimpleType.DYN)
        .addVar("string_list", ListType.create(SimpleType.STRING))
        .build();

    private static String convert(String cel, Dialect dialect, Map<String, String> aliases) throws Exception {
        ConvertOptions options = ConvertOptions.defaults().withDialect(dialect).withJsonVariables("labels")
            .withColumnAliases(aliases);
        return Cel2Sql.convert(COMPILER.compile(cel).getAst(), options);
    }

    private static String convert(String cel, Dialect dialect) throws Exception {
        return convert(cel, dialect, Map.of());
    }

    // ===== Column names (SPEC.md, "JSON lists", "Column names") =====

    /** An iteration variable equal exactly to the column name of a variable read inside is renamed. */
    @Test
    void columnNameEqualExactlyIsTaken() throws Exception {
        assertThat(convert("labels.exists(usr_name, usr_name == name)", PG, Map.of("name", "usr_name")))
            .isEqualTo("EXISTS (SELECT 1 FROM jsonb_array_elements_text(labels) AS usr_name_1 "
                + "WHERE usr_name_1 IS NOT DISTINCT FROM usr_name)");
        assertThat(convert("labels.exists(usr_name, usr_name == name)", DUCKDB, Map.of("name", "usr_name")))
            .isEqualTo("EXISTS (SELECT 1 FROM UNNEST(CAST(labels AS VARCHAR[])) AS _t(usr_name_1) "
                + "WHERE usr_name_1 IS NOT DISTINCT FROM usr_name)");
    }

    /** The column name is compared ignoring ASCII case. */
    @Test
    void columnNameEqualIgnoringCaseIsTaken() throws Exception {
        assertThat(convert("labels.exists(USR_NAME, USR_NAME == name)", PG, Map.of("name", "usr_name")))
            .isEqualTo("EXISTS (SELECT 1 FROM jsonb_array_elements_text(labels) AS USR_NAME_1 "
                + "WHERE USR_NAME_1 IS NOT DISTINCT FROM usr_name)");
    }

    /**
     * Where the column name differs, the CEL name of the variable is not renamed against; it still
     * counts as a variable's name for PostgreSQL's column list, which only names the column.
     */
    @Test
    void celNameOfAnAliasedVariableDoesNotCollide() throws Exception {
        assertThat(convert("labels.exists(NAME, NAME == name)", PG, Map.of("name", "usr_name")))
            .isEqualTo("EXISTS (SELECT 1 FROM jsonb_array_elements_text(labels) AS NAME(NAME) "
                + "WHERE NAME IS NOT DISTINCT FROM usr_name)");
        // Without the alias the two spellings collide, as in suite v0.26.0.
        assertThat(convert("labels.exists(NAME, NAME == name)", PG))
            .isEqualTo("EXISTS (SELECT 1 FROM jsonb_array_elements_text(labels) AS NAME_1 "
                + "WHERE NAME_1 IS NOT DISTINCT FROM name)");
    }

    /** A generated name is not a column name either. */
    @Test
    void generatedNameSkipsColumnNames() throws Exception {
        assertThat(convert("labels.exists(AGE, AGE == \"x\" || age > 40 || name == \"n\")", PG,
                Map.of("name", "age_1")))
            .isEqualTo("EXISTS (SELECT 1 FROM jsonb_array_elements_text(labels) AS AGE_2 "
                + "WHERE AGE_2 = 'x' OR age > 40 OR age_1 = 'n')");
    }

    /** An outer element read inside is written by its own name, not a variable's column name. */
    @Test
    void outerElementIsNotAColumnName() throws Exception {
        assertThat(convert("[\"a\"].exists(name, labels.exists(usr_name, usr_name == name))", PG,
                Map.of("name", "usr_name")))
            .isEqualTo("EXISTS (SELECT 1 FROM UNNEST(ARRAY['a']) AS name WHERE EXISTS (SELECT 1 FROM "
                + "jsonb_array_elements_text(labels) AS usr_name WHERE usr_name IS NOT DISTINCT FROM name))");
    }

    // ===== Generated-name length (SPEC.md, "JSON lists") =====

    private static final String LONG63 = "a".repeat(62) + "b";

    /** PostgreSQL truncates the base to 63 bytes with the suffix; a longer suffix shortens it more. */
    @Test
    void postgresTruncatesTheBase() throws Exception {
        String cel = "[\"x\"].exists(" + LONG63.toUpperCase() + ", labels.exists(" + LONG63 + ", " + LONG63 + " == "
            + LONG63.toUpperCase() + "))";
        String renamed = LONG63.substring(0, 61) + "_1";
        assertThat(renamed).hasSize(63);
        assertThat(convert(cel, PG)).contains("AS " + renamed + " WHERE " + renamed + " IS NOT DISTINCT FROM");
        // Other dialects keep the whole base. (MySQL's field-name check refuses a name over 64
        // characters, its limit for a column, below the 256 of an alias.)
        assertThat(convert(cel, DUCKDB)).contains("AS _t(" + LONG63 + "_1)");
        assertThat(convert(cel, BIGQUERY)).contains("AS " + LONG63 + "_1 WHERE");
    }

    /** A truncated name that is taken moves to the next suffix, on the base shortened for it. */
    @Test
    void truncatedNameMustBeFree() throws Exception {
        String taken = LONG63.substring(0, 61) + "_1";
        String cel = "[\"x\"].exists(" + LONG63.toUpperCase() + ", [\"q\"].exists(" + taken + ", labels.exists("
            + LONG63 + ", " + LONG63 + " == " + LONG63.toUpperCase() + ")))";
        assertThat(convert(cel, PG)).contains("AS " + LONG63.substring(0, 61) + "_2 WHERE");
    }

    // ===== Spark filter() and exists_one() (SPEC.md, "Comprehensions on Spark") =====

    /** == of an element and a column cannot be NULL: plain filter(), and null-safe. */
    @Test
    void sparkFilterElementAgainstColumnStaysPlain() throws Exception {
        assertThat(convert("size(string_list.filter(x, x == name)) == 1", SPARK))
            .isEqualTo("array_size(filter(string_list, x -> x <=> name)) = 1");
        assertThat(convert("size(string_list.filter(x, x != name && !(x == \"a\") || true)) == 1", SPARK))
            .startsWith("array_size(filter(string_list, x -> ");
    }

    /** A bare boolean column, and == of an element with a call, take aggregate(). */
    @Test
    void sparkFilterOtherwiseStrict() throws Exception {
        assertThat(convert("size(string_list.filter(x, adult || x == \"a\")) == 1", SPARK))
            .startsWith("array_size(aggregate(string_list, ");
        assertThat(convert("size(string_list.filter(x, x == name + \"!\")) == 1", SPARK))
            .startsWith("array_size(aggregate(string_list, ");
    }

    /** exists_one() of a predicate that cannot be NULL has no guard; otherwise it has the forall(). */
    @Test
    void sparkExistsOneGuard() throws Exception {
        assertThat(convert("string_list.exists_one(x, x == name)", SPARK))
            .isEqualTo("array_size(filter(string_list, x -> x <=> name)) = 1");
        assertThat(convert("string_list.exists_one(x, size(x) > age)", SPARK))
            .startsWith("CASE WHEN forall(string_list, x -> (");
    }

    // ===== == of two columns or elements at the top (SPEC.md, "NULL columns") =====

    /** Two elements at the top of a nested exists() are compared null-safe; a literal keeps =. */
    @Test
    void twoElementsAtTheTop() throws Exception {
        assertThat(convert("string_list.exists(x, string_list.exists(y, x == y))", PG))
            .isEqualTo("EXISTS (SELECT 1 FROM UNNEST(string_list) AS x WHERE EXISTS (SELECT 1 FROM "
                + "UNNEST(string_list) AS y WHERE x IS NOT DISTINCT FROM y))");
        assertThat(convert("string_list.exists(x, x == \"a\")", PG))
            .isEqualTo("EXISTS (SELECT 1 FROM UNNEST(string_list) AS x WHERE x = 'a')");
        assertThat(convert("name == mark && age == 1", MYSQL)).isEqualTo("name <=> mark AND age = 1");
    }
}
