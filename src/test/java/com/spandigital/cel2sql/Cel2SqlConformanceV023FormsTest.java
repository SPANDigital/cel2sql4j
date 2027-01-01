package com.spandigital.cel2sql;

import com.spandigital.cel2sql.dialect.Dialect;
import com.spandigital.cel2sql.dialect.bigquery.BigQueryDialect;
import com.spandigital.cel2sql.dialect.duckdb.DuckDbDialect;
import com.spandigital.cel2sql.dialect.mysql.MySqlDialect;
import com.spandigital.cel2sql.dialect.opensearch.OpenSearchDialect;
import com.spandigital.cel2sql.dialect.postgres.PostgresDialect;
import com.spandigital.cel2sql.dialect.spark.SparkDialect;
import com.spandigital.cel2sql.dialect.sqlite.SqliteDialect;
import com.spandigital.cel2sql.error.ConversionException;
import dev.cel.common.CelAbstractSyntaxTree;
import dev.cel.common.types.ListType;
import dev.cel.common.types.MapType;
import dev.cel.common.types.SimpleType;
import dev.cel.compiler.CelCompiler;
import dev.cel.compiler.CelCompilerFactory;
import dev.cel.parser.CelStandardMacro;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Forms of the suite v0.23.0 rules that the suite's cases do not reach: limits on a small stack,
 * the output limit in the parameterized conversion, linear growth of nested Spark filters, and
 * JSON lists of numbers, dyn JSON variables and MySQL string list indexes in other places.
 */
class Cel2SqlConformanceV023FormsTest {

    private static final List<Dialect> ALL = List.of(new PostgresDialect(), new MySqlDialect(), new SqliteDialect(),
        new DuckDbDialect(), new BigQueryDialect(), new SparkDialect(), new OpenSearchDialect());
    private static final Dialect PG = ALL.get(0);
    private static final Dialect MYSQL = ALL.get(1);
    private static final Dialect DUCKDB = ALL.get(3);
    private static final Dialect BQ = ALL.get(4);
    private static final Dialect SPARK = ALL.get(5);

    private static final CelCompiler COMPILER = CelCompilerFactory.standardCelCompilerBuilder()
        .setStandardMacros(CelStandardMacro.STANDARD_MACROS)
        .addVar("age", SimpleType.INT)
        .addVar("name", SimpleType.STRING)
        .addVar("page", MapType.create(SimpleType.STRING, SimpleType.STRING))
        .addVar("labels", SimpleType.DYN)
        .addVar("ranks", SimpleType.DYN)
        .addVar("nums_doc", MapType.create(SimpleType.STRING, ListType.create(SimpleType.INT)))
        .addVar("string_list", ListType.create(SimpleType.STRING))
        .addVar("int_list", ListType.create(SimpleType.INT))
        .build();

    private static ConvertOptions options(Dialect dialect) {
        return ConvertOptions.defaults().withDialect(dialect).withJsonVariables("page", "labels", "ranks", "nums_doc");
    }

    private static String convert(String cel, Dialect dialect) throws Exception {
        return Cel2Sql.convert(COMPILER.compile(cel).getAst(), options(dialect));
    }

    private static String nested(String open, String leaf, String close, int depth) {
        StringBuilder sb = new StringBuilder();
        for (int i = depth; i > 0; i--) {
            sb.append(open.replace("#", Integer.toString(i)));
        }
        sb.append(leaf);
        for (int i = 0; i < depth; i++) {
            sb.append(close);
        }
        return sb.toString();
    }

    /**
     * Runs {@code body} in a thread with a 512 KiB stack, half the JVM's default of 1 MiB, and
     * returns what it threw, or null. A StackOverflowError would show the conversion is not bounded
     * by the depth limit. (Measured: 200 deep fails with the limit on every dialect from 320 KiB.)
     */
    private static Throwable onSmallStack(ThrowingRunnable body) throws InterruptedException {
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        Thread t = new Thread(null, () -> {
            try {
                body.run();
            } catch (Throwable e) {
                thrown.set(e);
            }
        }, "small-stack", 512 * 1024);
        t.start();
        t.join();
        return thrown.get();
    }

    @FunctionalInterface
    private interface ThrowingRunnable {
        void run() throws Exception;
    }

    /** 200 deep fails with the depth limit on every dialect, in both conversions, on a small stack. */
    @Test
    void deepNestingFailsWithTheLimitOnASmallStack() throws Exception {
        List<String> shapes = List.of(
            nested("(", "age", " + 1)", 200) + " > 0",
            nested("(age > # ? ", "age", " : 0)", 200) + " > 0",
            "\"x\" in " + nested("(age > # ? ", "string_list", " : string_list)", 200));
        for (String cel : shapes) {
            CelAbstractSyntaxTree ast = COMPILER.compile(cel).getAst();
            for (Dialect d : ALL) {
                Throwable inline = onSmallStack(() -> Cel2Sql.convert(ast, options(d)));
                Throwable bound = onSmallStack(() -> Cel2Sql.convertParameterized(ast, options(d)));
                for (Throwable e : new Throwable[] {inline, bound}) {
                    assertThat(e).as(d.name() + ": " + cel.substring(0, 20)).isInstanceOf(ConversionException.class);
                    assertThat(((ConversionException) e).getInternalDetails()).as(d.name().toString())
                        .contains("maximum recursion depth");
                }
            }
        }
    }

    /** 40 deep converts on a small stack. */
    @Test
    void moderateNestingConvertsOnASmallStack() throws Exception {
        CelAbstractSyntaxTree ast = COMPILER.compile(nested("(age > # ? ", "age", " : 0)", 40) + " > 0").getAst();
        for (Dialect d : ALL) {
            assertThat(onSmallStack(() -> Cel2Sql.convert(ast, options(d)))).as(d.name().toString()).isNull();
        }
    }

    /** The output limit counts bound values in the parameterized conversion, and the last term. */
    @Test
    void outputLimitHoldsForBothConversions() throws Exception {
        CelAbstractSyntaxTree ast = COMPILER.compile("name == \"" + "a".repeat(70_000) + "\"").getAst();
        for (Dialect d : ALL) {
            assertThatThrownBy(() -> Cel2Sql.convert(ast, options(d))).isInstanceOf(ConversionException.class);
            assertThatThrownBy(() -> Cel2Sql.convertParameterized(ast, options(d)))
                .isInstanceOf(ConversionException.class);
        }
        // Under the limit, and with a raised limit, it converts.
        CelAbstractSyntaxTree small = COMPILER.compile("name == \"" + "a".repeat(1_000) + "\"").getAst();
        assertThat(Cel2Sql.convertParameterized(small, options(PG)).sql()).isEqualTo("name = $1");
        assertThat(Cel2Sql.convertParameterized(ast, options(PG).withMaxOutputLength(100_000)).sql())
            .isEqualTo("name = $1");
    }

    /** Nested Spark filters whose predicates can fail grow linearly: each level writes its list once. */
    @Test
    void nestedSparkFiltersGrowLinearly() throws Exception {
        String cel = "string_list";
        int previous = 0;
        int previousGrowth = 0;
        // Three levels, the comprehension depth limit: the third adds as much as the second.
        for (int level = 1; level <= 3; level++) {
            cel = cel + ".filter(x" + level + ", x" + level + " != page.title)";
            int length = convert("size(" + cel + ") == 0", SPARK).length();
            int growth = length - previous;
            if (level > 2) {
                assertThat(growth).as("level " + level).isEqualTo(previousGrowth);
            }
            previousGrowth = growth;
            previous = length;
        }
        assertThat(convert("size(" + cel + ") == 0", SPARK)).doesNotContain("forall(");
    }

    /** A dyn JSON variable compared through an index, in other comparisons. */
    @Test
    void dynJsonListElementsInComparisons() throws Exception {
        assertThat(convert("ranks[1] < age", PG)).isEqualTo("(CASE WHEN jsonb_typeof(ranks) = 'array' THEN ranks->>1 END)::numeric < age");
        // A dyn element beside a column: two values that can be null (suite v0.25.0).
        // A trailing index reads only an array on MySQL (SPEC.md, "An index reads only a list", v0.34.0).
        String g = "CASE WHEN JSON_TYPE(labels) = 'ARRAY' THEN ";
        assertThat(convert("labels[1] == name", MYSQL)).isEqualTo("CASE WHEN JSON_TYPE(" + g + "labels->'$[1]' END) = 'NULL'"
            + " OR name IS NULL THEN JSON_TYPE(" + g + "labels->'$[1]' END) = 'NULL' AND name IS NULL ELSE "
            + g + "labels->>'$[1]' END = name END");
        assertThat(convert("ranks[0] > 2", BQ)).isEqualTo("CAST(JSON_VALUE(ranks, '$[0]') AS FLOAT64) > 2");
        assertThat(convert("labels.exists(l, l == \"x\")", DUCKDB))
            .isEqualTo("EXISTS (SELECT 1 FROM UNNEST(CAST(labels AS VARCHAR[])) AS _t(l) WHERE l = 'x')");
        assertThatThrownBy(() -> convert("size(labels + [\"x\"]) == 1", PG)).isInstanceOf(ConversionException.class);
    }

    /** A typed JSON list of ints is a native array of BIGINT for membership on the four dialects. */
    @Test
    void typedJsonIntListMembership() throws Exception {
        assertThat(convert("age in nums_doc.nums", PG))
            .isEqualTo("age = ANY(CAST(ARRAY(SELECT jsonb_array_elements_text(nums_doc->'nums')) AS BIGINT[]))");
        assertThat(convert("age in nums_doc.nums", SPARK))
            .isEqualTo("array_contains(from_json(get_json_object(nums_doc, '$.nums'), 'ARRAY<BIGINT>'), age)");
        // JSON_ARRAY(NULL) is [null], which would find a JSON null: a column sought is tested by MEMBER OF
        // (suite v0.34.0 review, "a NULL column sought is FALSE").
        assertThat(convert("age in nums_doc.nums", MYSQL)).isEqualTo("COALESCE(age MEMBER OF(nums_doc->'$.nums'), "
            + "CASE WHEN nums_doc->'$.nums' IS NOT NULL THEN FALSE END)");
    }

    /** MySQL: an element of a list of strings is text; of a list of ints it keeps JSON_EXTRACT. */
    @Test
    void mysqlListIndexes() throws Exception {
        assertThat(convert("string_list[age] == name", MYSQL))
            .isEqualTo("JSON_UNQUOTE(JSON_EXTRACT(string_list, CONCAT('$[', age, ']'))) = name");
        assertThat(convert("[\"a\", \"b\"][0] == name", MYSQL))
            .isEqualTo("JSON_UNQUOTE(JSON_EXTRACT(JSON_ARRAY('a', 'b'), '$[0]')) = name");
        assertThat(convert("int_list[0] == age", MYSQL)).isEqualTo("JSON_EXTRACT(int_list, '$[0]') = age");
    }
}
