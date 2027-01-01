package com.spandigital.cel2sql;

import com.spandigital.cel2sql.dialect.Dialect;
import com.spandigital.cel2sql.dialect.bigquery.BigQueryDialect;
import com.spandigital.cel2sql.dialect.duckdb.DuckDbDialect;
import com.spandigital.cel2sql.dialect.mysql.MySqlDialect;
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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Forms of the suite v0.28.0 rule that the suite's cases do not reach (SPEC.md, "Limits",
 * "Identifier length"): a loop variable is held to the dialect's alias limit (PostgreSQL 63,
 * MySQL 256, BigQuery 300, none on SQLite, DuckDB and Spark), whether or not its body reads it,
 * while a field or column name keeps the column-name checks.
 */
class Cel2SqlConformanceV028FormsTest {

    private static final Dialect PG = new PostgresDialect();
    private static final Dialect MYSQL = new MySqlDialect();
    private static final Dialect DUCKDB = new DuckDbDialect();
    private static final Dialect BIGQUERY = new BigQueryDialect();
    private static final Dialect SPARK = new SparkDialect();

    private static final CelCompiler COMPILER = CelCompilerFactory.standardCelCompilerBuilder()
        .setStandardMacros(CelStandardMacro.STANDARD_MACROS)
        .addVar("string_list", ListType.create(SimpleType.STRING))
        .addVar("doc", MapType.create(SimpleType.STRING, SimpleType.DYN))
        .addVar("c".repeat(65), SimpleType.STRING)
        .addVar("c".repeat(301), SimpleType.STRING)
        .build();

    private static String convert(String cel, Dialect dialect) throws Exception {
        return Cel2Sql.convert(COMPILER.compile(cel).getAst(),
            ConvertOptions.defaults().withDialect(dialect).withJsonVariables("doc"));
    }

    private static String name(int length) {
        return "x".repeat(length);
    }

    /** A loop variable past MySQL's 64 converts up to its alias limit, 256, and fails past it. */
    @Test
    void mysqlLoopVariableMeetsTheAliasLimit() throws Exception {
        String ok = name(256);
        assertThat(convert("string_list.exists(" + ok + ", " + ok + " == \"b\")", MYSQL)).contains(" AS " + ok + " ");
        String over = name(257);
        assertThatThrownBy(() -> convert("string_list.exists(" + over + ", " + over + " == \"b\")", MYSQL))
            .isInstanceOf(ConversionException.class).hasMessageContaining("Invalid field name");
    }

    /** The binding is checked where the body does not read it. */
    @Test
    void unreadLoopVariableIsChecked() {
        String over = name(257);
        assertThatThrownBy(() -> convert("string_list.exists(" + over + ", true)", MYSQL))
            .isInstanceOf(ConversionException.class).hasMessageContaining("Invalid field name");
        String overPg = name(64);
        assertThatThrownBy(() -> convert("string_list.exists(" + overPg + ", true)", PG))
            .isInstanceOf(ConversionException.class).hasMessageContaining("Invalid field name");
        String overBq = name(301);
        assertThatThrownBy(() -> convert("string_list.exists(" + overBq + ", true)", BIGQUERY))
            .isInstanceOf(ConversionException.class).hasMessageContaining("Invalid field name");
    }

    /** PostgreSQL and BigQuery keep their limits, 63 and 300; DuckDB and Spark have none. */
    @Test
    void otherDialects() throws Exception {
        String pg = name(63);
        assertThat(convert("string_list.exists(" + pg + ", " + pg + " == \"b\")", PG)).contains(pg);
        String bq = name(300);
        assertThat(convert("string_list.exists(" + bq + ", " + bq + " == \"b\")", BIGQUERY)).contains(bq);
        String long1 = name(1000);
        assertThat(convert("string_list.exists(" + long1 + ", " + long1 + " == \"b\")", SPARK))
            .isEqualTo("exists(string_list, " + long1 + " -> " + long1 + " = 'b')");
        assertThat(convert("string_list.exists(" + long1 + ", " + long1 + " == \"b\")", DUCKDB)).contains(long1);
    }

    /**
     * A column name keeps the column-name checks, MySQL 64 and BigQuery 300, inside a loop too;
     * Spark has none (suite v0.31.0, SPEC.md "Limits", "Column names").
     */
    @Test
    void columnNamesKeepTheColumnLimit() {
        String mysqlColumn = "c".repeat(65);
        assertThatThrownBy(() -> convert("string_list.exists(x, x == " + mysqlColumn + ")", MYSQL))
            .isInstanceOf(ConversionException.class).hasMessageContaining("Invalid field name");
        String bigqueryColumn = "c".repeat(301);
        assertThatThrownBy(() -> convert("string_list.exists(x, x == " + bigqueryColumn + ")", BIGQUERY))
            .isInstanceOf(ConversionException.class).hasMessageContaining("Invalid field name");
    }
}
