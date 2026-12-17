package com.spandigital.cel2sql;

import com.spandigital.cel2sql.dialect.Dialect;
import com.spandigital.cel2sql.dialect.bigquery.BigQueryDialect;
import com.spandigital.cel2sql.dialect.duckdb.DuckDbDialect;
import com.spandigital.cel2sql.dialect.mysql.MySqlDialect;
import com.spandigital.cel2sql.dialect.postgres.PostgresDialect;
import com.spandigital.cel2sql.dialect.spark.SparkDialect;
import com.spandigital.cel2sql.dialect.sqlite.SqliteDialect;
import com.spandigital.cel2sql.error.ConversionException;
import dev.cel.common.CelFunctionDecl;
import dev.cel.common.CelOverloadDecl;
import dev.cel.common.types.ListType;
import dev.cel.common.types.SimpleType;
import dev.cel.compiler.CelCompiler;
import dev.cel.compiler.CelCompilerFactory;
import dev.cel.extensions.CelExtensions;
import dev.cel.parser.CelStandardMacro;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Conversions where a dialect's SQL does not mean what the plain form would suggest:
 * booleans cast to int and to string, the length of a string in characters, and timestamp
 * accessors that take a time zone.
 */
class Cel2SqlDialectSemanticsTest {

    private static final Dialect PG = new PostgresDialect();
    private static final Dialect MYSQL = new MySqlDialect();
    private static final Dialect SQLITE = new SqliteDialect();
    private static final Dialect DUCKDB = new DuckDbDialect();
    private static final Dialect BQ = new BigQueryDialect();
    private static final Dialect SPARK = new SparkDialect();

    /** Variables of each type involved, the strings extension, and the cast int(bool). */
    private static final CelCompiler COMPILER = CelCompilerFactory.standardCelCompilerBuilder()
        .setStandardMacros(CelStandardMacro.STANDARD_MACROS)
        .addVar("name", SimpleType.STRING)
        .addVar("suffix", SimpleType.STRING)
        .addVar("age", SimpleType.INT)
        .addVar("height", SimpleType.DOUBLE)
        .addVar("adult", SimpleType.BOOL)
        .addVar("active", SimpleType.BOOL)
        .addVar("data", SimpleType.BYTES)
        .addVar("tags", ListType.create(SimpleType.STRING))
        .addVar("created_at", SimpleType.TIMESTAMP)
        .addVar("zone", SimpleType.STRING)
        .addLibraries(CelExtensions.strings())
        .addFunctionDeclarations(CelFunctionDecl.newFunctionDeclaration("int",
            CelOverloadDecl.newGlobalOverload("int_from_bool", SimpleType.INT, SimpleType.BOOL)))
        .build();

    private static String convert(String cel, Dialect dialect) throws Exception {
        return Cel2Sql.convert(COMPILER.compile(cel).getAst(), ConvertOptions.defaults().withDialect(dialect));
    }

    private static Arguments c(String cel, String dialectName, Dialect dialect, String sql) {
        return Arguments.of(cel, dialectName, dialect, sql);
    }

    // ===== int(bool) =====

    static Stream<Arguments> boolToInt() {
        return Stream.of(
            // PostgreSQL cannot cast boolean to bigint; it can to integer.
            c("int(true) == 1", "PostgreSQL", PG, "CAST(TRUE AS INTEGER) = 1"),
            c("int(adult) == 1", "PostgreSQL", PG, "CAST(adult AS INTEGER) = 1"),
            c("int(age > 18) == 1", "PostgreSQL", PG, "CAST(age > 18 AS INTEGER) = 1"),
            c("int(adult && active) == 0", "PostgreSQL", PG, "CAST(adult AND active AS INTEGER) = 0"),
            c("int(adult) + age > 18", "PostgreSQL", PG, "CAST(adult AS INTEGER) + age > 18"),
            // Every other source type keeps the 64-bit type on PostgreSQL.
            c("int(name) == 1", "PostgreSQL", PG, "CAST(name AS BIGINT) = 1"),
            c("int(\"42\") == 42", "PostgreSQL", PG, "CAST('42' AS BIGINT) = 42"),
            c("int(height) == 1", "PostgreSQL", PG, "CAST(height AS BIGINT) = 1"),
            c("int(created_at) > 0", "PostgreSQL", PG, "EXTRACT(EPOCH FROM created_at)::bigint > 0"),
            // The other dialects cast a boolean to their integer type as before.
            c("int(adult) == 1", "MySQL", MYSQL, "CAST(adult AS SIGNED) = 1"),
            c("int(adult) == 1", "SQLite", SQLITE, "CAST(adult AS INTEGER) = 1"),
            c("int(adult) == 1", "DuckDB", DUCKDB, "CAST(adult AS BIGINT) = 1"),
            c("int(adult) == 1", "BigQuery", BQ, "CAST(adult AS INT64) = 1"),
            c("int(adult) == 1", "Spark", SPARK, "CAST(adult AS BIGINT) = 1"));
    }

    @ParameterizedTest(name = "{0} [{1}]")
    @MethodSource("boolToInt")
    void boolToInt(String cel, String dialectName, Dialect dialect, String expected) throws Exception {
        assertThat(convert(cel, dialect)).as("CEL '%s' [%s]", cel, dialectName).isEqualTo(expected);
    }

    // ===== string(bool) =====

    static Stream<Arguments> boolToString() {
        return Stream.of(
            // MySQL and SQLite have no boolean type: a cast would give '1' or '0'. A literal
            // cannot be NULL and takes the short form.
            c("string(true) == \"true\"", "MySQL", MYSQL, "CASE WHEN TRUE THEN 'true' ELSE 'false' END = 'true'"),
            c("string(false) == \"false\"", "MySQL", MYSQL, "CASE WHEN FALSE THEN 'true' ELSE 'false' END = 'false'"),
            c("string(true) == \"true\"", "SQLite", SQLITE, "CASE WHEN TRUE THEN 'true' ELSE 'false' END = 'true'"),
            // Anything else can be NULL, and NULL must stay NULL: there is no ELSE.
            c("string(adult) == \"true\"", "MySQL", MYSQL,
                "CASE WHEN adult THEN 'true' WHEN NOT adult THEN 'false' END = 'true'"),
            c("string(adult) == \"false\"", "MySQL", MYSQL,
                "CASE WHEN adult THEN 'true' WHEN NOT adult THEN 'false' END = 'false'"),
            c("string(adult) == \"true\"", "SQLite", SQLITE,
                "CASE WHEN adult THEN 'true' WHEN NOT adult THEN 'false' END = 'true'"),
            // The negation is parenthesized where NOT would otherwise bind to part of it.
            c("string(age > 18) == \"false\"", "MySQL", MYSQL,
                "CASE WHEN age > 18 THEN 'true' WHEN NOT (age > 18) THEN 'false' END = 'false'"),
            c("string(adult || active) == \"true\"", "MySQL", MYSQL,
                "CASE WHEN adult OR active THEN 'true' WHEN NOT (adult OR active) THEN 'false' END = 'true'"),
            c("string(age > 18) == \"false\"", "SQLite", SQLITE,
                "CASE WHEN age > 18 THEN 'true' WHEN NOT (age > 18) THEN 'false' END = 'false'"),
            // Other source types are still cast.
            c("string(age) == \"1\"", "MySQL", MYSQL, "CAST(age AS CHAR) = '1'"),
            c("string(age) == \"1\"", "SQLite", SQLITE, "CAST(age AS TEXT) = '1'"),
            // Dialects with a boolean type cast it to 'true' or 'false' themselves.
            c("string(adult) == \"true\"", "PostgreSQL", PG, "CAST(adult AS TEXT) = 'true'"),
            c("string(adult) == \"true\"", "DuckDB", DUCKDB, "CAST(adult AS VARCHAR) = 'true'"),
            c("string(adult) == \"true\"", "BigQuery", BQ, "CAST(adult AS STRING) = 'true'"),
            c("string(adult) == \"true\"", "Spark", SPARK, "CAST(adult AS STRING) = 'true'"));
    }

    @ParameterizedTest(name = "{0} [{1}]")
    @MethodSource("boolToString")
    void boolToString(String cel, String dialectName, Dialect dialect, String expected) throws Exception {
        assertThat(convert(cel, dialect)).as("CEL '%s' [%s]", cel, dialectName).isEqualTo(expected);
    }

    // ===== size(string) and size(bytes) =====

    static Stream<Arguments> stringLength() {
        return Stream.of(
            // MySQL's LENGTH counts bytes, so a string is measured with CHAR_LENGTH.
            c("size(\"test\") == 4", "MySQL", MYSQL, "CHAR_LENGTH('test') = 4"),
            c("size(name) == 3", "MySQL", MYSQL, "CHAR_LENGTH(name) = 3"),
            c("name.size() == 3", "MySQL", MYSQL, "CHAR_LENGTH(name) = 3"),
            c("size(name + suffix) == 3", "MySQL", MYSQL, "CHAR_LENGTH(CONCAT(name, suffix)) = 3"),
            // The size of a bytes value is its length in bytes, which LENGTH gives.
            c("size(data) == 4", "MySQL", MYSQL, "LENGTH(data) = 4"),
            c("data.size() == 4", "MySQL", MYSQL, "LENGTH(data) = 4"),
            c("size(b\"abc\") == 3", "MySQL", MYSQL, "LENGTH(X'616263') = 3"),
            // A list is not a string.
            c("size(tags) == 1", "MySQL", MYSQL, "COALESCE(JSON_LENGTH(tags), 0) = 1"),
            // The same length is used wherever a string's length is computed.
            c("name.endsWith(suffix)", "MySQL", MYSQL, "RIGHT(name, CHAR_LENGTH(suffix)) = suffix"),
            c("name.lastIndexOf(suffix) == 1", "MySQL", MYSQL,
                "CASE WHEN POSITION(REVERSE(suffix) IN REVERSE(name)) > 0 THEN CHAR_LENGTH(name)"
                    + " - POSITION(REVERSE(suffix) IN REVERSE(name)) - CHAR_LENGTH(suffix) + 1 ELSE -1 END = 1"),
            // Elsewhere LENGTH already counts characters.
            c("size(name) == 3", "PostgreSQL", PG, "LENGTH(name) = 3"),
            c("size(name) == 3", "SQLite", SQLITE, "LENGTH(name) = 3"),
            c("size(name) == 3", "DuckDB", DUCKDB, "LENGTH(name) = 3"),
            c("size(name) == 3", "BigQuery", BQ, "LENGTH(name) = 3"),
            c("size(name) == 3", "Spark", SPARK, "LENGTH(name) = 3"),
            c("size(data) == 4", "PostgreSQL", PG, "LENGTH(data) = 4"),
            c("name.endsWith(suffix)", "PostgreSQL", PG, "RIGHT(name, LENGTH(suffix)) = suffix"));
    }

    @ParameterizedTest(name = "{0} [{1}]")
    @MethodSource("stringLength")
    void stringLength(String cel, String dialectName, Dialect dialect, String expected) throws Exception {
        assertThat(convert(cel, dialect)).as("CEL '%s' [%s]", cel, dialectName).isEqualTo(expected);
    }

    // ===== timestamp accessors with a time zone =====

    /** Every accessor that takes a zone, with the MySQL expression it reads the field with. */
    private static final List<String[]> ZONED_ACCESSORS = List.of(
        new String[] {"getFullYear", "EXTRACT(YEAR FROM %s)"},
        new String[] {"getMonth", "EXTRACT(MONTH FROM %s) - 1"},
        new String[] {"getDate", "EXTRACT(DAY FROM %s)"},
        new String[] {"getDayOfMonth", "EXTRACT(DAY FROM %s) - 1"},
        new String[] {"getHours", "EXTRACT(HOUR FROM %s)"},
        new String[] {"getMinutes", "EXTRACT(MINUTE FROM %s)"},
        new String[] {"getSeconds", "EXTRACT(SECOND FROM %s)"},
        new String[] {"getMilliseconds", "EXTRACT(MICROSECOND FROM %s) DIV 1000"},
        new String[] {"getDayOfYear", "DAYOFYEAR(%s) - 1"},
        new String[] {"getDayOfWeek", "DAYOFWEEK(%s) - 1"});

    static Stream<Arguments> zonedAccessors() {
        return ZONED_ACCESSORS.stream().map(a -> Arguments.of(a[0], a[1]));
    }

    @ParameterizedTest(name = "{0} [MySQL]")
    @MethodSource("zonedAccessors")
    void mysqlConvertsTheZoneBeforeReadingTheField(String accessor, String field) throws Exception {
        // MySQL has no AT TIME ZONE.
        assertThat(convert("created_at." + accessor + "(\"Asia/Tokyo\")", MYSQL))
            .isEqualTo(String.format(field, "CONVERT_TZ(created_at, '+00:00', 'Asia/Tokyo')"));
        // The zone may be any string expression.
        assertThat(convert("created_at." + accessor + "(zone)", MYSQL))
            .isEqualTo(String.format(field, "CONVERT_TZ(created_at, '+00:00', zone)"));
        // Without a zone nothing changes.
        assertThat(convert("created_at." + accessor + "()", MYSQL)).isEqualTo(String.format(field, "created_at"));
    }

    @ParameterizedTest(name = "{0} [MySQL, parameterized]")
    @MethodSource("zonedAccessors")
    void mysqlZoneIsAParameter(String accessor, String field) throws Exception {
        ConvertResult result = Cel2Sql.convertParameterized(
            COMPILER.compile("created_at." + accessor + "(\"Asia/Tokyo\")").getAst(),
            ConvertOptions.defaults().withDialect(MYSQL));
        assertThat(result.sql()).isEqualTo(String.format(field, "CONVERT_TZ(created_at, '+00:00', ?)"));
        assertThat(result.parameters()).containsExactly("Asia/Tokyo");
    }

    @ParameterizedTest(name = "{0} [SQLite]")
    @MethodSource("zonedAccessors")
    void sqliteRefusesAZone(String accessor, String field) throws Exception {
        // SQLite has no time zone data: ignoring the zone would return the UTC field.
        for (String zone : List.of("\"Asia/Tokyo\"", "zone")) {
            var ast = COMPILER.compile("created_at." + accessor + "(" + zone + ") == 1").getAst();
            assertThatThrownBy(() -> Cel2Sql.convert(ast, ConvertOptions.defaults().withDialect(SQLITE)))
                .isInstanceOf(ConversionException.class)
                .hasMessage("Unsupported operation")
                .satisfies(e -> assertThat(((ConversionException) e).getInternalDetails())
                    .isEqualTo("timestamp accessors with a time zone are not supported in SQLite"));
            assertThatThrownBy(() -> Cel2Sql.convertParameterized(ast, ConvertOptions.defaults().withDialect(SQLITE)))
                .isInstanceOf(ConversionException.class)
                .hasMessage("Unsupported operation");
        }
    }

    static Stream<Arguments> zoneElsewhere() {
        return Stream.of(
            // SQLite without a zone is unchanged.
            c("created_at.getHours() == 1", "SQLite", SQLITE, "CAST(strftime('%H', created_at) AS INTEGER) = 1"),
            // Dialects with AT TIME ZONE are unchanged.
            c("created_at.getHours(\"Asia/Tokyo\") == 1", "PostgreSQL", PG,
                "EXTRACT(HOUR FROM created_at AT TIME ZONE 'Asia/Tokyo') = 1"),
            c("created_at.getDayOfWeek(\"Asia/Tokyo\") == 1", "PostgreSQL", PG,
                "EXTRACT(DOW FROM created_at AT TIME ZONE 'Asia/Tokyo') = 1"),
            c("created_at.getHours(\"Asia/Tokyo\") == 1", "DuckDB", DUCKDB,
                "EXTRACT(HOUR FROM created_at AT TIME ZONE 'Asia/Tokyo') = 1"),
            c("created_at.getHours(\"Asia/Tokyo\") == 1", "BigQuery", BQ,
                "EXTRACT(HOUR FROM created_at AT TIME ZONE 'Asia/Tokyo') = 1"),
            c("created_at.getHours(\"Asia/Tokyo\") == 1", "Spark", SPARK,
                "EXTRACT(HOUR FROM created_at AT TIME ZONE 'Asia/Tokyo') = 1"));
    }

    @ParameterizedTest(name = "{0} [{1}]")
    @MethodSource("zoneElsewhere")
    void zoneElsewhere(String cel, String dialectName, Dialect dialect, String expected) throws Exception {
        assertThat(convert(cel, dialect)).as("CEL '%s' [%s]", cel, dialectName).isEqualTo(expected);
    }
}
