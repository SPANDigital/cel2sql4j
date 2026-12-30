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
import dev.cel.common.CelFunctionDecl;
import dev.cel.common.CelOverloadDecl;
import dev.cel.common.types.ListType;
import dev.cel.common.types.MapType;
import dev.cel.common.types.SimpleType;
import dev.cel.compiler.CelCompiler;
import dev.cel.compiler.CelCompilerFactory;
import dev.cel.extensions.CelExtensions;
import dev.cel.parser.CelStandardMacro;
import org.junit.jupiter.api.Test;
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
            c("int(age > 18) == 1", "PostgreSQL", PG, "CAST(age > 18 AS INTEGER) = 1"),
            c("int(adult && active) == 0", "PostgreSQL", PG, "CAST(adult AND active AS INTEGER) = 0"),
            c("int(adult) + age > 18", "PostgreSQL", PG, "CAST(adult AS INTEGER) + age > 18"),
            // Every other source type keeps the 64-bit type on PostgreSQL.
            c("int(name) == 1", "PostgreSQL", PG, "CAST(name AS BIGINT) = 1"),
            c("int(\"42\") == 42", "PostgreSQL", PG, "CAST('42' AS BIGINT) = 42"),
            c("int(height) == 1", "PostgreSQL", PG, "CAST(height AS BIGINT) = 1"),
            c("int(created_at) > 0", "PostgreSQL", PG, "EXTRACT(EPOCH FROM created_at)::bigint > 0"),
            // The other dialects cast a boolean to their integer type as before.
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
            c("string(false) == \"false\"", "MySQL", MYSQL, "CASE WHEN FALSE THEN 'true' ELSE 'false' END = 'false'"),
            // Anything else can be NULL, and NULL must stay NULL: there is no ELSE.
            c("string(adult) == \"true\"", "MySQL", MYSQL,
                "CASE WHEN adult THEN 'true' WHEN NOT adult THEN 'false' END = 'true'"),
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

    // ===== NULL columns and NULL list columns (suite v0.16.0), forms the suite does not assert =====

    static Stream<Arguments> nullColumns() {
        return Stream.of(
            // Two columns: != is null-safe, as for a column and a literal.
            c("name != suffix", "PostgreSQL", PG, "name IS DISTINCT FROM suffix"),
            c("name != suffix", "MySQL", MYSQL, "NOT (name <=> suffix)"),
            c("name != suffix", "SQLite", SQLITE, "name IS NOT suffix"),
            c("!(name == suffix)", "PostgreSQL", PG, "NOT (name IS NOT DISTINCT FROM suffix)"),
            // At the top == of two columns is null-safe too (suite v0.27.0): null == null is true.
            c("name == suffix", "PostgreSQL", PG, "name IS NOT DISTINCT FROM suffix"),
            // A column and a literal keep = at the top.
            c("name == 'a'", "PostgreSQL", PG, "name = 'a'"),
            // Any other expression is NULL only where CEL fails, and keeps the plain operators.
            c("size(name) != 3", "PostgreSQL", PG, "LENGTH(name) != 3"),
            c("!(size(name) == 3)", "PostgreSQL", PG, "NOT (LENGTH(name) = 3)"),
            // An element in a literal list below the top, under the NOT of all(): CEL's null in
            // [...] is false. MySQL's JSON_OVERLAPS is false for NULL already; BigQuery guards no list.
            c("tags.all(x, x in [\"a\", \"b\"])", "PostgreSQL", PG,
                "CASE WHEN tags IS NOT NULL THEN NOT EXISTS (SELECT 1 FROM UNNEST(tags) AS x WHERE NOT "
                    + "(CASE WHEN x IS NULL THEN FALSE ELSE x = ANY(ARRAY['a', 'b']) END)) END"),
            c("tags.all(x, x in [\"a\", \"b\"])", "MySQL", MYSQL,
                "CASE WHEN tags IS NOT NULL THEN (SELECT COUNT(*) FROM JSON_TABLE(tags, '$[*]' COLUMNS(value TEXT "
                    + "PATH '$')) AS x WHERE NOT (JSON_OVERLAPS(JSON_ARRAY(x.value), JSON_ARRAY('a', 'b')))) = 0 END"),
            c("tags.all(x, x in [\"a\", \"b\"])", "BigQuery", BQ,
                "NOT EXISTS (SELECT 1 FROM UNNEST(tags) AS x WHERE NOT "
                    + "(CASE WHEN x IS NULL THEN FALSE ELSE x IN UNNEST(['a', 'b']) END))"),
            // Membership in a list column below the top: guarded where the form is false for NULL.
            c("!(\"a\" in tags)", "PostgreSQL", PG, "NOT ('a' = ANY(tags))"),
            c("!(\"a\" in tags)", "DuckDB", DUCKDB, "NOT (CASE WHEN tags IS NOT NULL THEN 'a' = ANY(tags) END)"),
            c("!(\"a\" in tags)", "BigQuery", BQ, "NOT ('a' IN UNNEST(tags))"),
            // exists_one() over a list column away from the top; never guarded on BigQuery.
            c("(tags.exists_one(x, x == \"a\") ? 1 : 0) == 1", "SQLite", SQLITE,
                "(CASE CASE WHEN tags IS NOT NULL THEN (SELECT COUNT(*) FROM json_each(tags) AS x "
                    + "WHERE x.value = 'a') = 1 END WHEN TRUE THEN 1 WHEN FALSE THEN 0 END) = 1"),
            c("(tags.exists_one(x, x == \"a\") ? 1 : 0) == 1", "BigQuery", BQ,
                "(CASE (SELECT COUNT(*) FROM UNNEST(tags) AS x WHERE x = 'a') = 1 WHEN TRUE THEN 1 "
                    + "WHEN FALSE THEN 0 END) = 1"),
            c("size(tags) == 0", "BigQuery", BQ, "ARRAY_LENGTH(tags) = 0"),
            // A condition compared with a boolean in the condition of a conditional, below the top.
            c("((age > 3) == false ? 1 : 0) == 1", "PostgreSQL", PG,
                "(CASE (age > 3) = FALSE WHEN TRUE THEN 1 WHEN FALSE THEN 0 END) = 1"),
            c("((age > 3) == false ? 1 : 0) == 1", "MySQL", MYSQL,
                "(CASE (age > 3) = FALSE WHEN TRUE THEN 1 WHEN FALSE THEN 0 END) = 1"));
    }

    @ParameterizedTest(name = "{0} [{1}]")
    @MethodSource("nullColumns")
    void nullColumns(String cel, String dialectName, Dialect dialect, String expected) throws Exception {
        assertThat(convert(cel, dialect)).as("CEL '%s' [%s]", cel, dialectName).isEqualTo(expected);
    }

    // ===== size(string) and size(bytes) =====

    static Stream<Arguments> stringLength() {
        return Stream.of(
            // MySQL's LENGTH counts bytes, so a string is measured with CHAR_LENGTH.
            c("size(\"test\") == 4", "MySQL", MYSQL, "CHAR_LENGTH('test') = 4"),
            c("name.size() == 3", "MySQL", MYSQL, "CHAR_LENGTH(name) = 3"),
            c("size(name + suffix) == 3", "MySQL", MYSQL, "CHAR_LENGTH(CONCAT(name, suffix)) = 3"),
            // The size of a bytes value is its length in bytes, which LENGTH gives.
            c("data.size() == 4", "MySQL", MYSQL, "LENGTH(data) = 4"),
            c("size(b\"abc\") == 3", "MySQL", MYSQL, "LENGTH(X'616263') = 3"),
            // A list is not a string.
            c("size(tags) == 1", "MySQL", MYSQL, "JSON_LENGTH(tags) = 1"),
            // The same length is used wherever a string's length is computed.
            c("name.endsWith(suffix)", "MySQL", MYSQL, "RIGHT(name, CHAR_LENGTH(suffix)) = suffix"),
            c("name.lastIndexOf(suffix) == 1", "MySQL", MYSQL,
                "CASE WHEN POSITION(REVERSE(suffix) IN REVERSE(name)) > 0 THEN CHAR_LENGTH(name)"
                    + " - POSITION(REVERSE(suffix) IN REVERSE(name)) - CHAR_LENGTH(suffix) + 1 ELSE -1 END = 1"),
            // Elsewhere LENGTH already counts characters.
            c("name.endsWith(suffix)", "PostgreSQL", PG, "RIGHT(name, LENGTH(suffix)) = suffix"));
    }

    @ParameterizedTest(name = "{0} [{1}]")
    @MethodSource("stringLength")
    void stringLength(String cel, String dialectName, Dialect dialect, String expected) throws Exception {
        assertThat(convert(cel, dialect)).as("CEL '%s' [%s]", cel, dialectName).isEqualTo(expected);
    }

    // ===== size(bytes) =====

    /** The literals measured below: their CEL source and the bytes they hold. */
    private static final String UTF8 = "b\"\\xc3\\xab\"";       // ë in UTF-8, two bytes
    private static final String UTF8_TEXT = "b\"ë\"";             // the same bytes, written as text
    private static final String ESCAPES = "b\"'\\\\\\x00\"";     // a quote, a backslash and a zero byte

    static Stream<Arguments> bytesLength() {
        return Stream.of(
            // A bytes column: LENGTH counts its bytes, except on DuckDB, which has no LENGTH for a
            // BLOB and counts them with octet_length.
            c("data.size() == 4", "DuckDB", DUCKDB, "octet_length(data) = 4"),
            // A bytes literal, which nothing else gives a type, is written as a binary value.
            c(UTF8 + ".size() == 2", "PostgreSQL", PG, "LENGTH('\\xc3ab'::bytea) = 2"),
            // Text in a bytes literal is its UTF-8 encoding.
            c("size(" + UTF8_TEXT + ") == 2", "PostgreSQL", PG, "LENGTH('\\xc3ab'::bytea) = 2"),
            c("size(" + UTF8_TEXT + ") == 2", "DuckDB", DUCKDB, "octet_length('\\xC3\\xAB'::BLOB) = 2"),
            // Every byte is escaped: a quote, a backslash and a zero byte never reach the SQL as such.
            c("size(" + ESCAPES + ") == 3", "PostgreSQL", PG, "LENGTH('\\x275c00'::bytea) = 3"),
            c("size(" + ESCAPES + ") == 3", "MySQL", MYSQL, "LENGTH(X'275c00') = 3"),
            c("size(" + ESCAPES + ") == 3", "SQLite", SQLITE, "LENGTH(X'275c00') = 3"),
            c("size(" + ESCAPES + ") == 3", "DuckDB", DUCKDB, "octet_length('\\x27\\x5C\\x00'::BLOB) = 3"),
            c("size(" + ESCAPES + ") == 3", "BigQuery", BQ, "LENGTH(b\"\\047\\134\\000\") = 3"),
            c("size(" + ESCAPES + ") == 3", "Spark", SPARK, "LENGTH(X'275C00') = 3"),
            c("size(b\"\") == 0", "PostgreSQL", PG, "LENGTH('\\x'::bytea) = 0"),
            c("size(b\"\") == 0", "DuckDB", DUCKDB, "octet_length(''::BLOB) = 0"),
            // Elsewhere the literal is untyped and takes the other operand's type.
            c("data == b\"ab\"", "PostgreSQL", PG, "data = '\\x6162'"),
            c("data == b\"ab\"", "DuckDB", DUCKDB, "data = '\\x6162'"),
            // The size of a bytes cast is measured as any other bytes value.
            c("size(bytes(name)) == 3", "DuckDB", DUCKDB, "octet_length(CAST(name AS BLOB)) = 3"));
    }

    @ParameterizedTest(name = "{0} [{1}]")
    @MethodSource("bytesLength")
    void bytesLength(String cel, String dialectName, Dialect dialect, String expected) throws Exception {
        assertThat(convert(cel, dialect)).as("CEL '%s' [%s]", cel, dialectName).isEqualTo(expected);
    }

    static Stream<Arguments> bytesLengthParameterized() {
        return Stream.of(
            c("size(" + UTF8 + ") == 2", "PostgreSQL", PG, "LENGTH($1) = $2"),
            c("size(" + UTF8 + ") == 2", "MySQL", MYSQL, "LENGTH(?) = ?"),
            c("size(" + UTF8 + ") == 2", "SQLite", SQLITE, "LENGTH(?) = ?"),
            c("size(" + UTF8 + ") == 2", "DuckDB", DUCKDB, "octet_length($1) = $2"),
            c("size(" + UTF8 + ") == 2", "BigQuery", BQ, "LENGTH(@p1) = @p2"),
            c("size(" + UTF8 + ") == 2", "Spark", SPARK, "LENGTH(?) = ?"));
    }

    /** With parameters, the literal is a bound byte array, which the driver sends as binary. */
    @ParameterizedTest(name = "{0} [{1}]")
    @MethodSource("bytesLengthParameterized")
    void bytesLengthParameterized(String cel, String dialectName, Dialect dialect, String expected)
            throws Exception {
        ConvertResult result = Cel2Sql.convertParameterized(COMPILER.compile(cel).getAst(),
            ConvertOptions.defaults().withDialect(dialect));
        assertThat(result.sql()).isEqualTo(expected);
        assertThat(result.parameters()).hasSize(2);
        assertThat((byte[]) result.parameters().get(0)).containsExactly((byte) 0xc3, (byte) 0xab);
        assertThat(result.parameters().get(1)).isEqualTo(2L);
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
            // Dialects with AT TIME ZONE are unchanged; Spark has none and reads
            // from_utc_timestamp (suite SPEC.md, "Timestamp accessors").
            c("created_at.getHours(\"Asia/Tokyo\") == 1", "PostgreSQL", PG,
                "EXTRACT(HOUR FROM created_at AT TIME ZONE 'Asia/Tokyo') = 1"),
            c("created_at.getHours(\"Asia/Tokyo\") == 1", "DuckDB", DUCKDB,
                "EXTRACT(HOUR FROM created_at AT TIME ZONE 'Asia/Tokyo') = 1"),
            c("created_at.getHours(\"Asia/Tokyo\") == 1", "BigQuery", BQ,
                "EXTRACT(HOUR FROM created_at AT TIME ZONE 'Asia/Tokyo') = 1"),
            c("created_at.getHours(\"Asia/Tokyo\") == 1", "Spark", SPARK,
                "EXTRACT(HOUR FROM from_utc_timestamp(created_at, 'Asia/Tokyo')) = 1"));
    }

    @ParameterizedTest(name = "{0} [{1}]")
    @MethodSource("zoneElsewhere")
    void zoneElsewhere(String cel, String dialectName, Dialect dialect, String expected) throws Exception {
        assertThat(convert(cel, dialect)).as("CEL '%s' [%s]", cel, dialectName).isEqualTo(expected);
    }

    // ===== string positions =====

    /**
     * The position of a substring goes through Dialect.writeStringPosition: SQLite has no POSITION
     * (INSTR), BigQuery no POSITION ... IN (STRPOS). indexOf without an offset is in the
     * conformance suite (strings/index_of); these are the forms it does not assert.
     */
    static Stream<Arguments> stringPosition() {
        return Stream.of(
            c("name.indexOf(\"o\", 1) == 2", "SQLite", SQLITE,
                "CASE WHEN INSTR(SUBSTRING(name, 2), 'o') > 0 THEN INSTR(SUBSTRING(name, 2), 'o') + 1 - 1 ELSE -1 END = 2"),
            c("name.indexOf(\"o\", 1) == 2", "BigQuery", BQ,
                "CASE WHEN STRPOS(SUBSTRING(name, 2), 'o') > 0 THEN STRPOS(SUBSTRING(name, 2), 'o') + 1 - 1 ELSE -1 END = 2"),
            c("name.lastIndexOf(suffix) == 1", "BigQuery", BQ,
                "CASE WHEN STRPOS(REVERSE(name), REVERSE(suffix)) > 0 THEN LENGTH(name)"
                    + " - STRPOS(REVERSE(name), REVERSE(suffix)) - LENGTH(suffix) + 1 ELSE -1 END = 1"));
    }

    @ParameterizedTest(name = "{0} [{1}]")
    @MethodSource("stringPosition")
    void stringPosition(String cel, String dialectName, Dialect dialect, String expected) throws Exception {
        assertThat(convert(cel, dialect)).as("CEL '%s' [%s]", cel, dialectName).isEqualTo(expected);
    }

    // ===== SUBSTRING start and length =====

    private static ConvertResult convertParameterized(String cel, Dialect dialect) throws Exception {
        return Cel2Sql.convertParameterized(COMPILER.compile(cel).getAst(),
            ConvertOptions.defaults().withDialect(dialect));
    }

    /**
     * PostgreSQL's SUBSTRING takes integer and has no bigint overload; JDBC binds a CEL int with
     * setLong (int8), so a start or length that is not an integer literal is cast to INTEGER.
     * Integer literals are written as they were.
     */
    static Stream<Arguments> postgresSubstringIntArgsParameterized() {
        return Stream.of(
            // A literal offset to indexOf is folded into the position, as a literal start of
            // substring() is; one that is not a literal is bound and cast.
            Arguments.of("name.indexOf(\"o\", 2) == 3",
                "CASE WHEN POSITION($1 IN SUBSTRING(name, 3)) > 0"
                    + " THEN POSITION($2 IN SUBSTRING(name, 3)) + $3 - 1 ELSE -1 END = $4"),
            Arguments.of("name.indexOf(\"o\", age - 16) == 1",
                "CASE WHEN POSITION($1 IN SUBSTRING(name, CAST(age - $2 AS INTEGER) + 1)) > 0"
                    + " THEN POSITION($3 IN SUBSTRING(name, CAST(age - $4 AS INTEGER) + 1)) + age - $5 - 1 ELSE -1 END = $6"),
            Arguments.of("name.lastIndexOf(\"o\", 2) == 1",
                "CASE WHEN LENGTH(name) > $1"
                    + " AND POSITION(REVERSE($2) IN REVERSE(SUBSTRING(name, 1, CAST($3 AS INTEGER) + LENGTH($4)))) > 0"
                    + " THEN LENGTH(SUBSTRING(name, 1, CAST($5 AS INTEGER) + LENGTH($6)))"
                    + " - POSITION(REVERSE($7) IN REVERSE(SUBSTRING(name, 1, CAST($8 AS INTEGER) + LENGTH($9))))"
                    + " - LENGTH($10) + 1 ELSE -1 END = $11"),
            Arguments.of("name.substring(size(name) - 2, size(name)) == \"ob\"",
                "SUBSTRING(name, CAST(LENGTH(name) - $1 AS INTEGER) + 1,"
                    + " CAST(LENGTH(name) AS INTEGER) - CAST(LENGTH(name) - $2 AS INTEGER)) = $3"),
            Arguments.of("name.substring(1, size(name)) == \"ob\"",
                "SUBSTRING(name, 2, CAST(LENGTH(name) AS INTEGER) - CAST($1 AS INTEGER)) = $2"),
            Arguments.of("name.substring(age - 44) == \"ob\"",
                "SUBSTRING(name, CAST(age - $1 AS INTEGER) + 1) = $2"),
            Arguments.of("name.charAt(age - 44) == \"o\"",
                "SUBSTRING(name, CAST(age - $1 AS INTEGER) + 1, 1) = $2"),
            Arguments.of("name.substring(1, 3) == \"ob\"", "SUBSTRING(name, 2, 2) = $1"),
            Arguments.of("name.charAt(1) == \"o\"", "SUBSTRING(name, 2, 1) = $1"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("postgresSubstringIntArgsParameterized")
    void postgresCastsBoundSubstringArgsToInteger(String cel, String expected) throws Exception {
        ConvertResult result = convertParameterized(cel, PG);
        assertThat(result.sql()).isEqualTo(expected);
        assertThat(result.parameters()).filteredOn(p -> !(p instanceof String)).allMatch(p -> p instanceof Long);
    }

    static Stream<Arguments> postgresSubstringIntArgsInline() {
        return Stream.of(
            Arguments.of("name.indexOf(\"o\", 2) == 3",
                "CASE WHEN POSITION('o' IN SUBSTRING(name, 3)) > 0"
                    + " THEN POSITION('o' IN SUBSTRING(name, 3)) + 2 - 1 ELSE -1 END = 3"),
            Arguments.of("name.lastIndexOf(\"o\", 2) == 1",
                "CASE WHEN LENGTH(name) > 2 AND POSITION(REVERSE('o') IN REVERSE(SUBSTRING(name, 1, 2 + LENGTH('o')))) > 0"
                    + " THEN LENGTH(SUBSTRING(name, 1, 2 + LENGTH('o')))"
                    + " - POSITION(REVERSE('o') IN REVERSE(SUBSTRING(name, 1, 2 + LENGTH('o')))) - LENGTH('o') + 1 ELSE -1 END = 1"),
            // A column offset is cast where it is a SUBSTRING length, and compared as it is.
            Arguments.of("name.lastIndexOf(\"o\", age) == 1",
                "CASE WHEN LENGTH(name) > age AND POSITION(REVERSE('o') IN REVERSE(SUBSTRING(name, 1, CAST(age AS INTEGER) + LENGTH('o')))) > 0"
                    + " THEN LENGTH(SUBSTRING(name, 1, CAST(age AS INTEGER) + LENGTH('o')))"
                    + " - POSITION(REVERSE('o') IN REVERSE(SUBSTRING(name, 1, CAST(age AS INTEGER) + LENGTH('o')))) - LENGTH('o') + 1 ELSE -1 END = 1"),
            Arguments.of("name.substring(age, size(name)) == \"ob\"",
                "SUBSTRING(name, CAST(age AS INTEGER) + 1, CAST(LENGTH(name) AS INTEGER) - CAST(age AS INTEGER)) = 'ob'"),
            Arguments.of("name.substring(1, 3) == \"ob\"", "SUBSTRING(name, 2, 2) = 'ob'"),
            Arguments.of("name.charAt(1) == \"o\"", "SUBSTRING(name, 2, 1) = 'o'"),
            // A column may be BIGINT, so anything but an integer literal is cast inline too.
            Arguments.of("name.charAt(age) == \"o\"", "SUBSTRING(name, CAST(age AS INTEGER) + 1, 1) = 'o'"),
            Arguments.of("name.substring(1, size(name)) == \"ob\"",
                "SUBSTRING(name, 2, CAST(LENGTH(name) AS INTEGER) - 1) = 'ob'"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("postgresSubstringIntArgsInline")
    void postgresInlineSubstringArgs(String cel, String expected) throws Exception {
        assertThat(convert(cel, PG)).isEqualTo(expected);
    }

    /** The other dialects take a bigint start and length, and are written as before. */
    static Stream<Arguments> otherDialectsSubstringIntArgs() {
        return Stream.of(
            c("name.indexOf(\"o\", age - 16) == 1", "MySQL", MYSQL,
                "CASE WHEN POSITION(? IN SUBSTRING(name, age - ? + 1)) > 0 THEN POSITION(? IN SUBSTRING(name, age - ? + 1)) + age - ? - 1 ELSE -1 END = ?"),
            c("name.indexOf(\"o\", age - 16) == 1", "SQLite", SQLITE,
                "CASE WHEN INSTR(SUBSTRING(name, age - ? + 1), ?) > 0 THEN INSTR(SUBSTRING(name, age - ? + 1), ?) + age - ? - 1 ELSE -1 END = ?"),
            c("name.indexOf(\"o\", age - 16) == 1", "DuckDB", DUCKDB,
                "CASE WHEN POSITION($1 IN SUBSTRING(name, age - $2 + 1)) > 0 THEN POSITION($3 IN SUBSTRING(name, age - $4 + 1)) + age - $5 - 1 ELSE -1 END = $6"),
            c("name.indexOf(\"o\", age - 16) == 1", "BigQuery", BQ,
                "CASE WHEN STRPOS(SUBSTRING(name, age - @p1 + 1), @p2) > 0 THEN STRPOS(SUBSTRING(name, age - @p3 + 1), @p4) + age - @p5 - 1 ELSE -1 END = @p6"),
            c("name.indexOf(\"o\", age - 16) == 1", "Spark", SPARK,
                "CASE WHEN POSITION(? IN SUBSTRING(name, age - ? + 1)) > 0 THEN POSITION(? IN SUBSTRING(name, age - ? + 1)) + age - ? - 1 ELSE -1 END = ?"),
            c("name.lastIndexOf(\"o\", 2) == 1", "MySQL", MYSQL,
                "CASE WHEN CHAR_LENGTH(name) > ? AND POSITION(REVERSE(?) IN REVERSE(SUBSTRING(name, 1, ? + CHAR_LENGTH(?)))) > 0"
                    + " THEN CHAR_LENGTH(SUBSTRING(name, 1, ? + CHAR_LENGTH(?)))"
                    + " - POSITION(REVERSE(?) IN REVERSE(SUBSTRING(name, 1, ? + CHAR_LENGTH(?)))) - CHAR_LENGTH(?) + 1 ELSE -1 END = ?"),
            c("name.lastIndexOf(\"o\", 2) == 1", "DuckDB", DUCKDB,
                "CASE WHEN LENGTH(name) > $1 AND POSITION(REVERSE($2) IN REVERSE(SUBSTRING(name, 1, $3 + LENGTH($4)))) > 0"
                    + " THEN LENGTH(SUBSTRING(name, 1, $5 + LENGTH($6)))"
                    + " - POSITION(REVERSE($7) IN REVERSE(SUBSTRING(name, 1, $8 + LENGTH($9)))) - LENGTH($10) + 1 ELSE -1 END = $11"),
            // A start that is not a literal is subtracted whole, in parentheses, even of one term.
            c("name.substring(size(name) - 2, size(name)) == \"ob\"", "MySQL", MYSQL,
                "SUBSTRING(name, CHAR_LENGTH(name) - ? + 1, CHAR_LENGTH(name) - (CHAR_LENGTH(name) - ?)) = ?"),
            c("name.substring(age, size(name)) == \"ob\"", "SQLite", SQLITE,
                "SUBSTRING(name, age + 1, LENGTH(name) - (age)) = ?"),
            c("name.substring(age, size(name)) == \"ob\"", "Spark", SPARK,
                "SUBSTRING(name, age + 1, LENGTH(name) - (age)) = ?"),
            c("name.substring(1, size(name)) == \"ob\"", "MySQL", MYSQL, "SUBSTRING(name, 2, CHAR_LENGTH(name) - ?) = ?"),
            c("name.substring(1, size(name)) == \"ob\"", "DuckDB", DUCKDB, "SUBSTRING(name, 2, LENGTH(name) - $1) = $2"),
            c("name.charAt(age - 44) == \"o\"", "MySQL", MYSQL, "SUBSTRING(name, age - ? + 1, 1) = ?"),
            c("name.charAt(age - 44) == \"o\"", "SQLite", SQLITE, "SUBSTRING(name, age - ? + 1, 1) = ?"),
            c("name.charAt(age - 44) == \"o\"", "DuckDB", DUCKDB, "SUBSTRING(name, age - $1 + 1, 1) = $2"),
            c("name.charAt(age - 44) == \"o\"", "BigQuery", BQ, "SUBSTRING(name, age - @p1 + 1, 1) = @p2"),
            c("name.charAt(age - 44) == \"o\"", "Spark", SPARK, "SUBSTRING(name, age - ? + 1, 1) = ?"));
    }

    @ParameterizedTest(name = "{0} [{1}]")
    @MethodSource("otherDialectsSubstringIntArgs")
    void otherDialectsKeepBoundSubstringArgs(String cel, String dialectName, Dialect dialect, String expected)
            throws Exception {
        assertThat(convertParameterized(cel, dialect).sql()).as("CEL '%s' [%s]", cel, dialectName).isEqualTo(expected);
        assertThat(convert(cel, dialect)).as("CEL '%s' [%s] inline", cel, dialectName).doesNotContain("CAST(");
    }

    /**
     * A negative offset is an error in CEL on every string, so a literal one is refused rather
     * than converted to SQL that selects rows (conformance strings/last_index_of_negative_offset).
     */
    @ParameterizedTest(name = "{0}")
    @MethodSource("allDialects")
    void lastIndexOfRefusesANegativeOffset(String dialectName, Dialect dialect) {
        assertThatThrownBy(() -> convert("name.lastIndexOf(\"o\", -1) == -1", dialect))
            .isInstanceOf(ConversionException.class);
        assertThatThrownBy(() -> convertParameterized("name.lastIndexOf(\"o\", -1) == -1", dialect))
            .isInstanceOf(ConversionException.class);
    }

    /**
     * The same for indexOf (conformance strings/index_of_negative_offset): folded as usual, a
     * negative offset would be SUBSTRING(name, 0), which runs and selects rows. An offset that is
     * not a literal cannot be checked at conversion, and converts.
     */
    @ParameterizedTest(name = "{0}")
    @MethodSource("allDialects")
    void indexOfRefusesANegativeOffset(String dialectName, Dialect dialect) throws Exception {
        assertThatThrownBy(() -> convert("name.indexOf(\"o\", -1) == -1", dialect))
            .isInstanceOf(ConversionException.class)
            .hasMessage("Invalid function arguments");
        assertThatThrownBy(() -> convertParameterized("name.indexOf(\"o\", -1) == -1", dialect))
            .isInstanceOf(ConversionException.class);
        assertThat(convert("name.indexOf(\"o\", 0) == 1", dialect)).contains("SUBSTRING(name, 1)");
        assertThat(convert("name.indexOf(\"o\", age - 30) == 1", dialect)).contains("age - 30");
    }

    static Stream<Arguments> allDialects() {
        return Stream.of(Arguments.of("PostgreSQL", PG), Arguments.of("MySQL", MYSQL),
            Arguments.of("SQLite", SQLITE), Arguments.of("DuckDB", DUCKDB),
            Arguments.of("BigQuery", BQ), Arguments.of("Spark", SPARK));
    }

    @Test
    void lastIndexOfNegativeOffsetIsInvalidArguments() {
        assertThatThrownBy(() -> convert("name.lastIndexOf(\"o\", -1) == -1", PG))
            .isInstanceOf(ConversionException.class)
            .hasMessage("Invalid function arguments");
    }

    /** SQLite has no REVERSE, so lastIndexOf, which reverses both strings, is refused like reverse(). */
    @Test
    void sqliteRefusesLastIndexOf() {
        assertThatThrownBy(() -> convert("name.lastIndexOf(suffix) == 1", SQLITE))
            .isInstanceOf(ConversionException.class)
            .hasMessage("Unsupported operation");
    }

    // ===== split() on Spark and timestamp literals (conformance SPEC.md, v0.17.0) =====

    /**
     * Spark's split takes a Java regular expression: a literal delimiter is quoted with a
     * backslash before each of \^$.|?*+()[]{} (strings/split_regex_metacharacter covers '.' and
     * no limit), with a limit too, and as the bound value. A delimiter that is not a literal
     * cannot be quoted and is refused, with a limit too. The other dialects take it as text.
     */
    @Test
    void sparkQuotesALiteralSplitDelimiter() throws Exception {
        assertThat(convert("name.split(\".\", 2).size() == 2", SPARK)).isEqualTo("array_size(split(name, '\\\\.', 2)) = 2");
        assertThat(convert("name.split(\"a|b(c)\").size() == 2", SPARK))
            .isEqualTo("array_size(split(name, 'a\\\\|b\\\\(c\\\\)')) = 2");
        assertThat(convert("name.split(\"-\").size() == 2", SPARK)).isEqualTo("array_size(split(name, '-')) = 2");
        ConvertResult result = convertParameterized("name.split(\"[x]\", 3).size() == 2", SPARK);
        assertThat(result.sql()).isEqualTo("array_size(split(name, ?, 3)) = ?");
        assertThat(result.parameters()).containsExactly("\\[x\\]", 2L);
        assertThat(convert("name.split(\".\").size() == 2", DUCKDB)).isEqualTo("array_length(STRING_SPLIT(name, '.')) = 2");
        assertThat(convert("name.split(suffix).size() == 2", DUCKDB)).isEqualTo("array_length(STRING_SPLIT(name, suffix)) = 2");
    }

    @Test
    void sparkRefusesASplitDelimiterThatIsNotALiteral() {
        for (String cel : List.of("name.split(suffix, 2).size() == 2", "name.split(suffix, 1).size() == 1",
                "name.split(suffix, -1).size() == 2")) {
            assertThatThrownBy(() -> convert(cel, SPARK)).as(cel)
                .isInstanceOf(ConversionException.class)
                .hasMessage("Unsupported dialect feature");
        }
    }

    /**
     * A timestamp literal's fraction of a second decides its form on MySQL and SQLite; trailing
     * zeros do not count; in a comparison of two timestamps on SQLite each side is julianday().
     * The suite covers .123, .500, .000 and .2504; these are the other lengths, an offset, the
     * parameterized form, a string that is not a literal, which keeps the old form, !=,
     * the forms outside a comparison, and durations under a second.
     */
    static Stream<Arguments> timestampLiterals() {
        return Stream.of(
            c("created_at == timestamp(\"2024-03-08T15:25:07.120Z\")", "MySQL", MYSQL,
                "created_at = CAST('2024-03-08T15:25:07.120Z' AS DATETIME(6))"),
            c("created_at == timestamp(\"2024-03-08T15:25:07.123456Z\")", "MySQL", MYSQL,
                "created_at = CAST('2024-03-08T15:25:07.123456Z' AS DATETIME(6))"),
            c("created_at == timestamp(\"2024-03-08T15:25:07Z\")", "MySQL", MYSQL,
                "created_at = CAST('2024-03-08T15:25:07Z' AS DATETIME)"),
            c("created_at == timestamp(\"2024-03-08T15:25:07.123Z\")", "PostgreSQL", PG,
                "created_at = CAST('2024-03-08T15:25:07.123Z' AS TIMESTAMP WITH TIME ZONE)"),
            // A string that is not a literal may hold a fraction: DATETIME(6), which DATETIME would
            // round (SPEC.md, "Timestamp literals").
            c("created_at == timestamp(name)", "MySQL", MYSQL, "created_at = CAST(name AS DATETIME(6))"),
            // On SQLite a comparison of two timestamps compares julianday() of each side, a
            // literal written as it is and arithmetic as julianday(x, m1, m2, ...) (SPEC.md,
            // "Timestamp comparisons on SQLite").
            c("created_at == timestamp(\"2024-03-08T15:25:07.120Z\")", "SQLite", SQLITE,
                "julianday(created_at) = julianday('2024-03-08T15:25:07.120Z')"),
            c("created_at == timestamp(\"2024-03-08T15:25:07.1+02:00\")", "SQLite", SQLITE,
                "julianday(created_at) = julianday('2024-03-08T15:25:07.1+02:00')"),
            c("created_at == timestamp(\"2024-03-08T15:25:07.000000Z\")", "SQLite", SQLITE,
                "julianday(created_at) = julianday('2024-03-08T15:25:07.000000Z')"),
            // timestamp(s) of a string that is not a literal is julianday(s): datetime(s) would
            // drop its fraction of a second.
            c("created_at == timestamp(name)", "SQLite", SQLITE, "julianday(created_at) = julianday(name)"),
            c("timestamp(name) - duration(\"1h\") <= timestamp(name + \".1Z\")", "SQLite", SQLITE,
                "julianday(name, '-1 hours') <= julianday(name || '.1Z')"),
            c("timestamp(name).getHours() == 1 && created_at > timestamp(name)", "SQLite", SQLITE,
                "CAST(strftime('%H', datetime(name)) AS INTEGER) = 1 AND julianday(created_at) > julianday(name)"),
            c("timestamp(\"2024-03-08T15:25:07.500Z\") + duration(\"1s\") == timestamp(\"2024-03-08T15:25:08.500Z\")",
                "SQLite", SQLITE,
                "julianday('2024-03-08T15:25:07.500Z', '+1 seconds') = julianday('2024-03-08T15:25:08.500Z')"),
            c("created_at < timestamp(\"2024-01-01T00:19:59.600Z\") - duration(\"1h\") - duration(\"-1h\")",
                "SQLite", SQLITE,
                "julianday(created_at) < julianday('2024-01-01T00:19:59.600Z', '-1 hours', '+1 hours')"),
            c("duration(\"1s\") + timestamp(\"2024-03-08T15:25:07.5Z\") > created_at", "SQLite", SQLITE,
                "julianday('2024-03-08T15:25:07.5Z', '+1 seconds') > julianday(created_at)"),
            c("created_at + duration(\"1s\") < timestamp(\"2024-01-01T00:20:00.600Z\")", "SQLite", SQLITE,
                "julianday(created_at, '+1 seconds') < julianday('2024-01-01T00:20:00.600Z')"),
            c("timestamp(\"2024-01-01T00:20:00Z\") + duration(\"1s\") > created_at", "SQLite", SQLITE,
                "julianday('2024-01-01T00:20:00Z', '+1 seconds') > julianday(created_at)"),
            c("timestamp(name) + duration(\"1s\") > created_at", "SQLite", SQLITE,
                "julianday(name, '+1 seconds') > julianday(created_at)"),
            c("created_at != timestamp(\"2024-01-01T00:20:00Z\")", "SQLite", SQLITE,
                "julianday(created_at) != julianday('2024-01-01T00:20:00Z')"),
            // Outside a comparison the literal keeps its form, and arithmetic on a literal with a
            // fraction keeps the fraction, where datetime() would drop it; arithmetic on anything
            // else keeps datetime() (SPEC.md, "Timestamp literals", "Intervals").
            c("timestamp(\"2024-03-08T15:25:07.500Z\").getMilliseconds() == 500", "SQLite", SQLITE,
                "CAST(substr(strftime('%f', strftime('%Y-%m-%d %H:%M:%f', '2024-03-08T15:25:07.500Z')), 4) AS INTEGER)"
                    + " = 500"),
            c("(timestamp(\"2024-03-08T15:25:07.500Z\") + duration(\"1s\")).getMilliseconds() == 500", "SQLite", SQLITE,
                "CAST(substr(strftime('%f', strftime('%Y-%m-%d %H:%M:%f', strftime('%Y-%m-%d %H:%M:%f',"
                    + " '2024-03-08T15:25:07.500Z'), '+1 seconds')), 4) AS INTEGER) = 500"),
            // Outside a comparison, arithmetic on a timestamp is always
            // strftime('%Y-%m-%d %H:%M:%f', x, m), one call per move: datetime() would drop the
            // fraction of x as well as one the duration adds (SPEC.md, "Durations").
            c("(timestamp(\"2024-03-08T15:25:07Z\") + duration(\"100ms\")).getMilliseconds() == 100", "SQLite", SQLITE,
                "CAST(substr(strftime('%f', strftime('%Y-%m-%d %H:%M:%f', datetime('2024-03-08T15:25:07Z'),"
                    + " '+0.1 seconds')), 4) AS INTEGER) = 100"),
            c("(created_at - duration(\"1500ms\")).getMilliseconds() == 500", "SQLite", SQLITE,
                "CAST(substr(strftime('%f', strftime('%Y-%m-%d %H:%M:%f', created_at, '-1.5 seconds')), 4) AS INTEGER)"
                    + " = 500"),
            c("(created_at - duration(\"-250ms\") + duration(\"1h\")).getHours() == 1", "SQLite", SQLITE,
                "CAST(strftime('%H', strftime('%Y-%m-%d %H:%M:%f', strftime('%Y-%m-%d %H:%M:%f', created_at,"
                    + " '+0.25 seconds'), '+1 hours')) AS INTEGER) = 1"),
            c("(created_at + duration(\"1h\")).getMilliseconds() == 0", "SQLite", SQLITE,
                "CAST(substr(strftime('%f', strftime('%Y-%m-%d %H:%M:%f', created_at, '+1 hours')), 4) AS INTEGER) = 0"),
            c("(created_at - duration(\"1h\") + duration(\"30m\")).getHours() == 1", "SQLite", SQLITE,
                "CAST(strftime('%H', strftime('%Y-%m-%d %H:%M:%f', strftime('%Y-%m-%d %H:%M:%f', created_at,"
                    + " '-1 hours'), '+30 minutes')) AS INTEGER) = 1"),
            // Durations under a second (SPEC.md, "Durations").
            c("created_at + duration(\"1500ms\") < timestamp(\"2024-01-01T00:20:00Z\")", "SQLite", SQLITE,
                "julianday(created_at, '+1.5 seconds') < julianday('2024-01-01T00:20:00Z')"),
            c("created_at - duration(\"-250ms\") < timestamp(\"2024-01-01T00:20:00Z\")", "SQLite", SQLITE,
                "julianday(created_at, '+0.25 seconds') < julianday('2024-01-01T00:20:00Z')"),
            c("created_at + duration(\"1500ms\") < timestamp(\"2024-01-01T00:20:00Z\")", "MySQL", MYSQL,
                "created_at + INTERVAL 1500000 MICROSECOND < CAST('2024-01-01T00:20:00Z' AS DATETIME)"),
            c("created_at + duration(\"2us\") < timestamp(\"2024-01-01T00:20:00Z\")", "MySQL", MYSQL,
                "created_at + INTERVAL 2 MICROSECOND < CAST('2024-01-01T00:20:00Z' AS DATETIME)"));
    }

    @ParameterizedTest(name = "{0} [{1}]")
    @MethodSource("timestampLiterals")
    void timestampLiterals(String cel, String dialectName, Dialect dialect, String expected) throws Exception {
        assertThat(convert(cel, dialect)).as("CEL '%s' [%s]", cel, dialectName).isEqualTo(expected);
    }

    // ===== Suite v0.19.0: timestamp(ts), durations finer than a dialect keeps =====

    /** Two timestamps and a map with dyn values, written as a JSON column. */
    private static final CelCompiler DYN_COMPILER = CelCompilerFactory.standardCelCompilerBuilder()
        .setStandardMacros(CelStandardMacro.STANDARD_MACROS)
        .addVar("created_at", SimpleType.TIMESTAMP)
        .addVar("updated_at", SimpleType.TIMESTAMP)
        .addVar("page", MapType.create(SimpleType.STRING, SimpleType.DYN))
        .build();

    private static String convertDyn(String cel, Dialect dialect) throws Exception {
        return Cel2Sql.convert(DYN_COMPILER.compile(cel).getAst(),
            ConvertOptions.defaults().withDialect(dialect).withJsonVariables("page"));
    }

    static Stream<Arguments> timestampOfTimestamp() {
        return Stream.of(
            // timestamp(ts) of a timestamp is ts alone on every dialect (SPEC.md, "Timestamp
            // literals"): MySQL's CAST(x AS DATETIME) rounded the fraction.
            c("timestamp(created_at) == created_at", "PostgreSQL", PG, "created_at = created_at"),
            c("timestamp(created_at) == created_at", "MySQL", MYSQL, "created_at = created_at"),
            c("timestamp(created_at) == created_at", "SQLite", SQLITE, "julianday(created_at) = julianday(created_at)"),
            c("timestamp(created_at) == created_at", "DuckDB", DUCKDB, "created_at = created_at"),
            c("timestamp(created_at) == created_at", "BigQuery", BQ, "created_at = created_at"),
            c("timestamp(created_at) == created_at", "Spark", SPARK, "created_at = created_at"),
            c("timestamp(created_at).getHours() == 1", "MySQL", MYSQL, "EXTRACT(HOUR FROM created_at) = 1"),
            c("timestamp(created_at + duration(\"1h\")).getHours() == 1", "PostgreSQL", PG,
                "EXTRACT(HOUR FROM (created_at + INTERVAL '1 HOUR')) = 1"),
            // On SQLite, in a comparison, an identity cast around or between moves is stepped
            // through while the moves are collected: it was julianday(datetime(created_at,
            // '+1 seconds')), which dropped the fraction.
            c("timestamp(created_at + duration(\"1s\")) == timestamp(\"2024-01-01T00:20:01.100Z\")", "SQLite", SQLITE,
                "julianday(created_at, '+1 seconds') = julianday('2024-01-01T00:20:01.100Z')"),
            c("timestamp(timestamp(created_at - duration(\"1h\")) + duration(\"2h\")) - duration(\"1s\") > created_at",
                "SQLite", SQLITE, "julianday(created_at, '-1 hours', '+2 hours', '-1 seconds') > julianday(created_at)"),
            c("timestamp(timestamp(\"2024-01-01T00:20:00.1Z\")) < created_at", "SQLite", SQLITE,
                "julianday('2024-01-01T00:20:00.1Z') < julianday(created_at)"),
            // Outside a comparison the identity cast is its argument alone too, an operator in the
            // parentheses the call gave it.
            c("timestamp(created_at + duration(\"1s\")).getMilliseconds() == 100", "SQLite", SQLITE,
                "CAST(substr(strftime('%f', (strftime('%Y-%m-%d %H:%M:%f', created_at, '+1 seconds'))), 4) AS INTEGER)"
                    + " = 100"));
    }

    @ParameterizedTest(name = "{0} [{1}]")
    @MethodSource("timestampOfTimestamp")
    void timestampOfTimestamp(String cel, String dialectName, Dialect dialect, String expected) throws Exception {
        assertThat(convert(cel, dialect)).as("CEL '%s' [%s]", cel, dialectName).isEqualTo(expected);
    }

    /**
     * The call grouped its argument, so when timestamp(ts) of a timestamp is written as ts alone,
     * an operator argument (binary or ternary) keeps that grouping in parentheses, as the Go
     * library does: without them the right-hand subtraction was created_at - updated_at +
     * INTERVAL '1 HOUR', which subtracts before it adds.
     */
    @Test
    void identityTimestampCastKeepsItsGrouping() throws Exception {
        String cel = "created_at - timestamp(updated_at + duration(\"1h\")) > duration(\"0s\")";
        assertThat(convertDyn(cel, PG))
            .isEqualTo("created_at - (updated_at + INTERVAL '1 HOUR') > INTERVAL '0 HOUR'");
        assertThat(convertDyn(cel, DUCKDB))
            .isEqualTo("created_at - (updated_at + INTERVAL 1 HOUR) > INTERVAL 0 HOUR");
        // MySQL has no interval value for the difference of two timestamps (SPEC.md, "Durations
        // outside timestamp arithmetic").
        assertThatThrownBy(() -> convertDyn(cel, MYSQL)).isInstanceOf(ConversionException.class);
        assertThat(convertDyn("timestamp(created_at > updated_at ? created_at : updated_at) == created_at", PG))
            .isEqualTo("(CASE created_at > updated_at WHEN TRUE THEN created_at WHEN FALSE THEN updated_at END) = created_at");
        // A variable or a field is not an operator and is written alone.
        assertThat(convertDyn("created_at - timestamp(updated_at) > duration(\"0s\")", PG))
            .isEqualTo("created_at - updated_at > INTERVAL '0 HOUR'");
    }

    /**
     * On SQLite, in a comparison, timestamp(x) of a dyn JSON value is julianday(x):
     * julianday(datetime(x)) would drop its fraction of a second (SPEC.md, "Timestamp comparisons
     * on SQLite"). Outside a comparison it keeps datetime(x).
     */
    @Test
    void timestampOfDynValueOnSqlite() throws Exception {
        assertThat(convertDyn("timestamp(page.seen) == created_at", SQLITE))
            .isEqualTo("julianday(json_extract(page, '$.seen')) = julianday(created_at)");
        assertThat(convertDyn("timestamp(page.seen) + duration(\"1h\") < created_at", SQLITE))
            .isEqualTo("julianday(json_extract(page, '$.seen'), '+1 hours') < julianday(created_at)");
        assertThat(convertDyn("timestamp(page.seen).getHours() == 1", SQLITE))
            .isEqualTo("CAST(strftime('%H', datetime(json_extract(page, '$.seen'))) AS INTEGER) = 1");
    }

    /**
     * The comparison writer counts each node toward the depth limit once, as on PostgreSQL: a
     * comparison of two columns is depth 2, and each identity cast or move it steps through is one
     * level more, as visiting it would be.
     */
    @Test
    void timestampComparisonDepth() throws Exception {
        String nested = "created_at";
        for (int i = 0; i < 20; i++) {
            nested = "timestamp(" + nested + ")";
        }
        String deep = nested + " == updated_at";
        StringBuilder moved = new StringBuilder("created_at");
        for (int i = 0; i < 20; i++) {
            moved.append(" + duration(\"1s\")");
        }
        String deepMoves = moved + " == updated_at";
        for (Dialect dialect : List.of(SQLITE, PG)) {
            assertThat(convertWithDepth("created_at == updated_at", dialect, 2)).as("%s", dialect.name()).isNotEmpty();
            assertDepthExceeded("created_at == updated_at", dialect, 1);
            assertThat(convertWithDepth("created_at + duration(\"1s\") == updated_at", dialect, 3))
                .as("%s", dialect.name()).isNotEmpty();
            assertDepthExceeded("created_at + duration(\"1s\") == updated_at", dialect, 2);
            assertDepthExceeded(deep, dialect, 10);
            assertThat(convertWithDepth(deep, dialect, 22)).as("%s", dialect.name()).isNotEmpty();
            assertDepthExceeded(deepMoves, dialect, 10);
            assertThat(convertWithDepth(deepMoves, dialect, 22)).as("%s", dialect.name()).isNotEmpty();
        }
    }

    /** Both forms with the maximum depth {@code maxDepth}; the inline SQL. */
    private static String convertWithDepth(String cel, Dialect dialect, int maxDepth) throws Exception {
        var ast = DYN_COMPILER.compile(cel).getAst();
        ConvertOptions options = ConvertOptions.defaults().withDialect(dialect).withMaxDepth(maxDepth);
        String sql = Cel2Sql.convert(ast, options);
        Cel2Sql.convertParameterized(ast, options);
        return sql;
    }

    private static void assertDepthExceeded(String cel, Dialect dialect, int maxDepth) {
        assertThatThrownBy(() -> convertWithDepth(cel, dialect, maxDepth))
            .as("'%s' on %s with max depth %d", cel, dialect.name(), maxDepth)
            .isInstanceOfSatisfying(ConversionException.class,
                e -> assertThat(e.getInternalDetails()).contains("maximum recursion depth"));
    }

    /**
     * A duration that is not a whole number of microseconds fails on every dialect, and on SQLite
     * also one that is not a whole number of milliseconds, in a comparison or outside one (SPEC.md,
     * "Durations finer than a dialect keeps"): INTERVAL 0 MICROSECOND added nothing, and SQLite
     * adds '+0.0015 seconds' as 2 milliseconds.
     */
    @Test
    void durationsFinerThanADialectKeeps() throws Exception {
        for (Dialect dialect : List.of(PG, MYSQL, SQLITE, DUCKDB, BQ, SPARK)) {
            for (String cel : List.of(
                    "created_at + duration(\"1ns\") > created_at",
                    "created_at - duration(\"1500ns\") > created_at",
                    "(created_at + duration(\"1us1ns\")).getHours() == 1")) {
                assertUnsupported(cel, dialect);
            }
        }
        for (String cel : List.of(
                "created_at + duration(\"1500us\") > created_at",
                "created_at - duration(\"2us\") < timestamp(\"2024-01-01T00:20:00Z\")",
                "(created_at + duration(\"1500us\")).getMilliseconds() == 101")) {
            assertUnsupported(cel, SQLITE);
        }
        assertThat(convert("created_at + duration(\"1500us\") > created_at", PG))
            .isEqualTo("created_at + INTERVAL '1500 MICROSECOND' > created_at");
        assertThat(convert("created_at + duration(\"1500ms\") > created_at", SQLITE))
            .isEqualTo("julianday(created_at, '+1.5 seconds') > julianday(created_at)");
    }

    private static void assertUnsupported(String cel, Dialect dialect) {
        assertThatThrownBy(() -> convert(cel, dialect))
            .as("'%s' on %s", cel, dialect.name())
            .isInstanceOf(ConversionException.class)
            .hasMessage("Unsupported dialect feature");
    }

    @Test
    void timestampLiteralsParameterized() throws Exception {
        String cel = "created_at == timestamp(\"2024-03-08T15:25:07.5Z\")";
        assertThat(convertParameterized(cel, SQLITE).sql()).isEqualTo("julianday(created_at) = julianday(?)");
        assertThat(convertParameterized(cel, MYSQL).sql()).isEqualTo("created_at = CAST(? AS DATETIME(6))");
        assertThat(convertParameterized("timestamp(\"2024-03-08T15:25:07.500Z\") + duration(\"1s\")"
                + " == timestamp(\"2024-03-08T15:25:08.500Z\")", SQLITE).sql())
            .isEqualTo("julianday(?, '+1 seconds') = julianday(?)");
        assertThat(convertParameterized("(timestamp(\"2024-03-08T15:25:07Z\") + duration(\"100ms\"))"
                + ".getMilliseconds() == 100", SQLITE).sql())
            .isEqualTo("CAST(substr(strftime('%f', strftime('%Y-%m-%d %H:%M:%f', datetime(?), '+0.1 seconds')), 4)"
                + " AS INTEGER) = ?");
        assertThatThrownBy(() -> convert("created_at == timestamp(\"2024-03-08T15:25:07.123456Z\")", SQLITE))
            .isInstanceOf(ConversionException.class)
            .hasMessage("Unsupported dialect feature");
    }

    /**
     * A duration outside timestamp arithmetic, compared with a duration or the difference of two
     * timestamps, is an interval on PostgreSQL, DuckDB, BigQuery and Spark, and fails on MySQL,
     * SQLite and OpenSearch, which have no interval value that compares by length (suite SPEC.md,
     * "Durations outside timestamp arithmetic"). Arithmetic on a timestamp still converts.
     */
    @Test
    void durationsOutsideTimestampArithmetic() throws Exception {
        assertThat(convertDyn("duration(\"2s\") == duration(\"1s\")", PG)).isEqualTo("INTERVAL '2 SECOND' = INTERVAL '1 SECOND'");
        assertThat(convertDyn("updated_at - created_at < duration(\"1h\")", SPARK))
            .isEqualTo("updated_at - created_at < INTERVAL 1 HOUR");
        for (Dialect d : List.of(MYSQL, SQLITE, new OpenSearchDialect())) {
            for (String cel : List.of("duration(\"2s\") == duration(\"1s\")", "duration(\"2s\") > duration(\"1s\")",
                    "updated_at - created_at < duration(\"1h\")", "(updated_at - created_at).getSeconds() > 1")) {
                assertThatThrownBy(() -> convertDyn(cel, d)).as("%s on %s", cel, d.name())
                    .isInstanceOf(ConversionException.class)
                    .hasMessage("Unsupported dialect feature");
            }
            assertThat(convertDyn("created_at + duration(\"1h\") > updated_at", d)).isNotEmpty();
        }
    }

    /**
     * size() of map() or filter() of a list that may be NULL is NULL for a NULL list, as CEL
     * fails there; BigQuery stores no NULL array (suite SPEC.md, "NULL list columns").
     */
    @Test
    void sizeOfMapOrFilterOfANullableList() throws Exception {
        assertThat(convert("size(tags.map(t, t + \"!\")) > 0", PG)).isEqualTo(
            "CASE WHEN tags IS NOT NULL THEN COALESCE(ARRAY_LENGTH(ARRAY(SELECT t || '!' FROM UNNEST(tags) AS t), 1), 0) END > 0");
        assertThat(convert("size(tags.filter(t, t == \"a\")) > 0", BQ))
            .isEqualTo("ARRAY_LENGTH(ARRAY(SELECT t FROM UNNEST(tags) AS t WHERE t = 'a')) > 0");
        assertThat(convert("size(tags.filter(t, t == \"a\")) > 0", SPARK))
            .isEqualTo("array_size(filter(tags, t -> t = 'a')) > 0");
    }

    /**
     * Spark: inside exists() away from the top an element compared by == with any expression is
     * null-safe, and by != in any lambda; at the top == is not. Beside an operand that CEL may
     * reject the comparison is NULL where it fails, CASE WHEN F(e) THEN ... END; a literal, a
     * column or an element has no test, and a conditional tests its condition (suite SPEC.md,
     * "Comprehensions on Spark").
     */
    @Test
    void sparkElementComparedWithAnExpressionInsideExists() throws Exception {
        assertThat(convert("!tags.exists(t, t == name + \"!\")", SPARK))
            .isEqualTo("NOT exists(tags, t -> CASE WHEN concat(name, '!') IS NOT NULL THEN t <=> concat(name, '!') END)");
        assertThat(convert("!tags.exists(t, t != name + \"!\")", SPARK))
            .isEqualTo("NOT exists(tags, t -> CASE WHEN concat(name, '!') IS NOT NULL THEN NOT (t <=> concat(name, '!')) END)");
        assertThat(convert("tags.exists(t, t == name + \"!\")", SPARK))
            .isEqualTo("exists(tags, t -> t = concat(name, '!'))");
        assertThat(convert("tags.exists(t, t != name + \"!\")", SPARK))
            .isEqualTo("exists(tags, t -> CASE WHEN concat(name, '!') IS NOT NULL THEN NOT (t <=> concat(name, '!')) END)");
        assertThat(convert("!tags.exists(t, t == name)", SPARK)).isEqualTo("NOT exists(tags, t -> t <=> name)");
        assertThat(convert("!tags.exists(t, (adult ? name : \"x\") == t)", SPARK))
            .isEqualTo("NOT exists(tags, t -> CASE WHEN adult IS NOT NULL THEN (CASE adult WHEN TRUE THEN name "
                + "WHEN FALSE THEN 'x' END) <=> t END)");
        assertThat(convert("!tags.exists(t, t == (age > 1 ? name : name + \"!\"))", SPARK))
            .isEqualTo("NOT exists(tags, t -> CASE WHEN CASE age > 1 WHEN TRUE THEN TRUE WHEN FALSE THEN "
                + "concat(name, '!') IS NOT NULL END THEN t <=> (CASE age > 1 WHEN TRUE THEN name "
                + "WHEN FALSE THEN concat(name, '!') END) END)");
        assertThat(convert("!tags.exists(t, t == (age > 1 ? name : \"x\"))", SPARK))
            .isEqualTo("NOT exists(tags, t -> CASE WHEN (age > 1) IS NOT NULL THEN t <=> (CASE age > 1 WHEN TRUE "
                + "THEN name WHEN FALSE THEN 'x' END) END)");
        // The other dialects keep their forms: the test is Spark's.
        assertThat(convert("!tags.exists(t, t == name + \"!\")", PG))
            .isEqualTo("NOT (CASE WHEN tags IS NOT NULL THEN EXISTS (SELECT 1 FROM UNNEST(tags) AS t WHERE t = name || '!') END)");
    }

    /**
     * A timestamp minus a shifted timestamp is the difference of two timestamps, decided by the
     * types of both operands, and the shift stays timestamp arithmetic: the shifted timestamp is
     * never read as the duration of a shift (suite SPEC.md, "Durations outside timestamp
     * arithmetic").
     */
    @Test
    void timestampMinusAShiftedTimestamp() throws Exception {
        String cel = "updated_at - (created_at + duration(\"1h\")) == updated_at - (created_at + duration(\"2h\"))";
        assertThat(convertDyn(cel, PG)).isEqualTo(
            "updated_at - (created_at + INTERVAL '1 HOUR') = updated_at - (created_at + INTERVAL '2 HOUR')");
        assertThat(convertDyn(cel, DUCKDB)).isEqualTo(
            "updated_at - (created_at + INTERVAL 1 HOUR) = updated_at - (created_at + INTERVAL 2 HOUR)");
        assertThat(convertDyn(cel, SPARK)).isEqualTo(
            "updated_at - (created_at + INTERVAL 1 HOUR) = updated_at - (created_at + INTERVAL 2 HOUR)");
        assertThat(convertDyn(cel, BQ)).isEqualTo("updated_at - (TIMESTAMP_ADD(created_at, INTERVAL 1 HOUR))"
            + " = updated_at - (TIMESTAMP_ADD(created_at, INTERVAL 2 HOUR))");
        // The shift keeps its parentheses: updated_at - created_at + INTERVAL '8 HOUR' selects rows
        // 1, 2 and 3 of the suite's people fixture, the grouped form row 3 only (PostgreSQL 16,
        // DuckDB 1.4.5, 1.5.6 and 2.0.0).
        String shifted = "updated_at - (created_at + duration(\"8h\")) > duration(\"2904h\")";
        assertThat(convertDyn(shifted, PG)).isEqualTo("updated_at - (created_at + INTERVAL '8 HOUR') > INTERVAL '2904 HOUR'");
        assertThat(convertDyn(shifted, DUCKDB)).isEqualTo("updated_at - (created_at + INTERVAL 8 HOUR) > INTERVAL 2904 HOUR");
        assertThat(convertDyn(shifted, SPARK)).isEqualTo("updated_at - (created_at + INTERVAL 8 HOUR) > INTERVAL 2904 HOUR");
        for (Dialect d : List.of(MYSQL, SQLITE, new OpenSearchDialect())) {
            assertThatThrownBy(() -> convertDyn(cel, d)).as(d.name().toString())
                .isInstanceOf(ConversionException.class)
                .hasMessage("Unsupported dialect feature");
        }
    }

    /**
     * size() of a chain of map() and filter() is guarded by the list at the source of the chain,
     * in the function and the method form (suite SPEC.md, "NULL list columns").
     */
    @Test
    void sizeOfAChainedMapOrFilterIsGuardedByItsSourceList() throws Exception {
        for (String cel : List.of("size(tags.filter(x, x != \"bad\").map(y, y)) == 0",
                "tags.filter(x, x != \"bad\").map(y, y).size() == 0")) {
            assertThat(convert(cel, PG)).isEqualTo("CASE WHEN tags IS NOT NULL THEN COALESCE(ARRAY_LENGTH(ARRAY("
                + "SELECT y FROM UNNEST(ARRAY(SELECT x FROM UNNEST(tags) AS x WHERE x IS DISTINCT FROM 'bad')) AS y), 1), 0)"
                + " END = 0");
            assertThat(convert(cel, MYSQL)).isEqualTo("CASE WHEN tags IS NOT NULL THEN COALESCE(JSON_LENGTH(("
                + "SELECT JSON_ARRAYAGG(y.value) FROM (SELECT x.value AS value FROM JSON_TABLE(tags, '$[*]' "
                + "COLUMNS(value TEXT PATH '$')) AS x WHERE NOT (x.value <=> 'bad')) AS y)), 0) END = 0");
            assertThat(convert(cel, SQLITE)).isEqualTo("CASE WHEN tags IS NOT NULL THEN COALESCE(json_array_length(("
                + "SELECT json_group_array(y.value) FROM json_each((SELECT json_group_array(x.value) FROM json_each(tags)"
                + " AS x WHERE x.value IS NOT 'bad')) AS y)), 0) END = 0");
            assertThat(convert(cel, DUCKDB)).isEqualTo("CASE WHEN tags IS NOT NULL THEN COALESCE(array_length(ARRAY("
                + "SELECT y FROM UNNEST(ARRAY(SELECT x FROM UNNEST(tags) AS _t(x) WHERE x IS DISTINCT FROM 'bad'))"
                + " AS _t(y))), 0) END = 0");
            assertThat(convert(cel, BQ)).isEqualTo("ARRAY_LENGTH(ARRAY(SELECT y FROM UNNEST(ARRAY(SELECT x FROM "
                + "UNNEST(tags) AS x WHERE x IS DISTINCT FROM 'bad')) AS y)) = 0");
            assertThat(convert(cel, SPARK)).isEqualTo("array_size(transform(filter(tags, x -> NOT (x <=> 'bad')), y -> y)) = 0");
        }
        assertThat(convert("size(tags.map(x, x).filter(y, y != \"a\").map(z, z)) == 0", PG))
            .startsWith("CASE WHEN tags IS NOT NULL THEN ").endsWith(" END = 0");
    }

    /**
     * Spark: the null-safe flag of an exists() away from the top belongs to its lambda's binding
     * and holds only while its body is written: not in its list, where a column of the same name
     * may appear, and not in a nested lambda that reuses the name.
     */
    @Test
    void sparkBelowTopExistsFlagIsScopedToItsLambdaBody() throws Exception {
        assertThat(convert("!tags.exists(x, [1].all(x, x == age + 1))", SPARK))
            .isEqualTo("NOT exists(tags, x -> forall(array(1), x -> CASE WHEN age + 1 IS NOT NULL THEN x <=> age + 1 END))");
        // At the top the rule holds in no lambda, and a filter() lambda inside an exists() at the
        // top is not under it. Its predicate compares with a call, which may fail, so the filter()
        // is the strict aggregate() (suite v0.27.0).
        assertThat(convert("tags.exists(x, tags.filter(y, y == x + \"!\").size() > 0)", SPARK))
            .isEqualTo("exists(tags, x -> array_size(aggregate(tags, CAST(array() AS ARRAY<STRING>), (__result__, y) -> "
                + "CASE y = concat(x, '!') WHEN TRUE THEN concat(__result__, array(y)) WHEN FALSE THEN __result__ END)) > 0)");
        // Inside an exists() away from the top every lambda is, an outer element included.
        assertThat(convert("!tags.exists(x, tags.exists(y, x == y + \"!\"))", SPARK))
            .isEqualTo("NOT exists(tags, x -> exists(tags, y -> CASE WHEN concat(y, '!') IS NOT NULL "
                + "THEN x <=> concat(y, '!') END))");
        assertThat(convert("!tags.filter(t, !(name == t + \"!\")).exists(name, name == \"a\")", SPARK))
            .isEqualTo("NOT exists(aggregate(tags, CAST(array() AS ARRAY<STRING>), (__result__, t) -> CASE "
                + "NOT (name = concat(t, '!')) WHEN TRUE THEN concat(__result__, array(t)) WHEN FALSE THEN __result__ END), "
                + "name -> name <=> 'a')");
    }

    /** Spark: array_size(...) = 1 of exists_one() is parenthesized wherever it is an operand. */
    @Test
    void sparkExistsOneIsParenthesizedAsAnOperand() throws Exception {
        assertThat(convert("adult == tags.exists_one(x, x == \"a\")", SPARK))
            .isEqualTo("adult = (array_size(filter(tags, x -> x = 'a')) = 1)");
        assertThat(convert("!tags.exists_one(x, x == \"a\")", SPARK))
            .isEqualTo("NOT (array_size(filter(tags, x -> x = 'a')) = 1)");
        assertThat(convert("tags.exists_one(x, x == \"a\") || adult", SPARK))
            .isEqualTo("array_size(filter(tags, x -> x = 'a')) = 1 OR adult");
    }

    /**
     * Spark: the length of a computed list is array_size() with no COALESCE: NULL for a NULL list.
     * The size of a conditional is the conditional of the sizes (suite SPEC.md, "NULL list columns").
     */
    @Test
    void sparkLengthOfAComputedListIsNotCoalesced() throws Exception {
        assertThat(convert("size(adult ? tags : [\"a\"]) == 0", SPARK))
            .isEqualTo("CASE adult WHEN TRUE THEN array_size(tags) WHEN FALSE THEN array_size(array('a')) END = 0");
    }

    /**
     * SQLite: a subtracted duration or interval is negated by flipping the sign of its modifier,
     * which a conditional has none of; it is refused, in a comparison and outside one, where it
     * moved the timestamp the wrong way or gave NULL. Addition and literal forms still convert.
     */
    @Test
    void sqliteRefusesSubtractingAModifierItCannotNegate() throws Exception {
        for (String cel : List.of("created_at - (active ? duration(\"1h\") : duration(\"2h\")) < created_at",
                "(created_at - (active ? duration(\"1h\") : duration(\"2h\"))).getHours() == 1")) {
            assertThatThrownBy(() -> convert(cel, SQLITE)).as(cel)
                .isInstanceOf(ConversionException.class)
                .hasMessage("Unsupported dialect feature");
        }
        assertThat(convert("created_at + (active ? duration(\"1h\") : duration(\"2h\")) < created_at", SQLITE))
            .isEqualTo("julianday(created_at, (CASE active WHEN TRUE THEN '+1 hours' WHEN FALSE THEN '+2 hours' END))"
                + " < julianday(created_at)");
        assertThat(convert("created_at - duration(\"-90m\") < created_at", SQLITE))
            .isEqualTo("julianday(created_at, '+90 minutes') < julianday(created_at)");
    }

    /** A JSON variable of ints, the timestamp, and the sql-datetime types, for the round-2 review cases. */
    private static final CelCompiler REVIEW_COMPILER = CelCompilerFactory.standardCelCompilerBuilder()
        .setStandardMacros(CelStandardMacro.STANDARD_MACROS)
        .addLibraries(com.spandigital.cel2sql.sqltypes.SqlTypes.library())
        .addVar("string_int_map", MapType.create(SimpleType.STRING, SimpleType.INT))
        .addVar("string_uint_map", MapType.create(SimpleType.STRING, SimpleType.UINT))
        .addVar("tags", ListType.create(SimpleType.STRING))
        .addVar("adult", SimpleType.BOOL)
        .addVar("birthday", com.spandigital.cel2sql.sqltypes.SqlTypes.DATE)
        .addVar("created_at", SimpleType.TIMESTAMP)
        .addVar("updated_at", SimpleType.TIMESTAMP)
        .build();

    private static String convertReview(String cel, Dialect dialect) throws Exception {
        return Cel2Sql.convert(REVIEW_COMPILER.compile(cel).getAst(),
            ConvertOptions.defaults().withDialect(dialect).withJsonVariables("string_int_map", "string_uint_map"));
    }

    /**
     * A JSON uint in integer division is cast to the dialect's uint type, so that a value above
     * the largest int does not overflow a signed one: MySQL CAST(... AS SIGNED) of
     * 9223372036854775808 is negative (8.0, 8.4), where UNSIGNED gives 4611686018427387904
     * divided by 2; DuckDB's BIGINT cast fails (1.4.5, 1.5.6, 2.0.0).
     */
    @Test
    void jsonUintInDivisionIsCastToTheUintType() throws Exception {
        String cel = "string_uint_map.one / 2u == 0u";
        assertThat(convertReview(cel, MYSQL)).isEqualTo("CAST(string_uint_map->>'$.one' AS UNSIGNED) DIV 2 = 0");
        assertThat(convertReview(cel, DUCKDB)).isEqualTo("CAST(string_uint_map->>'one' AS UBIGINT) // 2 = 0");
        assertThat(convertReview("string_uint_map.one % 10u == 8u", MYSQL))
            .isEqualTo("MOD(CAST(string_uint_map->>'$.one' AS UNSIGNED), 10) = 8");
        assertThat(convertReview("string_int_map.one / 2 == 0", MYSQL))
            .isEqualTo("CAST(string_int_map->>'$.one' AS SIGNED) DIV 2 = 0");
    }

    /**
     * An accessor whose SQL is more than one term keeps its grouping as an operand of integer
     * division: SQLite (CAST(strftime('%m', created_at) AS INTEGER) - 1) / 2, not ... - 1 / 2.
     */
    @Test
    void compoundAccessorKeepsItsGroupingInIntegerDivision() throws Exception {
        assertThat(convertReview("created_at.getMonth() / 2 == 1", SQLITE))
            .isEqualTo("(CAST(strftime('%m', created_at) AS INTEGER) - 1) / 2 = 1");
        assertThat(convertReview("created_at.getMonth() / 2 == 1", MYSQL))
            .isEqualTo("(EXTRACT(MONTH FROM created_at) - 1) DIV 2 = 1");
        assertThat(convertReview("created_at.getMonth() / 2 == 1", BQ))
            .isEqualTo("DIV(EXTRACT(MONTH FROM created_at) - 1, 2) = 1");
        assertThat(convertReview("created_at.getDayOfWeek() / 2 == 1", new OpenSearchDialect()))
            .isEqualTo("(DAYOFWEEK(created_at) - 1) / 2 = 1");
    }

    /**
     * PostgreSQL's EXTRACT is numeric (14 and later), which / divides exactly: 2024 / 100 is
     * 20.24 (16, 17). As an operand of integer division, at any depth of its arithmetic, an
     * accessor is cast to BIGINT, one term. Elsewhere it keeps its form; the other dialects'
     * accessors are integers (DuckDB BIGINT, OpenSearch long or integer, 3.5.0).
     */
    @Test
    void postgresAccessorIsCastInIntegerDivision() throws Exception {
        assertThat(convertReview("created_at.getFullYear() / 100 == 20", PG))
            .isEqualTo("CAST(EXTRACT(YEAR FROM created_at) AS BIGINT) / 100 = 20");
        assertThat(convertReview("(created_at.getFullYear() + 1) / 100 == 20", PG))
            .isEqualTo("(CAST(EXTRACT(YEAR FROM created_at) AS BIGINT) + 1) / 100 = 20");
        assertThat(convertReview("created_at.getMonth() / 2 == 2", PG))
            .isEqualTo("CAST(EXTRACT(MONTH FROM created_at) - 1 AS BIGINT) / 2 = 2");
        assertThat(convertReview("2 / created_at.getMonth() == 0", PG))
            .isEqualTo("2 / NULLIF(CAST(EXTRACT(MONTH FROM created_at) - 1 AS BIGINT), 0) = 0");
        assertThat(convertReview("created_at.getMilliseconds() / 2 == 125", PG))
            .isEqualTo("CAST(FLOOR(EXTRACT(MILLISECONDS FROM created_at)) % 1000 AS BIGINT) / 2 = 125");
        assertThat(convertReview("created_at.getFullYear() % 100 == 24", PG))
            .isEqualTo("MOD(CAST(EXTRACT(YEAR FROM created_at) AS BIGINT), 100) = 24");
        assertThat(convertReview("created_at.getFullYear() * 2 == 4048", PG))
            .isEqualTo("EXTRACT(YEAR FROM created_at) * 2 = 4048");
        assertThat(convertReview("created_at.getFullYear() / 100 == 20", DUCKDB))
            .isEqualTo("EXTRACT(YEAR FROM created_at) // 100 = 20");
    }

    /** timestamp(n) of an int read from JSON casts the JSON text to the dialect's integer type first. */
    @Test
    void timestampOfAJsonIntCastsItToAnInteger() throws Exception {
        String cel = "timestamp(string_int_map.one) < created_at";
        assertThat(convertReview(cel, PG)).isEqualTo("to_timestamp(CAST(string_int_map->>'one' AS BIGINT)) < created_at");
        assertThat(convertReview(cel, MYSQL))
            .isEqualTo("TIMESTAMP '1970-01-01 00:00:00' + INTERVAL CAST(string_int_map->>'$.one' AS SIGNED) SECOND < created_at");
        assertThat(convertReview(cel, SQLITE))
            .isEqualTo("julianday(CAST(json_extract(string_int_map, '$.one') AS INTEGER), 'unixepoch') < julianday(created_at)");
        assertThat(convertReview(cel, DUCKDB)).isEqualTo("to_timestamp(CAST(string_int_map->>'one' AS BIGINT)) < created_at");
        assertThat(convertReview(cel, BQ))
            .isEqualTo("TIMESTAMP_SECONDS(CAST(JSON_VALUE(string_int_map, '$.one') AS INT64)) < created_at");
        assertThat(convertReview(cel, SPARK))
            .isEqualTo("CAST(CAST(get_json_object(string_int_map, '$.one') AS BIGINT) AS TIMESTAMP) < created_at");
        assertThat(convertReview(cel, new OpenSearchDialect()))
            .isEqualTo("FROM_UNIXTIME((string_int_map.one)) < created_at");
        assertThat(convertReview("timestamp(string_int_map.one).getHours() == 1", SQLITE))
            .isEqualTo("CAST(strftime('%H', datetime(CAST(json_extract(string_int_map, '$.one') AS INTEGER), 'unixepoch')) AS INTEGER) = 1");
    }

    /**
     * MySQL has no interval value: a conditional duration or interval, whose CASE would hold bare
     * INTERVAL branches (a syntax error on 8.0 and 8.4), is refused, added or subtracted.
     * OpenSearch evaluates the CASE (3.5.0), and the dialects with an interval value keep it.
     */
    @Test
    void mysqlRefusesAConditionalShift() throws Exception {
        for (String cel : List.of("created_at + (adult ? interval(1, HOUR) : interval(2, HOUR)) < created_at",
                "created_at - (adult ? interval(1, HOUR) : interval(2, HOUR)) < created_at",
                "created_at - (adult ? duration(\"1h\") : duration(\"2h\")) < created_at",
                "birthday + (adult ? interval(1, DAY) : interval(2, DAY)) < birthday")) {
            assertThatThrownBy(() -> convertReview(cel, MYSQL)).as(cel)
                .isInstanceOf(ConversionException.class)
                .hasMessage("Unsupported dialect feature");
        }
        assertThat(convertReview("created_at + interval(1, HOUR) < created_at", MYSQL))
            .isEqualTo("created_at + INTERVAL 1 HOUR < created_at");
        assertThat(convertReview("created_at + (adult ? interval(1, HOUR) : interval(2, HOUR)) < created_at",
                new OpenSearchDialect()))
            .isEqualTo("DATE_ADD(created_at, (CASE adult = true WHEN TRUE THEN INTERVAL 1 HOUR WHEN FALSE THEN INTERVAL 2 HOUR END))"
                + " < created_at");
        assertThat(convertReview("created_at + (adult ? interval(1, HOUR) : interval(2, HOUR)) < created_at", PG))
            .isEqualTo("created_at + (CASE adult WHEN TRUE THEN INTERVAL '1 HOUR' WHEN FALSE THEN INTERVAL '2 HOUR' END) < created_at");
    }

    /** A shifted timestamp is grouped as the target of a zoned accessor: AT TIME ZONE binds more tightly than +. */
    @Test
    void zonedAccessorGroupsAShiftedTimestamp() throws Exception {
        assertThat(convertReview("(created_at + interval(1, HOUR)).getHours(\"UTC\") == 1", PG))
            .isEqualTo("EXTRACT(HOUR FROM (created_at + INTERVAL '1 HOUR') AT TIME ZONE 'UTC') = 1");
        assertThat(convertReview("(created_at - duration(\"1h\")).getMinutes(\"Asia/Tokyo\") == 1", DUCKDB))
            .isEqualTo("EXTRACT(MINUTE FROM (created_at - INTERVAL 1 HOUR) AT TIME ZONE 'Asia/Tokyo') = 1");
        assertThat(convertReview("(created_at + duration(\"1h\")).getHours(\"UTC\") == 1", SPARK))
            .isEqualTo("EXTRACT(HOUR FROM from_utc_timestamp((created_at + INTERVAL 1 HOUR), 'UTC')) = 1");
        assertThat(convertReview("(created_at + duration(\"1h\")).getHours(\"UTC\") == 1", BQ))
            .isEqualTo("EXTRACT(HOUR FROM (TIMESTAMP_ADD(created_at, INTERVAL 1 HOUR)) AT TIME ZONE 'UTC') = 1");
        assertThat(convertReview("created_at.getHours(\"UTC\") == 1", PG))
            .isEqualTo("EXTRACT(HOUR FROM created_at AT TIME ZONE 'UTC') = 1");
    }

    /** exists_one() on Spark counts with the dialect's NULL-preserving length (writeSplitLength). */
    @Test
    void existsOneUsesTheDialectsListLength() throws Exception {
        Dialect spark = new SparkDialect();
        Dialect custom = (Dialect) java.lang.reflect.Proxy.newProxyInstance(Dialect.class.getClassLoader(),
            new Class<?>[] {Dialect.class}, (proxy, method, args) -> {
                if (method.getName().equals("writeSplitLength")) {
                    StringBuilder w = (StringBuilder) args[0];
                    w.append("my_len(");
                    ((com.spandigital.cel2sql.dialect.SqlWriter) args[1]).write();
                    w.append(')');
                    return null;
                }
                try {
                    return method.invoke(spark, args);
                } catch (java.lang.reflect.InvocationTargetException e) {
                    throw e.getCause();
                }
            });
        assertThat(convertReview("tags.exists_one(x, x == \"a\")", custom)).isEqualTo("my_len(filter(tags, x -> x = 'a')) = 1");
        assertThat(convertReview("tags.exists_one(x, x == \"a\")", spark)).isEqualTo("array_size(filter(tags, x -> x = 'a')) = 1");
    }

    /** SQL text does not depend on the default locale: the Turkish dotless i stays out of the units. */
    @Test
    void outputIsLocaleIndependent() throws Exception {
        java.util.Locale saved = java.util.Locale.getDefault();
        try {
            java.util.Locale.setDefault(java.util.Locale.forLanguageTag("tr-TR"));
            assertThat(convertReview("birthday + interval(1, MINUTE) < birthday", SQLITE))
                .isEqualTo("date(birthday, '+'||1||' minutes') < birthday");
            assertThat(convertReview("created_at + duration(\"90m\") < created_at", SQLITE))
                .isEqualTo("julianday(created_at, '+90 minutes') < julianday(created_at)");
        } finally {
            java.util.Locale.setDefault(saved);
        }
    }

    /**
     * A timestamp moved by a sum or difference of durations is moved by each in turn, with the
     * sign each has in the whole (suite SPEC.md, "Durations"), on every dialect: the moves follow
     * each other, or nest where the dialect writes a function. A difference of timestamps keeps
     * its grouping.
     */
    @Test
    void compoundDurationShiftMovesByEachDuration() throws Exception {
        String cel = "created_at - (duration(\"10s\") + duration(\"1s\")) < created_at";
        assertThat(convertReview(cel, PG)).isEqualTo("created_at - INTERVAL '10 SECOND' - INTERVAL '1 SECOND' < created_at");
        assertThat(convertReview(cel, DUCKDB)).isEqualTo("created_at - INTERVAL 10 SECOND - INTERVAL 1 SECOND < created_at");
        assertThat(convertReview(cel, SPARK)).isEqualTo("created_at - INTERVAL 10 SECOND - INTERVAL 1 SECOND < created_at");
        assertThat(convertReview(cel, MYSQL)).isEqualTo("created_at - INTERVAL 10 SECOND - INTERVAL 1 SECOND < created_at");
        assertThat(convertReview(cel, SQLITE))
            .isEqualTo("julianday(created_at, '-10 seconds', '-1 seconds') < julianday(created_at)");
        assertThat(convertReview(cel, new OpenSearchDialect()))
            .isEqualTo("DATE_SUB(DATE_SUB(created_at, INTERVAL 10 SECOND), INTERVAL 1 SECOND) < created_at");
        String difference = "created_at - (duration(\"10s\") - (duration(\"1s\") + duration(\"2s\"))) < created_at";
        assertThat(convertReview(difference, PG))
            .isEqualTo("created_at - INTERVAL '10 SECOND' + INTERVAL '1 SECOND' + INTERVAL '2 SECOND' < created_at");
        assertThat(convertReview(difference, BQ)).isEqualTo("TIMESTAMP_ADD(TIMESTAMP_ADD(TIMESTAMP_SUB(created_at, "
            + "INTERVAL 10 SECOND), INTERVAL 1 SECOND), INTERVAL 2 SECOND) < created_at");
        assertThat(convertReview("(created_at - (duration(\"10s\") + duration(\"1s\"))).getHours() == 1", SQLITE))
            .isEqualTo("CAST(strftime('%H', strftime('%Y-%m-%d %H:%M:%f', strftime('%Y-%m-%d %H:%M:%f', created_at, "
                + "'-10 seconds'), '-1 seconds')) AS INTEGER) = 1");
        assertThat(convertReview("created_at - (updated_at - (created_at + interval(1, HOUR))) < created_at", PG))
            .isEqualTo("created_at - (updated_at - (created_at + INTERVAL '1 HOUR')) < created_at");
        assertThat(convertReview("created_at + duration(\"1h\") + duration(\"1s\") < created_at", PG))
            .isEqualTo("created_at + INTERVAL '1 HOUR' + INTERVAL '1 SECOND' < created_at");
        // A sum of durations that is not a move is still a duration outside timestamp arithmetic.
        for (Dialect d : List.of(MYSQL, SQLITE, new OpenSearchDialect())) {
            assertThatThrownBy(() -> convertReview("duration(\"10s\") + duration(\"1s\") > duration(\"1s\")", d))
                .as(d.name().toString())
                .isInstanceOf(ConversionException.class)
                .hasMessage("Unsupported dialect feature");
        }
    }

    /**
     * duration + timestamp is written timestamp + duration, and each operand is grouped by the
     * side it is written on: a difference of timestamps written on the right keeps its
     * parentheses.
     */
    @Test
    void durationPlusTimestampGroupsByTheWrittenSide() throws Exception {
        assertThat(convertReview("(updated_at - created_at) + created_at < created_at", PG))
            .isEqualTo("created_at + (updated_at - created_at) < created_at");
        assertThat(convertReview("(updated_at - created_at) + created_at < created_at", DUCKDB))
            .isEqualTo("created_at + (updated_at - created_at) < created_at");
        assertThat(convertReview("(duration(\"1s\") + duration(\"2s\")) + created_at < created_at", PG))
            .isEqualTo("created_at + INTERVAL '1 SECOND' + INTERVAL '2 SECOND' < created_at");
        assertThat(convertReview("duration(\"1h\") + created_at < created_at", PG))
            .isEqualTo("created_at + INTERVAL '1 HOUR' < created_at");
        assertThat(convertReview("duration(\"1h\") + (created_at + duration(\"1s\")) < created_at", PG))
            .isEqualTo("created_at + INTERVAL '1 SECOND' + INTERVAL '1 HOUR' < created_at");
    }
}
