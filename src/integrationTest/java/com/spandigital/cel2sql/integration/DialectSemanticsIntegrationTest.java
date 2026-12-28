package com.spandigital.cel2sql.integration;

import com.spandigital.cel2sql.Cel2Sql;
import com.spandigital.cel2sql.ConvertResult;
import com.spandigital.cel2sql.conformance.Environments;
import com.spandigital.cel2sql.conformance.Suite;
import com.spandigital.cel2sql.dialect.Dialect;
import com.spandigital.cel2sql.dialect.duckdb.DuckDbDialect;
import com.spandigital.cel2sql.dialect.mysql.MySqlDialect;
import com.spandigital.cel2sql.dialect.postgres.PostgresDialect;
import com.spandigital.cel2sql.dialect.sqlite.SqliteDialect;
import com.spandigital.cel2sql.error.ConversionException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Runs, on real databases, the conversions whose SQL differs by dialect because the plain form
 * means something else there: booleans cast to int and to string, the length of a string in
 * characters, timestamp accessors that take a time zone, regular expressions, negative
 * intervals, list concatenation, split(), JSON access after an operator, and access into the JSON
 * columns of a row-typed variable.
 *
 * <p>The table is the conformance suite's {@code people} fixture. Most checks compare two
 * conditions that CEL defines to select the same rows, so they do not depend on its contents.</p>
 */
@Testcontainers
class DialectSemanticsIntegrationTest {

    @Container
    static final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    static final MySQLContainer<?> mysql = new MySQLContainer<>("mysql:8.0");

    private static final Map<String, Dialect> DIALECTS = Map.of(
        "postgresql", new PostgresDialect(),
        "mysql", new MySqlDialect(),
        "sqlite", new SqliteDialect(),
        "duckdb", new DuckDbDialect());

    private static ConformanceEngines engines;
    private static Environments.Built env;
    private static Environments.Built extEnv;
    private static Environments.Built productEnv;
    private static Environments.Built dateTimeEnv;

    @BeforeAll
    static void setUp() throws Exception {
        Suite suite = Suite.load(Suite.defaultDir());
        env = Environments.build("default", suite.environments().get("default"), false);
        extEnv = Environments.build("default", suite.environments().get("default"), true);
        productEnv = Environments.build("product", suite.environments().get("product"), false);
        dateTimeEnv = Environments.build("sql-datetime", suite.environments().get("sql-datetime"), false);
        engines = new ConformanceEngines(suite);
        engines.add("postgresql", DriverManager.getConnection(
            postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword()));
        Properties mysqlProperties = new Properties();
        mysqlProperties.setProperty("user", mysql.getUsername());
        mysqlProperties.setProperty("password", mysql.getPassword());
        mysqlProperties.setProperty("characterEncoding", "UTF-8");
        engines.add("mysql", DriverManager.getConnection(mysql.getJdbcUrl(), mysqlProperties));
        engines.add("sqlite", DriverManager.getConnection("jdbc:sqlite::memory:"));
        engines.add("duckdb", DriverManager.getConnection("jdbc:duckdb:"));
    }

    @AfterAll
    static void tearDown() throws SQLException {
        if (engines != null) {
            engines.close();
        }
    }

    /** The ids of the people the CEL condition selects on the engine. */
    private static Set<Long> ids(String engine, String cel) throws Exception {
        String sql = Cel2Sql.convert(env.compiler().compile(cel).getAst(), env.options(DIALECTS.get(engine)));
        try {
            return new TreeSet<>(engines.queryIds(engine, "SELECT id FROM people WHERE " + sql, null));
        } catch (SQLException e) {
            throw new AssertionError("CEL '" + cel + "' -> " + sql + " failed on " + engine + ": " + e.getMessage(), e);
        }
    }

    private static Set<Long> everyone(String engine) throws Exception {
        return ids(engine, "true");
    }

    /** Asserts that two conditions select the same people, and at least one of them. */
    private static void assertSameRows(String engine, String cel, String sameAs) throws Exception {
        Set<Long> expected = ids(engine, sameAs);
        assertThat(expected).as("'%s' on %s selects something", sameAs, engine).isNotEmpty();
        assertThat(ids(engine, cel)).as("'%s' selects the rows of '%s' on %s", cel, sameAs, engine).isEqualTo(expected);
    }

    // ===== booleans =====

    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "mysql", "sqlite", "duckdb"})
    void boolToInt(String engine) throws Exception {
        assertSameRows(engine, "int(adult) == 0", "!adult");
        assertSameRows(engine, "int(age > 18) == 1", "age > 18");
        // Row 29's age is NULL, on which CEL fails.
        assertSameRows(engine, "int(adult && active) + age > age", "adult && active && age >= 0");
        // The other conversions to int still work.
        assertSameRows(engine, "int(\"42\") == 42", "true");
        assertSameRows(engine, "int(created_at) > 0", "true");
    }

    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "mysql", "sqlite", "duckdb"})
    void boolToString(String engine) throws Exception {
        assertSameRows(engine, "string(false) == \"false\"", "true");
        assertSameRows(engine, "string(adult) == \"true\"", "adult");
        assertSameRows(engine, "string(age > 18) == \"true\"", "age > 18");
        assertThat(ids(engine, "string(adult) == \"1\" || string(adult) == \"0\"")).isEmpty();
    }

    /** The fixture has a row whose adult is NULL. Its string is NULL too, not "false". */
    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "mysql", "sqlite", "duckdb"})
    void stringOfANullBooleanIsNull(String engine) throws Exception {
        Set<Long> known = ids(engine, "adult == true || adult == false");
        assertThat(known).isNotEmpty().isNotEqualTo(everyone(engine));
        assertThat(ids(engine, "string(adult) == \"true\" || string(adult) == \"false\"")).isEqualTo(known);
        assertThat(ids(engine, "string(adult && active) == \"true\" || string(adult && active) == \"false\""))
            .doesNotContainAnyElementsOf(ids(engine, "adult != true && adult != false && active"));
    }

    // ===== string length =====

    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "mysql", "sqlite", "duckdb"})
    void sizeOfAStringCountsCharacters(String engine) throws Exception {
        // zoë is three characters and four bytes in UTF-8.
        assertSameRows(engine, "size(name) == 3 && name == \"zoë\"", "name == \"zoë\"");
        assertSameRows(engine, "size(\"zoë\") == 3", "true");
        assertThat(ids(engine, "size(\"zoë\") == 4")).isEmpty();
    }

    // ===== size of bytes =====

    /** The ids of the people the CEL condition selects on the engine, with bound parameters. */
    private static Set<Long> idsParameterized(String engine, String cel) throws Exception {
        ConvertResult result = Cel2Sql.convertParameterized(env.compiler().compile(cel).getAst(),
            env.options(DIALECTS.get(engine)));
        try {
            return new TreeSet<>(engines.queryIds(engine, "SELECT id FROM people WHERE " + result.sql(),
                result.parameters()));
        } catch (SQLException e) {
            throw new AssertionError("CEL '" + cel + "' -> " + result.sql() + " failed on " + engine + ": "
                + e.getMessage(), e);
        }
    }

    /**
     * size() of a bytes literal counts its bytes on every engine, inline and bound: the literal
     * is written as a binary value by itself, '\xc3ab'::bytea on PostgreSQL and
     * '\xC3\xAB'::BLOB on DuckDB, and never as text whose characters would be counted.
     */
    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "mysql", "sqlite", "duckdb"})
    void sizeOfABytesLiteralCountsBytes(String engine) throws Exception {
        Set<Long> everyone = everyone(engine);
        for (String cel : new String[] {
            // ë and zoë written as text: their UTF-8 encoding, 2 and 4 bytes.
            "size(b\"ë\") == 2",
            "size(b\"zoë\") == 4",
            // The same bytes written as escapes.
            "size(b\"\\xc3\\xab\") == 2",
            "size(b\"\\303\\253\") == 2",
            // A quote, a backslash and a zero byte, which must reach the engine as bytes.
            "size(b\"'\\\\\\x00\") == 3",
            "size(b\"\\x00\\x00\\xff\") == 3",
            "size(b\"\") == 0",
            "b\"zoë\".size() == 4"}) {
            assertThat(ids(engine, cel)).as("'%s' on %s", cel, engine).isEqualTo(everyone);
            assertThat(idsParameterized(engine, cel)).as("'%s' bound on %s", cel, engine).isEqualTo(everyone);
        }
        // Not the number of characters of the bytes as text, nor of their escapes.
        assertThat(ids(engine, "size(b\"zoë\") == 3")).isEmpty();
        assertThat(ids(engine, "size(b\"\\xc3\\xab\") == 6")).isEmpty();
        assertThat(ids(engine, "size(b\"\\xc3\\xab\") == 8")).isEmpty();
    }

    /**
     * size() of a bytes column counts its bytes: row 22's data is zoë in UTF-8, four bytes, and
     * row 3's four ASCII bytes. On DuckDB, which has no LENGTH for a BLOB, it is octet_length.
     */
    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "mysql", "sqlite", "duckdb"})
    void sizeOfABytesColumnCountsBytes(String engine) throws Exception {
        assertThat(ids(engine, "data.size() == 4")).containsExactly(3L, 22L);
        assertThat(idsParameterized(engine, "size(data) == 4")).containsExactly(3L, 22L);
        assertThat(ids(engine, "size(data) == 3")).doesNotContain(22L);
        assertThat(ids(engine, "size(data) == 0")).containsExactly(2L);
    }

    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "mysql"})
    void endsWithAColumnCountsCharacters(String engine) throws Exception {
        assertSameRows(engine, "\"xzoë\".endsWith(name)", "name == \"zoë\"");
    }

    // ===== timestamp accessors with a time zone =====

    static Stream<Arguments> zonedAccessors() {
        return Stream.of("postgresql", "mysql", "duckdb").flatMap(engine ->
            Stream.of("getFullYear", "getMonth", "getDate", "getDayOfMonth", "getHours", "getMinutes", "getSeconds",
                    "getMilliseconds", "getDayOfYear", "getDayOfWeek")
                .map(accessor -> Arguments.of(engine, accessor)));
    }

    /** Tokyo is nine hours ahead of UTC all year, so a field read there is the field nine hours on. */
    @ParameterizedTest(name = "{1} [{0}]")
    @MethodSource("zonedAccessors")
    void accessorReadsTheFieldInTheZone(String engine, String accessor) throws Exception {
        assertSameRows(engine,
            "created_at." + accessor + "(\"Asia/Tokyo\") == (created_at + duration(\"9h\"))." + accessor + "()",
            "true");
        assertSameRows(engine, "created_at." + accessor + "(\"UTC\") == created_at." + accessor + "()", "true");
    }

    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "mysql", "duckdb"})
    void zoneChangesTheResult(String engine) throws Exception {
        // 23:30 on 31 December 2023 in UTC is 08:30 on 1 January 2024 in Tokyo.
        String row = "created_at == timestamp(\"2023-12-31T23:30:00Z\")";
        assertSameRows(engine, row + " && created_at.getFullYear() == 2023 && created_at.getHours() == 23", row);
        assertSameRows(engine, row + " && created_at.getFullYear(\"Asia/Tokyo\") == 2024"
            + " && created_at.getHours(\"Asia/Tokyo\") == 8 && created_at.getMinutes(\"Asia/Tokyo\") == 30"
            + " && created_at.getDate(\"Asia/Tokyo\") == 1", row);
        assertThat(ids(engine, "created_at.getHours(\"Asia/Tokyo\") == created_at.getHours()")).isEmpty();
        assertThat(everyone(engine)).isNotEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {"getFullYear", "getMonth", "getDate", "getDayOfMonth", "getHours", "getMinutes",
        "getSeconds", "getMilliseconds", "getDayOfYear", "getDayOfWeek"})
    void sqliteRefusesAZone(String accessor) throws Exception {
        var ast = env.compiler().compile("created_at." + accessor + "(\"Asia/Tokyo\") == 1").getAst();
        assertThatThrownBy(() -> Cel2Sql.convert(ast, env.options(DIALECTS.get("sqlite"))))
            .isInstanceOf(ConversionException.class)
            .hasMessage("Unsupported operation");
        // Without a zone the accessor still runs.
        assertSameRows("sqlite", "created_at." + accessor + "() >= 0", "true");
    }

    // ===== timestamp accessors: the values of the CEL language definition =====

    private static String all(String zone, int year, int month, int date, int dayOfMonth, int dayOfWeek, int dayOfYear,
                              int hours, int minutes, int seconds, int milliseconds) {
        String z = zone == null ? "" : "\"" + zone + "\"";
        return "created_at.getFullYear(" + z + ") == " + year
            + " && created_at.getMonth(" + z + ") == " + month
            + " && created_at.getDate(" + z + ") == " + date
            + " && created_at.getDayOfMonth(" + z + ") == " + dayOfMonth
            + " && created_at.getDayOfWeek(" + z + ") == " + dayOfWeek
            + " && created_at.getDayOfYear(" + z + ") == " + dayOfYear
            + " && created_at.getHours(" + z + ") == " + hours
            + " && created_at.getMinutes(" + z + ") == " + minutes
            + " && created_at.getSeconds(" + z + ") == " + seconds
            + " && created_at.getMilliseconds(" + z + ") == " + milliseconds;
    }

    /** Row 23 is Friday 8 March 2024, 15:25:07.123 UTC: the 68th day of a leap year. */
    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "mysql", "sqlite", "duckdb"})
    void everyAccessorInUtc(String engine) throws Exception {
        assertThat(ids(engine, all(null, 2024, 2, 8, 7, 5, 67, 15, 25, 7, 123))).containsExactly(23L);
        // Row 25 is Saturday 31 December 2022, 20:00:00 UTC: the last day of the year.
        assertThat(ids(engine, all(null, 2022, 11, 31, 30, 6, 364, 20, 0, 0, 0))).containsExactly(25L);
    }

    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "mysql", "duckdb"})
    void everyAccessorInAZone(String engine) throws Exception {
        // In Tokyo row 23 is Saturday 9 March 2024, 00:25:07.123: the day, and the day of the
        // week, of the month and of the year, have all moved on.
        assertThat(ids(engine, all("Asia/Tokyo", 2024, 2, 9, 8, 6, 68, 0, 25, 7, 123))).containsExactly(23L);
        // In Tokyo row 25 is Sunday 1 January 2023, 05:00:00: the year has changed, and every
        // zero-based accessor is at zero.
        assertThat(ids(engine, all("Asia/Tokyo", 2023, 0, 1, 0, 0, 0, 5, 0, 0, 0))).containsExactly(25L);
    }

    /**
     * Two fixture rows have a fraction of a second: row 23 (.123) and row 26 (.2504, which is not
     * a whole number of milliseconds). getSeconds drops the fraction on every engine.
     */
    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "mysql", "sqlite", "duckdb"})
    void secondsAreWholeAndMillisecondsAreTheFraction(String engine) throws Exception {
        assertSameRows(engine, "created_at.getSeconds() >= 0 && created_at.getSeconds() <= 59", "true");
        assertSameRows(engine, "created_at.getMilliseconds() >= 0 && created_at.getMilliseconds() <= 999", "true");
        assertThat(ids(engine, "created_at.getMilliseconds() > 0")).containsExactly(23L, 26L);
        assertThat(ids(engine, "created_at.getMilliseconds() == 250")).containsExactly(26L);
        assertThat(ids(engine, "created_at.getSeconds() == 7 && created_at.getMilliseconds() == 123")).containsExactly(23L);
    }

    /** Row 23's value of each accessor, in UTC and in Tokyo. */
    private static final Map<String, int[]> ROW_23 = Map.of(
        "getFullYear", new int[] {2024, 2024},
        "getMonth", new int[] {2, 2},
        "getDate", new int[] {8, 9},
        "getDayOfMonth", new int[] {7, 8},
        "getDayOfWeek", new int[] {5, 6},
        "getDayOfYear", new int[] {67, 68},
        "getHours", new int[] {15, 0},
        "getMinutes", new int[] {25, 25},
        "getSeconds", new int[] {7, 7},
        "getMilliseconds", new int[] {123, 123});

    static Stream<Arguments> accessorsInArithmeticOnEveryEngine() {
        return Stream.of("postgresql", "mysql", "sqlite", "duckdb").flatMap(engine ->
            ROW_23.keySet().stream().sorted().map(accessor -> Arguments.of(engine, accessor)));
    }

    /**
     * Every accessor as an operand of arithmetic and of unary minus, with and without a zone:
     * each condition holds exactly where the accessor has row 23's value, which a form missing
     * its parentheses (10 * E - 1, -E - 1, 100 - E - 1) would not.
     */
    @ParameterizedTest(name = "{1} [{0}]")
    @MethodSource("accessorsInArithmeticOnEveryEngine")
    void everyAccessorInArithmetic(String engine, String accessor) throws Exception {
        int[] values = ROW_23.get(accessor);
        String[] zones = "sqlite".equals(engine) ? new String[] {""} : new String[] {"", "\"Asia/Tokyo\""};
        for (int z = 0; z < zones.length; z++) {
            String a = "created_at." + accessor + "(" + zones[z] + ")";
            int v = values[z];
            String same = a + " == " + v;
            assertSameRows(engine, "10 * " + a + " == " + (10 * v), same);
            assertSameRows(engine, a + " * 10 == " + (10 * v), same);
            assertSameRows(engine, "100 - " + a + " == " + (100 - v), same);
            assertSameRows(engine, a + " - 100 == " + (v - 100), same);
            assertSameRows(engine, a + " + 1 == " + (v + 1), same);
            assertSameRows(engine, "-" + a + " == " + (-v), same);
            assertSameRows(engine, "-" + a + " * 2 == " + (-2 * v), same);
            assertThat(ids(engine, same)).as("%s on %s", same, engine).contains(23L);
        }
    }

    /** An accessor inside arithmetic is parenthesized, so the arithmetic applies to its value. */
    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "mysql", "sqlite", "duckdb"})
    void accessorsInArithmetic(String engine) throws Exception {
        assertSameRows(engine, "10 - created_at.getDayOfMonth() == 3", "created_at.getDayOfMonth() == 7");
        assertSameRows(engine, "created_at.getDayOfWeek() * 3 == 15", "created_at.getDayOfWeek() == 5");
        assertSameRows(engine, "created_at.getDayOfYear() * 2 == 134", "created_at.getDayOfYear() == 67");
        assertSameRows(engine, "created_at.getMilliseconds() * 2 == 246", "created_at.getMilliseconds() == 123");
    }

    // ===== regular expressions =====

    /** matches() finds the pattern anywhere in the string; on DuckDB before 2.0 ~ had to match all of it. */
    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "mysql", "duckdb"})
    void matchesFindsThePatternAnywhere(String engine) throws Exception {
        assertSameRows(engine, "name.matches(\"a\")", "name.contains(\"a\")");
        assertSameRows(engine, "name.matches(\"^a\")", "name.startsWith(\"a\")");
    }

    /** CEL's function form is the member form. */
    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "mysql", "duckdb"})
    void matchesFunctionForm(String engine) throws Exception {
        assertSameRows(engine, "matches(name, \"a+\")", "name.matches(\"a+\")");
    }

    /**
     * (?i): DuckDB before 2.0 has no ~* operator, and on MySQL REGEXP follows the column's
     * collation, which compares case-sensitively in the fixture, so the flag must be kept.
     */
    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "mysql", "duckdb"})
    void caseInsensitiveMatch(String engine) throws Exception {
        assertSameRows(engine, "name.matches(\"(?i)A\")", "name.matches(\"a\") || name.matches(\"A\")");
        assertThat(ids(engine, "name.matches(\"^alice$\")")).isEmpty();
    }

    /**
     * A pattern that is a column is passed to the engine with the dialect's own operator:
     * name ~ pattern is a syntax error on MySQL and must match the whole string on DuckDB before 2.0.
     */
    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "mysql", "duckdb"})
    void patternFromAColumn(String engine) throws Exception {
        assertSameRows(engine, "matches(name, pattern)", "name.matches(pattern)");
    }

    // ===== list concatenation =====

    /** On MySQL || is logical OR; the JSON arrays are joined with JSON_MERGE_PRESERVE. */
    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "mysql", "duckdb"})
    void listConcatenation(String engine) throws Exception {
        // Row 28's lists are NULL, on which CEL fails.
        assertSameRows(engine, "size(tags + string_list) == size(tags) + size(string_list)",
            "size(tags) >= 0 && size(string_list) >= 0");
    }

    // ===== split() =====

    private static Set<Long> extIds(String engine, String cel) throws Exception {
        String sql = Cel2Sql.convert(extEnv.compiler().compile(cel).getAst(), extEnv.options(DIALECTS.get(engine)));
        return new TreeSet<>(engines.queryIds(engine, "SELECT id FROM people WHERE " + sql, null));
    }

    /** MySQL has no function that splits a string into an array, so split() is refused there. */
    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "mysql", "sqlite", "duckdb"})
    void split(String engine) throws Exception {
        String cel = "name.split(\" \").size() == 3";
        if (engine.equals("mysql") || engine.equals("sqlite")) {
            assertThatThrownBy(() -> extIds(engine, cel))
                .isInstanceOf(ConversionException.class)
                .hasMessage("Unsupported operation");
        } else {
            assertThat(extIds(engine, cel)).containsExactly(17L, 21L);
        }
    }

    /**
     * The split of a NULL string is NULL, and so is its length, as CEL fails on null.split()
     * (conformance SPEC.md, "Splitting a string"). Up to 0.13.0 a COALESCE(..., 0) made it 0, so
     * that a length compared with 0 selected the rows whose pattern is NULL. The suite's fixtures
     * hold no NULL name, so its cases do not tell the two apart; pattern is NULL in most rows.
     */
    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "duckdb"})
    void lengthOfTheSplitOfANullStringIsNull(String engine) throws Exception {
        Set<Long> withPattern = extIds(engine, "size(pattern) >= 0");
        assertThat(withPattern).isNotEmpty().isNotEqualTo(extIds(engine, "true"));
        for (String cel : new String[] {
                "pattern.split(\" \").size() == 0",
                "size(pattern.split(\" \")) == 0",
                "pattern.split(\" \", 2).size() == 0",
                "pattern.split(\" \").size() < 1"}) {
            assertThat(extIds(engine, cel)).as("'%s' on %s", cel, engine).isEmpty();
            assertThat(extIdsParameterized(engine, cel)).as("'%s' on %s, parameterized", cel, engine).isEmpty();
        }
        for (String cel : new String[] {
                "pattern.split(\" \").size() >= 1",
                "!(pattern.split(\" \").size() == 0)",
                "pattern.split(\" \", 2).size() >= 1"}) {
            assertThat(extIds(engine, cel)).as("'%s' on %s", cel, engine).isEqualTo(withPattern);
            assertThat(extIdsParameterized(engine, cel)).as("'%s' on %s, parameterized", cel, engine)
                .isEqualTo(withPattern);
        }
    }

    /**
     * A split with a limit of 1 is CASE WHEN s IS NOT NULL THEN <list of s> END, which an index
     * puts in parentheses (the suite indexes a limit of 2 only, strings/split_limit_rest).
     */
    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "duckdb"})
    void indexOfASplitWithALimitOfOne(String engine) throws Exception {
        Set<Long> named = extIds(engine, "size(name) >= 0");
        assertThat(named).isNotEmpty();
        assertThat(extIds(engine, "name.split(\" \", 1)[0] == name")).isEqualTo(named);
        assertThat(extIdsParameterized(engine, "name.split(\" \", 1)[0] == name")).isEqualTo(named);
    }

    // ===== SUBSTRING start and length =====

    private static Set<Long> extIdsParameterized(String engine, String cel) throws Exception {
        ConvertResult result = Cel2Sql.convertParameterized(extEnv.compiler().compile(cel).getAst(),
            extEnv.options(DIALECTS.get(engine)));
        try {
            return new TreeSet<>(engines.queryIds(engine, "SELECT id FROM people WHERE " + result.sql(),
                result.parameters()));
        } catch (SQLException e) {
            throw new AssertionError("CEL '" + cel + "' -> " + result.sql() + " failed on " + engine + ": "
                + e.getMessage(), e);
        }
    }

    private static Set<Long> extIdsChecked(String engine, String cel) throws Exception {
        try {
            return extIds(engine, cel);
        } catch (SQLException e) {
            throw new AssertionError("CEL '" + cel + "' failed on " + engine + ": " + e.getMessage(), e);
        }
    }

    static Stream<Arguments> substringIntArgs() {
        return Stream.of(
            Arguments.of("name.indexOf(\"o\", 2) == 3", Set.of(3L, 26L)),
            Arguments.of("name.lastIndexOf(\"o\", 2) == 1", Set.of(2L, 14L, 20L, 22L)),
            Arguments.of("name.substring(1, size(name)) == \"ob\"", Set.of(2L)),
            Arguments.of("name.substring(age - 16) == \"ob\"", Set.of(2L)),
            Arguments.of("name.charAt(age - 16) == \"o\"", Set.of(2L)),
            Arguments.of("name.indexOf(\"o\", age - 16) == 1", Set.of(2L)),
            // lastIndexOf with an offset (suite v0.6.0): a match at the offset, a match spanning
            // it, an offset at or past the end, and an offset from a BIGINT column; and a
            // substring start of more than one term, subtracted whole in the length.
            Arguments.of("name.lastIndexOf(\"o\", 3) == 3", Set.of(3L, 26L)),
            Arguments.of("name.lastIndexOf(\"ol\", 3) == 3", Set.of(3L)),
            Arguments.of("name.contains(\"o\") && name.lastIndexOf(\"o\", 5) == -1", Set.of(2L, 3L, 14L, 17L, 22L, 26L)),
            Arguments.of("name == \"Bob\" && name.lastIndexOf(\"o\", age - 14) == -1", Set.of(2L)),
            Arguments.of("name == \"Bob\" && name.lastIndexOf(\"o\", age - 15) == 1", Set.of(2L)),
            Arguments.of("name.substring(size(name) - 2, size(name)) == \"ob\"", Set.of(2L)),
            Arguments.of("name.substring(age - 16, age - 14) == \"ob\"", Set.of(2L)));
    }

    /**
     * PostgreSQL has SUBSTRING(text, integer [, integer]) only, and no implicit conversion from
     * bigint, which is what a bound long parameter (setLong) and the BIGINT age column are: a
     * start or length that is not an integer literal is cast to INTEGER there. The other engines
     * run the same conditions, inline and bound, to the same rows.
     */
    @ParameterizedTest(name = "{0}")
    @MethodSource("substringIntArgs")
    void substringIntArgs(String cel, Set<Long> expected) throws Exception {
        for (String engine : new String[] {"postgresql", "mysql", "sqlite", "duckdb"}) {
            if (engine.equals("sqlite") && cel.contains("lastIndexOf")) {
                continue; // SQLite has no REVERSE; lastIndexOf is refused there.
            }
            Set<Long> inline = extIdsChecked(engine, cel);
            assertThat(extIdsParameterized(engine, cel)).as("'%s' bound on %s", cel, engine).isEqualTo(inline);
            if (!engine.equals("mysql")) { // MySQL compares case-insensitively: 'O' matches "o".
                assertThat(inline).as("'%s' on %s", cel, engine).isEqualTo(expected);
            }
        }
    }

    // ===== JSON access as an operand of a comparison =====

    /**
     * DuckDB before 2.0 reads age > 30 AND page->>'title' = 'test' with age > 30 AND page as the
     * left operand of ->>, and 'test' = page->>'title' as ('test' = page)->>'title'.
     */
    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "mysql", "sqlite", "duckdb"})
    void jsonAccessAfterAnOperator(String engine) throws Exception {
        assertSameRows(engine, "age > 30 && page.title in [\"test\", \"about\"]",
            "page.title in [\"test\", \"about\"] && age > 30");
        assertSameRows(engine, "age > 30 && page[\"title\"] == \"test\"", "page.title == \"test\" && age > 30");
        assertSameRows(engine, "!(page.title == \"test\" || age > 100)", "!(page.title == \"test\")");
    }

    // ===== JSON values (suite v0.5.0 defect classes, forms the suite does not assert) =====

    /** Two JSON numbers in a product: each is converted, and the MySQL/SQLite + 0 form parenthesized under *. */
    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "mysql", "sqlite", "duckdb"})
    void jsonNumbersInAProduct(String engine) throws Exception {
        assertThat(ids(engine, "string_int_map.one * 2 == string_int_map.two")).containsExactly(3L);
    }

    /** map() and filter() over a list held in JSON, as the range of another comprehension. */
    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "mysql", "sqlite", "duckdb"})
    void comprehensionsChainedOverAJsonList(String engine) throws Exception {
        assertSameRows(engine, "doc.labels.map(l, l + \"!\").exists(m, m == \"x!\")",
            "doc.labels.exists(l, l == \"x\")");
        assertSameRows(engine, "doc.labels.filter(l, l != \"y\").exists(m, m == \"x\")",
            "doc.labels.exists(l, l == \"x\")");
        assertSameRows(engine, "string_list.filter(x, x != \"bad\").map(y, y + \"!\").exists(z, z == \"good!\")",
            "string_list.exists(x, x == \"good\")");
    }

    /** A JSON access by index as the right operand of string concatenation. */
    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "mysql", "sqlite", "duckdb"})
    void jsonIndexInConcatenation(String engine) throws Exception {
        assertSameRows(engine, "\"x\" + page[\"title\"] == \"xhome\"", "page.title == \"home\"");
    }

    // ===== intervals =====

    /** INTERVAL -30 MINUTE is a parser error on DuckDB; subtracting a negative duration adds it. */
    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "mysql", "sqlite", "duckdb"})
    void negativeDuration(String engine) throws Exception {
        assertSameRows(engine, "created_at + duration(\"-1h\") < timestamp(\"2024-01-01T00:00:00Z\")",
            "created_at - duration(\"1h\") < timestamp(\"2024-01-01T00:00:00Z\")");
    }

    // ===== list indexes =====

    /** A constant index CEL cannot have is rejected before any SQL is run. */
    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "mysql", "sqlite", "duckdb"})
    void invalidConstantIndexIsRejected(String engine) throws Exception {
        for (String cel : new String[] {"string_list[-1] == \"a\"", "string_list[9223372036854775807] == \"a\""}) {
            assertThatThrownBy(() -> ids(engine, cel)).isInstanceOf(ConversionException.class);
        }
        assertThat(ids(engine, "string_list[0] == \"a\"")).isNotEmpty();
    }

    // ===== JSON columns of a row-typed variable =====

    /** The ids of the products the CEL condition selects on the engine. */
    private static Set<Long> productIds(String engine, String cel) throws Exception {
        String sql = Cel2Sql.convert(productEnv.compiler().compile(cel).getAst(),
            productEnv.options(DIALECTS.get(engine)));
        try {
            return new TreeSet<>(engines.queryIds(engine, "SELECT id FROM product WHERE " + sql, null));
        } catch (SQLException e) {
            throw new AssertionError("CEL '" + cel + "' -> " + sql + " failed on " + engine + ": " + e.getMessage(), e);
        }
    }

    /** product.metadata is the JSON column; before, product was taken for it and no engine could run the SQL. */
    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "mysql", "sqlite", "duckdb"})
    void jsonColumnOfARowTypedVariable(String engine) throws Exception {
        assertThat(productIds(engine, "product.attributes.size == \"L\"")).containsExactly(1L);
        // Not != "red": row 5 holds JSON null there, which MySQL's ->> gives as the text 'null'.
        assertThat(productIds(engine, "product.metadata.specs.color == \"blue\"")).containsExactly(2L);
        // Row 7's tags are [null, "toys"].
        assertThat(productIds(engine, "\"toys\" in product.tags")).containsExactly(2L, 7L);
        assertThat(productIds(engine, "size(product.tags) > 1")).containsExactly(1L, 7L);
        assertThat(productIds(engine, "size(product.tags) == 0")).containsExactly(3L, 5L, 6L);
    }

    // ===== JSON lists (suite v0.6.0 defect classes, forms the suite does not assert) =====

    /** The elements of an array of objects are JSON values, whose fields are read as from a column. */
    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "mysql", "sqlite", "duckdb"})
    void fieldsOfJsonArrayElements(String engine) throws Exception {
        for (String column : new String[] {"items", "parts"}) {
            assertThat(productIds(engine, "product." + column + ".exists(i, i.sku.code == \"A1\")"))
                .as("%s on %s", column, engine).containsExactly(1L);
            assertThat(productIds(engine, "product." + column + ".exists(i, has(i.sku))"))
                .as("%s on %s", column, engine).containsExactly(1L, 2L, 5L);
            assertThat(productIds(engine, "product." + column + ".all(i, has(i.sku))"))
                .as("%s on %s", column, engine).containsExactly(1L, 2L, 3L, 5L, 7L);
        }
    }

    /** A list two keys into a JSON column whose CEL type is dyn, in exists() and exists_one(). */
    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "mysql", "sqlite", "duckdb"})
    void comprehensionOverADynJsonList(String engine) throws Exception {
        assertThat(productIds(engine, "product.metadata.specs.finishes.exists(f, f == \"matte\")")).containsExactly(1L);
        assertThat(productIds(engine, "product.attributes.specs.finishes.exists(f, f == \"matte\")")).containsExactly(2L);
        // Row 7's labels are [null, "new"].
        assertThat(productIds(engine, "product.metadata.labels.exists_one(l, l == \"new\")")).containsExactly(1L, 7L);
    }

    /**
     * A field of each element of a dyn list of objects, compared in the WHERE of each kind of
     * comprehension (suite v0.7.0 asserts exists()). On DuckDB that WHERE is a whole condition,
     * and the access that begins it is bare; before 2.0 DuckDB must still read it correctly.
     * Row 5 has an empty list, so all() holds there; row 3 has no variants key, where CEL fails
     * and the guarded all() is NULL (suite SPEC.md, "Missing keys and JSON null").
     */
    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "mysql", "sqlite", "duckdb"})
    void comprehensionWhereOverDynJsonObjects(String engine) throws Exception {
        assertThat(productIds(engine, "product.metadata.variants.exists_one(v, v.color == \"red\")")).containsExactly(1L);
        assertThat(productIds(engine, "size(product.metadata.variants.filter(v, v.color == \"red\")) > 0"))
            .containsExactly(1L);
        assertThat(productIds(engine, "product.metadata.variants.all(v, v.color == \"blue\")")).containsExactly(2L, 5L);
        assertThat(productIds(engine, "product.metadata.variants.exists(v, \"red\" == v.color)")).containsExactly(1L);
        assertThat(productIds(engine, "product.metadata.variants.exists(v, v.color == \"red\" && has(v.sku))"))
            .containsExactly(1L);
    }

    /** has() on a path of two keys into a json (not jsonb) column, which has no jsonb_extract_path. */
    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "mysql", "sqlite", "duckdb"})
    void hasOnANestedPathOfAJsonColumn(String engine) throws Exception {
        assertThat(productIds(engine, "has(product.attributes.specs.finishes)")).containsExactly(1L, 2L, 5L);
        assertThat(productIds(engine, "has(product.metadata.specs.finishes)")).containsExactly(1L, 2L, 5L);
    }

    // ===== constant conditions, a JSON value in a list, LIKE of a JSON access (suite v0.12.1) =====

    /** all() over [] is true and exists_one() false; negated, and as operands of AND and OR. */
    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "mysql", "sqlite", "duckdb"})
    void comprehensionsOverAnEmptyList(String engine) throws Exception {
        assertThat(ids(engine, "[].all(x, x == name)")).isEqualTo(everyone(engine));
        assertThat(ids(engine, "[].exists_one(x, x == name)")).isEmpty();
        assertSameRows(engine, "[].exists_one(x, x == name) || age > 40", "age > 40");
        assertSameRows(engine, "!([].exists_one(x, x == name)) && age > 40", "age > 40");
        assertThat(ids(engine, "!([].all(x, x == name)) || (name in []) == true")).isEmpty();
    }

    /** A JSON value, reached by an index, in a list literal: a row without the key is not selected. */
    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "mysql", "sqlite", "duckdb"})
    void jsonValueByIndexInAList(String engine) throws Exception {
        // Row 27's title is the empty string.
        assertThat(ids(engine, "!(page[\"title\"] in [\"home\", \"about\"])")).containsExactly(17L, 27L);
    }

    /**
     * A JSON value in a list held in JSON, on MySQL: v MEMBER OF(list) is NULL for a missing key
     * or list, so neither the membership nor its negation selects a row where CEL fails.
     * JSON_OVERLAPS(JSON_ARRAY(NULL), ...) was false, and its NOT selected every row without a
     * title. Rows 1 and 3 have a title and labels; row 17 has a title and no doc. (On PostgreSQL,
     * SQLite and DuckDB the membership of NULL in an empty or missing list is false, not NULL.)
     */
    @Test
    void jsonValueInAJsonListOnMySql() throws Exception {
        assertThat(ids("mysql", "page.title in doc.labels")).isEmpty();
        assertThat(ids("mysql", "!(page.title in doc.labels)")).containsExactly(1L, 3L);
    }

    /** startsWith() and endsWith() of a JSON access after an operator: DuckDB before 2.0 misread it. */
    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "mysql", "sqlite", "duckdb"})
    void likeOfAJsonAccessAfterAnOperator(String engine) throws Exception {
        assertSameRows(engine, "age > 1 && page.title.startsWith(\"h\")", "page.title == \"home\"");
        // Row 27's title is the empty string.
        assertSameRows(engine, "!page.title.endsWith(\"t\")", "page.title == \"home\" || page.title == \"\"");
        assertSameRows(engine, "age > 1 || page.title.endsWith(\"t\")", "age > 1");
    }

    // ===== missing keys and JSON null (suite v0.13.0) =====

    /**
     * exists() and all() over a list of objects whose predicate reads a field of the element, in
     * the positions the suite does not assert: under one or two NOTs, under AND and OR below a
     * NOT, compared with a boolean, and as the condition of a conditional. Row 4's only item has
     * no qty, where CEL fails, so no form may select it unless CEL's && or || decides without it.
     * Row 6 has an item with qty 7 and one without (exists() true, all() an error), row 7 none.
     * On MySQL 8.0 and 8.4 the TRUE IN and FALSE NOT IN forms are written (form) = TRUE except
     * FALSE NOT IN at the top and TRUE IN under a NOT at the top (a semijoin elsewhere selects
     * nothing); this checks that every shape selects the rows CEL does.
     */
    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "mysql", "sqlite", "duckdb"})
    void existsAndAllOverObjectsLackingAField(String engine) throws Exception {
        assertThat(productIds(engine, "!product.items.exists(i, i.qty > 5)")).containsExactly(2L, 3L, 7L);
        assertThat(productIds(engine, "!product.items.all(i, i.qty < 10)")).containsExactly(1L);
        assertThat(productIds(engine, "product.items.all(i, i.qty < 10)")).containsExactly(2L, 3L, 5L, 7L);
        assertThat(productIds(engine, "!!product.items.all(i, i.qty < 10)")).containsExactly(2L, 3L, 5L, 7L);
        // Under two NOTs, the second not at the top: NOT NOT (TRUE IN (...)) selects nothing on
        // MySQL 8.0 and 8.4, so TRUE IN is compared with TRUE there (suite v0.14.0).
        assertThat(productIds(engine, "!(!product.items.exists(i, i.qty > 5))")).containsExactly(1L, 5L, 6L);
        // A conditional whose branch is an exists(): CASE c WHEN TRUE ... is NULL where c is.
        assertThat(productIds(engine,
            "product.items.all(i, i.qty < 10) ? product.items.exists(i, i.qty > 5) : false")).containsExactly(5L);
        assertThat(productIds(engine, "product.items.exists(i, i.qty > 5) == true")).containsExactly(1L, 5L, 6L);
        assertThat(productIds(engine, "product.items.exists(i, i.qty > 5) == false")).containsExactly(2L, 3L, 7L);
        assertThat(productIds(engine, "product.items.all(i, i.qty < 10) == false")).containsExactly(1L);
        assertThat(productIds(engine, "product.items.all(i, i.qty < 10) == true")).containsExactly(2L, 3L, 5L, 7L);
        assertThat(productIds(engine, "(product.items.exists(i, i.qty > 5) ? 1 : 0) == 1")).containsExactly(1L, 5L, 6L);
        assertThat(productIds(engine, "(product.items.all(i, i.qty < 10) ? 1 : 0) == 1"))
            .containsExactly(2L, 3L, 5L, 7L);
        assertThat(productIds(engine, "!(product.name == \"Blank\" || product.items.exists(i, i.qty > 5))"))
            .containsExactly(2L, 3L, 7L);
        assertThat(productIds(engine, "!(product.name == \"Blank\" || !product.items.all(i, i.qty < 10))"))
            .containsExactly(2L, 3L, 5L, 7L);
        assertThat(productIds(engine, "!(product.name != \"Blank\" && product.items.exists(i, i.qty > 5))"))
            .containsExactly(2L, 3L, 4L, 7L);
        assertThat(productIds(engine, "product.name != \"Blank\" && !product.items.all(i, i.qty < 10)"))
            .containsExactly(1L);
        assertThat(productIds(engine, "product.name == \"Blank\" || product.items.exists(i, i.qty > 5)"))
            .containsExactly(1L, 4L, 5L, 6L);
    }

    /**
     * NULL columns and NULL list columns (suite v0.16.0) in forms the suite does not assert: two
     * columns compared (row 29's name and pattern are both NULL, and CEL's null != null is
     * false), an element in a literal list under the NOT of all() (row 28's list is NULL, where
     * CEL fails), and exists_one() over a list of objects read from a JSON key, guarded away from
     * the top (rows 3, 6 and 7 have no variants key; row 5's list is empty).
     */
    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "mysql", "sqlite", "duckdb"})
    void nullColumnsAndListsTheSuiteDoesNotAssert(String engine) throws Exception {
        Set<Long> allButRow29 = new TreeSet<>(everyone(engine));
        allButRow29.remove(29L);
        assertThat(ids(engine, "name != pattern")).isEqualTo(allButRow29);
        assertThat(ids(engine, "!string_list.all(x, x in [\"a\", \"b\"])")).containsExactly(3L, 15L, 16L);
        assertThat(productIds(engine, "product.metadata.variants.exists_one(v, v.qty > 1)")).containsExactly(1L, 2L, 4L);
        assertThat(productIds(engine, "!product.metadata.variants.exists_one(v, v.qty > 1)")).containsExactly(5L);
    }

    /**
     * all() over a list of objects read from a JSON key is guarded and in the FALSE NOT IN form,
     * at the top and under NOT; a dyn JSON number in a list of numbers is a number, and away from
     * the top is tested for JSON null; map() and filter() of [] are the empty list.
     */
    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "mysql", "sqlite", "duckdb"})
    void missingKeysAndJsonNullAwayFromTheTop(String engine) throws Exception {
        assertThat(productIds(engine, "product.metadata.variants.all(v, v.qty > 1)")).containsExactly(2L, 4L, 5L);
        assertThat(productIds(engine, "!product.metadata.variants.all(v, v.qty > 1)")).containsExactly(1L);
        assertThat(productIds(engine, "!product.metadata.variants.all(v, v.color != \"red\")")).containsExactly(1L);
        assertThat(productIds(engine, "(product.metadata.brand == \"Acme\") == false")).containsExactly(2L, 4L);
        assertThat(productIds(engine, "product.metadata.delta in [5, -1]")).containsExactly(4L, 5L);
        assertThat(productIds(engine, "!(product.metadata.delta in [5, -1])")).containsExactly(1L, 2L);
        assertThat(productIds(engine,
            "[].map(x, x).filter(y, y != \"a\").exists(z, z == product.name) || product.price > 9.0"))
            .containsExactly(1L, 2L);
    }

    // ===== SQL date and time types (SqlTypes) =====

    /**
     * The ids the CEL condition, in the sql-datetime environment, selects on the engine, inline;
     * the parameterized SQL must select the same.
     */
    private static Set<Long> dateTimeIds(String engine, String cel) throws Exception {
        var ast = dateTimeEnv.compiler().compile(cel).getAst();
        String sql = Cel2Sql.convert(ast, dateTimeEnv.options(DIALECTS.get(engine)));
        ConvertResult params = Cel2Sql.convertParameterized(ast, dateTimeEnv.options(DIALECTS.get(engine)));
        Set<Long> inline;
        try {
            inline = new TreeSet<>(engines.queryIds(engine, "SELECT id FROM people WHERE " + sql, null));
        } catch (SQLException e) {
            throw new AssertionError("CEL '" + cel + "' -> " + sql + " failed on " + engine + ": " + e.getMessage(), e);
        }
        try {
            Set<Long> bound = new TreeSet<>(engines.queryIds(engine, "SELECT id FROM people WHERE " + params.sql(),
                params.parameters()));
            assertThat(bound).as("'%s' -> %s on %s, parameterized", cel, params.sql(), engine).isEqualTo(inline);
        } catch (SQLException e) {
            throw new AssertionError("CEL '" + cel + "' -> " + params.sql() + " failed on " + engine + ": "
                + e.getMessage(), e);
        }
        return inline;
    }

    /**
     * The forms of SqlTypes the suite does not cover, run on the fixture's dates, times and
     * datetimes (rows 1 to 3; the other rows have none): arithmetic with an interval whose count
     * is not a literal, subtraction, TIME and DATETIME values, the accessors and constructors.
     */
    static Stream<Arguments> sqlDateTimeForms() {
        Set<String> none = Set.of();
        Set<String> sqlite = Set.of("sqlite");
        return Stream.of(
            Arguments.of("birthday - interval(1, YEAR) < date(\"1979-01-01\")", Set.of(3L), none),
            Arguments.of("birthday + interval(age, DAY) > date(\"2007-03-10\")", Set.of(2L), none),
            Arguments.of("birthday == date(\"1994-05-17\")", Set.of(1L), none),
            Arguments.of("birthday.getMonth() == 4 && birthday.getDayOfMonth() == 16", Set.of(1L), none),
            Arguments.of("fixed_time + interval(30, MINUTE) > time(\"12:15:00\")", Set.of(2L, 3L), none),
            Arguments.of("fixed_time.getMinutes() == 45 && fixed_time.getSeconds() == 10", Set.of(2L), none),
            // A negative or computed quantity, subtracted, on a time and a datetime (SQLite
            // time()/datetime() with -(q) as the modifier's quantity; suite SPEC.md, "Intervals").
            Arguments.of("fixed_time - interval(-30, MINUTE) > time(\"12:15:00\")", Set.of(2L, 3L), none),
            Arguments.of("scheduled_at - interval(age - 17, DAY) < datetime(\"2024-01-01 00:00:00\")", Set.of(3L), none),
            Arguments.of("birthday - interval(age - 20, DAY) > date(\"2007-03-04\")", Set.of(2L), none),
            Arguments.of("scheduled_at - interval(1, HOUR) < datetime(\"2024-01-15 09:00:00\")", Set.of(1L, 3L), none),
            Arguments.of("scheduled_at.getHours() == 18 && scheduled_at.getDayOfMonth() == 0", Set.of(2L), none),
            Arguments.of("scheduled_at.getFullYear() == 2023", Set.of(3L), none),
            Arguments.of("birthday < current_date()", Set.of(1L, 2L, 3L), none),
            Arguments.of("datetime(birthday, fixed_time) == datetime(\"1994-05-17 08:30:00\")", Set.of(1L), none),
            // SQLite has no time zone data.
            Arguments.of("scheduled_at < current_datetime(\"UTC\")", Set.of(1L, 2L, 3L), sqlite),
            Arguments.of("timestamp(scheduled_at, \"UTC\") == timestamp(\"2024-03-01T18:00:00Z\")", Set.of(2L), sqlite),
            Arguments.of("timestamp(scheduled_at, \"Asia/Tokyo\") == timestamp(\"2024-03-01T09:00:00Z\")",
                Set.of(2L), sqlite));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("sqlDateTimeForms")
    void sqlDateTimeTypes(String cel, Set<Long> want, Set<String> refusedOn) throws Exception {
        org.assertj.core.api.SoftAssertions soft = new org.assertj.core.api.SoftAssertions();
        for (String engine : new TreeSet<>(DIALECTS.keySet())) {
            if (refusedOn.contains(engine)) {
                soft.assertThatThrownBy(() -> dateTimeIds(engine, cel)).as("'%s' on %s", cel, engine)
                    .isInstanceOf(ConversionException.class);
                continue;
            }
            try {
                soft.assertThat(dateTimeIds(engine, cel)).as("'%s' on %s", cel, engine).isEqualTo(want);
            } catch (AssertionError e) {
                soft.fail(e.getMessage());
            }
        }
        soft.assertAll();
    }

    /**
     * Timestamp literals with a fraction of a second (conformance SPEC.md, "Timestamp literals"):
     * MySQL's DATETIME(6), and on SQLite julianday() of each side of a comparison. The suite covers .123,
     * .500, .000 and .2504; these are trailing zeros, six digits, an offset, an ordering and
     * arithmetic on a literal with a fraction.
     * Row 23 is at 15:25:07.123, row 26 at 12:00:00.2504 and row 18 at 12:00:45.
     */
    static Stream<Arguments> timestampLiteralFractions() {
        return Stream.of(
            Arguments.of("created_at == timestamp(\"2024-03-08T15:25:07.1230Z\")", Set.of(23L), Set.of()),
            Arguments.of("created_at == timestamp(\"2024-03-08T17:25:07.123+02:00\")", Set.of(23L), Set.of()),
            // Not .25: SQLite computes julianday() to the millisecond, so row 26 (.2504) equals
            // .250 there (SPEC.md, "Timestamp comparisons on SQLite", "Milliseconds").
            Arguments.of("created_at > timestamp(\"2024-06-01T12:00:00.249Z\")", Set.of(18L, 26L), Set.of()),
            Arguments.of("created_at == timestamp(\"2024-06-01T12:00:00.250400Z\")", Set.of(26L), Set.of("sqlite")),
            // SQLite: arithmetic on a literal with a fraction was datetime(), which dropped it:
            // 15:25:06.123 plus a second was 15:25:07, and row 23 was not selected; and the sum
            // of two literals equalled no literal.
            Arguments.of("created_at == timestamp(\"2024-03-08T15:25:06.123Z\") + duration(\"1s\")", Set.of(23L), Set.of()),
            Arguments.of("created_at == timestamp(\"2024-03-08T16:25:08.123Z\") - duration(\"1h\") - duration(\"1s\")",
                Set.of(23L), Set.of()),
            Arguments.of("created_at == timestamp(\"2024-03-08T15:25:07.123Z\")"
                + " && timestamp(\"2024-03-08T15:25:07.500Z\") + duration(\"1s\") == timestamp(\"2024-03-08T15:25:08.500Z\")",
                Set.of(23L), Set.of()));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("timestampLiteralFractions")
    void timestampLiteralFractions(String cel, Set<Long> want, Set<String> refusedOn) throws Exception {
        org.assertj.core.api.SoftAssertions soft = new org.assertj.core.api.SoftAssertions();
        for (String engine : new TreeSet<>(DIALECTS.keySet())) {
            if (refusedOn.contains(engine)) {
                soft.assertThatThrownBy(() -> ids(engine, cel)).as("'%s' on %s", cel, engine)
                    .isInstanceOf(ConversionException.class);
                continue;
            }
            try {
                soft.assertThat(ids(engine, cel)).as("'%s' on %s", cel, engine).isEqualTo(want);
            } catch (AssertionError e) {
                soft.fail(e.getMessage());
            }
        }
        soft.assertAll();
    }

    /**
     * On SQLite, in a comparison, timestamp(s) of a string that is not a literal was
     * julianday(datetime(s)), and datetime() dropped the fraction: the first case selected row 3
     * (07) rather than row 1 (07.1). It is julianday(s). updated_at is 08:00:07.1, .12, 07 and
     * .123 on rows 1 to 4 and NULL elsewhere. On MySQL CAST(s AS DATETIME) of such a string
     * rounded the fraction as well; it is CAST(s AS DATETIME(6)) (conformance SPEC.md, "Timestamp
     * literals").
     */
    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', value = {
        "updated_at == timestamp(\"2024-05-01T08:00:07\" + \".100Z\") | 1",
        "updated_at < timestamp(\"2024-05-01T08:00:07\" + \".11Z\") + duration(\"10ms\") | 1 3",
        "timestamp(\"2024-05-01T08:00:07\" + \".123Z\") == updated_at | 4"})
    void timestampOfAStringKeepsItsFraction(String cel, String want) throws Exception {
        Set<Long> expected = new TreeSet<>();
        for (String id : want.split(" ")) {
            expected.add(Long.parseLong(id));
        }
        org.assertj.core.api.SoftAssertions soft = new org.assertj.core.api.SoftAssertions();
        for (String engine : List.of("duckdb", "mysql", "postgresql", "sqlite")) {
            try {
                soft.assertThat(ids(engine, cel)).as("'%s' on %s", cel, engine).isEqualTo(expected);
                soft.assertThat(idsParameterized(engine, cel)).as("'%s' on %s, bound", cel, engine).isEqualTo(expected);
            } catch (AssertionError e) {
                soft.fail(e.getMessage());
            }
        }
        soft.assertAll();
    }

    /**
     * timestamp(ts) of a timestamp is ts alone (conformance SPEC.md, "Timestamp literals"): MySQL's
     * CAST(x AS DATETIME) rounded the fraction, and on SQLite, in a comparison, an identity cast
     * around or between moves was julianday(datetime(x, m)), which dropped it; the moves are now
     * collected through it, julianday(x, m1, m2). updated_at is 08:00:07.1, .12, 07 and .123 on
     * rows 1 to 4 and NULL elsewhere.
     */
    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', value = {
        "timestamp(updated_at) == updated_at | 1 2 3 4",
        "timestamp(updated_at + duration(\"1s\")) == timestamp(\"2024-05-01T08:00:08.100Z\") | 1",
        "timestamp(updated_at + duration(\"1s\")) - duration(\"1s\") == updated_at | 1 2 3 4",
        "timestamp(timestamp(updated_at - duration(\"1h\")) + duration(\"2h\")) > timestamp(\"2024-05-01T09:00:07.110Z\") | 2 4",
        "(timestamp(updated_at) + duration(\"1h\")).getMilliseconds() == 120 | 2"})
    void identityTimestampCastKeepsItsFraction(String cel, String want) throws Exception {
        Set<Long> expected = new TreeSet<>();
        for (String id : want.split(" ")) {
            expected.add(Long.parseLong(id));
        }
        org.assertj.core.api.SoftAssertions soft = new org.assertj.core.api.SoftAssertions();
        for (String engine : new TreeSet<>(DIALECTS.keySet())) {
            try {
                soft.assertThat(ids(engine, cel)).as("'%s' on %s", cel, engine).isEqualTo(expected);
                soft.assertThat(idsParameterized(engine, cel)).as("'%s' on %s, bound", cel, engine).isEqualTo(expected);
            } catch (AssertionError e) {
                soft.fail(e.getMessage());
            }
        }
        soft.assertAll();
    }

    /**
     * A right-hand subtraction of timestamp(x - d): the identity cast is written as its argument
     * alone and keeps the grouping the call gave it, created_at - (updated_at - INTERVAL '2400
     * HOUR'); without the parentheses it was created_at - updated_at - INTERVAL ..., which
     * selected row 4 too. created_at is 2024-01-01 10:00, 2024-01-01 00:30, 2023-12-31 23:30 and
     * 2024-06-01 12:00 on rows 1 to 4, updated_at 2024-05-01 08:00:07 (and a fraction) on each.
     */
    @ParameterizedTest(name = "{0}")
    @CsvSource(delimiter = '|', value = {
        "created_at - timestamp(updated_at - duration(\"2400h\")) < duration(\"0s\") | 1 2 3"})
    void identityTimestampCastKeepsItsGrouping(String cel, String want) throws Exception {
        Set<Long> expected = new TreeSet<>();
        for (String id : want.split(" ")) {
            expected.add(Long.parseLong(id));
        }
        org.assertj.core.api.SoftAssertions soft = new org.assertj.core.api.SoftAssertions();
        for (String engine : List.of("duckdb", "postgresql")) {
            try {
                soft.assertThat(ids(engine, cel)).as("'%s' on %s", cel, engine).isEqualTo(expected);
                soft.assertThat(idsParameterized(engine, cel)).as("'%s' on %s, bound", cel, engine).isEqualTo(expected);
            } catch (AssertionError e) {
                soft.fail(e.getMessage());
            }
        }
        soft.assertAll();
    }

    /**
     * Arithmetic by a duration with a fraction of a second, outside a comparison, keeps the
     * fraction (conformance SPEC.md, "Durations"): on SQLite datetime(x, '+0.1 seconds') added
     * it and dropped it, so getMilliseconds() of the sum was 0; it is now
     * strftime('%Y-%m-%d %H:%M:%f', x, m). updated_at is 08:00:07.1, .12, 07 and .123 on rows 1
     * to 4 and NULL elsewhere; created_at is a whole second on every row but 23 (.123) and
     * 26 (.2504). A null want is every row, and {@code except} is removed from it.
     */
    static Stream<Arguments> subSecondArithmetic() {
        return Stream.of(
            Arguments.of("(updated_at + duration(\"100ms\")).getMilliseconds() == 200", Set.of(1L), Set.of()),
            Arguments.of("(updated_at + duration(\"100ms\")).getMilliseconds() == 100", Set.of(3L), Set.of()),
            Arguments.of("(updated_at - duration(\"-250ms\") + duration(\"1h\")).getMilliseconds() == 350",
                Set.of(1L), Set.of()),
            Arguments.of("(updated_at - duration(\"1500ms\")).getSeconds() == 5", Set.of(1L, 2L, 3L, 4L), Set.of()),
            Arguments.of("(created_at - duration(\"1500ms\")).getMilliseconds() == 500", null, Set.of(23L, 26L)),
            Arguments.of("(timestamp(\"2024-03-08T15:25:07Z\") + duration(\"100ms\")).getMilliseconds() == 100",
                null, Set.of()),
            // A whole-unit move keeps the column's fraction too: datetime(updated_at, '+1 hours')
            // dropped it (SPEC.md, "Durations", "Outside a comparison on SQLite").
            Arguments.of("(updated_at - duration(\"30m\")).getMilliseconds() == 123", Set.of(4L), Set.of()),
            Arguments.of("(updated_at + duration(\"1h\") - duration(\"1m\")).getMilliseconds() == 120",
                Set.of(2L), Set.of()));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("subSecondArithmetic")
    void subSecondArithmetic(String cel, Set<Long> want, Set<Long> except) throws Exception {
        org.assertj.core.api.SoftAssertions soft = new org.assertj.core.api.SoftAssertions();
        for (String engine : new TreeSet<>(DIALECTS.keySet())) {
            Set<Long> expected = want;
            if (expected == null) {
                expected = new TreeSet<>(everyone(engine));
                expected.removeAll(except);
            }
            try {
                soft.assertThat(ids(engine, cel)).as("'%s' on %s", cel, engine).isEqualTo(expected);
                soft.assertThat(idsParameterized(engine, cel)).as("'%s' on %s, bound", cel, engine).isEqualTo(expected);
            } catch (AssertionError e) {
                soft.fail(e.getMessage());
            }
        }
        soft.assertAll();
    }

    /**
     * PostgreSQL rewrites a class escape only outside bracket expressions (conformance SPEC.md,
     * "Rewriting regular expressions"): with a ] first in the set, a [:class:] in it, and class
     * escapes outside, it selects what DuckDB's RE2 selects from the pattern as written.
     */
    @ParameterizedTest
    @ValueSource(strings = {"^[]\\\\d-]+$", "^[[:space:]\\\\d-]+$", "\\\\d{3}-\\\\d", "^\\\\w+\\\\s\\\\w+\\\\b",
        "(?:\\\\d)+-\\\\S"})
    void postgresClassEscapesOutsideBrackets(String pattern) throws Exception {
        String cel = "name.matches(\"" + pattern + "\")";
        Set<Long> want = ids("duckdb", cel);
        assertThat(want).as("'%s' on duckdb selects something", cel).isNotEmpty();
        assertThat(ids("postgresql", cel)).as("'%s' on postgresql", cel).isEqualTo(want);
    }
}
