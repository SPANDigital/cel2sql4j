package com.spandigital.cel2sql.integration;

import com.spandigital.cel2sql.Cel2Sql;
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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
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
 * characters, and timestamp accessors that take a time zone.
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

    @BeforeAll
    static void setUp() throws Exception {
        Suite suite = Suite.load(Suite.defaultDir());
        env = Environments.build("default", suite.environments().get("default"), false);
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
        assertSameRows(engine, "int(adult) == 1", "adult");
        assertSameRows(engine, "int(adult) == 0", "!adult");
        assertSameRows(engine, "int(age > 18) == 1", "age > 18");
        assertSameRows(engine, "int(adult && active) + age > age", "adult && active");
        // The other conversions to int still work.
        assertSameRows(engine, "int(\"42\") == 42", "true");
        assertSameRows(engine, "int(created_at) > 0", "true");
    }

    @ParameterizedTest
    @ValueSource(strings = {"postgresql", "mysql", "sqlite", "duckdb"})
    void boolToString(String engine) throws Exception {
        assertSameRows(engine, "string(true) == \"true\"", "true");
        assertSameRows(engine, "string(false) == \"false\"", "true");
        assertSameRows(engine, "string(adult) == \"true\"", "adult");
        // Only where adult is not NULL: on MySQL and SQLite a NULL boolean becomes 'false',
        // which the conformance suite records (casts/cast_string_bool_column in gaps.yaml).
        assertSameRows(engine, "(adult == true || adult == false) && string(adult) == \"false\"", "!adult");
        assertSameRows(engine, "string(age > 18) == \"true\"", "age > 18");
        assertThat(ids(engine, "string(adult) == \"1\" || string(adult) == \"0\"")).isEmpty();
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

    // PostgreSQL and DuckDB are left out: there a bytes literal is written as the untyped
    // literal '\\x7a6fc3ab', which LENGTH measures as ten characters of text. That is a
    // separate defect, in the literal, and not in the length function.
    @ParameterizedTest
    @ValueSource(strings = {"mysql", "sqlite"})
    void sizeOfBytesCountsBytes(String engine) throws Exception {
        assertSameRows(engine, "size(b\"zoë\") == 4", "true");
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
                    "getDayOfWeek")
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
        if (!List.of("getMilliseconds").contains(accessor)) {
            ids("sqlite", "created_at." + accessor + "() >= 0");
        }
    }
}
