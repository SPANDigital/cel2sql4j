package com.spandigital.cel2sql.integration;

import com.spandigital.cel2sql.conformance.ConformanceRunner;
import com.spandigital.cel2sql.conformance.Suite;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DynamicNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The execution half of the shared cel2sql conformance suite: on PostgreSQL, MySQL, SQLite and
 * DuckDB, every case's generated SQL is run against the suite's own fixtures
 * ({@code conformance/fixtures/ddl/<engine>.sql}) and must select the rows the case lists, with
 * inline literals and again with bound parameters.
 *
 * <p>The text checks of {@code ConformanceTest} are repeated here for these four dialects, so
 * that one case on one dialect is judged as a whole against {@code conformance/gaps.yaml}: this
 * is the run in which a gap whose text matches but whose rows differ is confirmed, or found
 * stale.</p>
 */
@Testcontainers
class ConformanceRowsIntegrationTest {

    @Container
    static final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine")
        .withDatabaseName("conformance")
        .withUsername("test")
        .withPassword("test");

    @Container
    static final MySQLContainer<?> mysql = new MySQLContainer<>("mysql:8.0")
        .withDatabaseName("conformance")
        .withUsername("test")
        .withPassword("test");

    private static Suite suite;
    private static ConformanceEngines engines;

    @BeforeAll
    static void setUp() throws Exception {
        suite = Suite.load(Suite.defaultDir());
        engines = new ConformanceEngines(suite);
        engines.add("postgresql", DriverManager.getConnection(
            postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword()));
        engines.add("mysql", DriverManager.getConnection(
            mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword()));
        engines.add("sqlite", DriverManager.getConnection("jdbc:sqlite::memory:"));
        engines.add("duckdb", DriverManager.getConnection("jdbc:duckdb:"));
    }

    @AfterAll
    static void tearDown() throws SQLException {
        if (engines != null) {
            engines.close();
        }
    }

    @TestFactory
    Stream<DynamicNode> conformance() {
        return new ConformanceRunner("text and rows checks on the engines (./gradlew integrationTest)",
            suite, Suite.ENGINES, engines).tests();
    }

    @Test
    void numberedPlaceholdersAreRewrittenOutsideLiterals() throws SQLException {
        assertThat(ConformanceEngines.jdbcPlaceholders("name = $1 AND name != $2", 2)).isEqualTo("name = ? AND name != ?");
        assertThat(ConformanceEngines.jdbcPlaceholders("name = @p1", 1)).isEqualTo("name = ?");
        assertThat(ConformanceEngines.jdbcPlaceholders("name ~ '^a$1''$2' AND age = $1", 1))
            .isEqualTo("name ~ '^a$1''$2' AND age = ?");
        assertThat(ConformanceEngines.jdbcPlaceholders("name = ? AND age > ?", 2)).isEqualTo("name = ? AND age > ?");
        assertThatThrownBy(() -> ConformanceEngines.jdbcPlaceholders("age = $2 AND name = $1", 2))
            .isInstanceOf(SQLException.class);
        assertThatThrownBy(() -> ConformanceEngines.jdbcPlaceholders("age = $1", 2))
            .isInstanceOf(SQLException.class);
    }
}
