package com.spandigital.cel2sql.integration;

import com.spandigital.cel2sql.conformance.ConformanceRunner;
import com.spandigital.cel2sql.conformance.Suite;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DynamicNode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.containers.PostgreSQLContainer;

import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Properties;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The execution half of the shared cel2sql conformance suite: on PostgreSQL, MySQL, SQLite and
 * DuckDB, every case's generated SQL is run against the suite's own fixtures
 * ({@code conformance/fixtures/ddl/<engine>.sql}) and must select the rows the case lists, with
 * inline literals and again with bound parameters.
 *
 * <p>OpenSearch is opt-in, as its node is large and slow to start: {@code CEL2SQL4J_OPENSEARCH_URL}
 * names a running node (its indices for the suite's datasets are replaced), and
 * {@code CEL2SQL4J_TEST_OPENSEARCH=1} starts the version SPEC.md lists as the suite's CI does (one
 * node, no security plugin, a 512 MB heap). Its fixtures are {@code fixtures/opensearch}; a query
 * that the SQL plugin runs on its legacy engine only fails. Without either, its rows checks are
 * skipped.</p>
 *
 * <p>{@code CEL2SQL4J_POSTGRESQL_URL} and {@code CEL2SQL4J_MYSQL_URL} name running engines by
 * JDBC URL (user and password {@code test}) in place of starting them.</p>
 *
 * <p>PostgreSQL 16, MySQL 8.0 and OpenSearch 3.5.0 are started unless
 * {@code CEL2SQL_CONFORMANCE_POSTGRESQL_VERSION}, {@code CEL2SQL_CONFORMANCE_MYSQL_VERSION} or
 * {@code CEL2SQL_CONFORMANCE_OPENSEARCH_VERSION} names another image tag (for example {@code 17}
 * and {@code 8.4}).</p>
 *
 * <p>The text checks of {@code ConformanceTest} are repeated here for these four dialects, so
 * that one case on one dialect is judged as a whole against {@code conformance/gaps.yaml}: this
 * is the run in which a gap whose text matches but whose rows differ is confirmed, or found
 * stale.</p>
 */
class ConformanceRowsIntegrationTest {

    private static PostgreSQLContainer<?> postgres;
    private static MySQLContainer<?> mysql;

    private static final String OPENSEARCH_IMAGE =
        "opensearchproject/opensearch:" + engineVersion("OPENSEARCH", "3.5.0");

    /**
     * The version of an engine this test starts: {@code CEL2SQL_CONFORMANCE_<ENGINE>_VERSION} when
     * it is set, as the suite's SPEC.md ("Tested engines") asks of a runner that starts its own
     * engines, else the default. SQLite and DuckDB are the JDBC drivers' embedded engines, whose
     * version is the dependency's.
     */
    private static String engineVersion(String engine, String fallback) {
        String version = System.getenv("CEL2SQL_CONFORMANCE_" + engine + "_VERSION");
        return version == null || version.isBlank() ? fallback : version.strip();
    }

    /**
     * {@code CEL2SQL4J_<ENGINE>_URL}: the JDBC URL of an engine already running (user and password
     * {@code test}, an empty database), used in place of starting one. Whoever started it stops it.
     */
    private static String externalUrl(String engine) {
        String url = System.getenv("CEL2SQL4J_" + engine + "_URL");
        return url == null || url.isBlank() ? null : url.strip();
    }

    private static Suite suite;
    private static ConformanceEngines engines;
    private static GenericContainer<?> opensearch;

    @BeforeAll
    static void setUp() throws Exception {
        suite = Suite.load(Suite.defaultDir());
        engines = new ConformanceEngines(suite);
        String postgresUrl = externalUrl("POSTGRESQL");
        if (postgresUrl == null) {
            postgres = new PostgreSQLContainer<>("postgres:" + engineVersion("POSTGRESQL", "16") + "-alpine")
                .withDatabaseName("conformance")
                .withUsername("test")
                .withPassword("test");
            postgres.start();
            postgresUrl = postgres.getJdbcUrl();
        }
        engines.add("postgresql", DriverManager.getConnection(postgresUrl, "test", "test"));
        String mysqlUrl = externalUrl("MYSQL");
        if (mysqlUrl == null) {
            mysql = new MySQLContainer<>("mysql:" + engineVersion("MYSQL", "8.0"))
                .withDatabaseName("conformance")
                .withUsername("test")
                .withPassword("test");
            mysql.start();
            mysqlUrl = mysql.getJdbcUrl();
        }
        // The fixtures hold characters outside ASCII, so SPEC.md requires utf8mb4 on MySQL.
        // Connector/J maps the Java encoding UTF-8 to utf8mb4.
        Properties mysqlProperties = new Properties();
        mysqlProperties.setProperty("user", "test");
        mysqlProperties.setProperty("password", "test");
        mysqlProperties.setProperty("characterEncoding", "UTF-8");
        engines.add("mysql", DriverManager.getConnection(mysqlUrl, mysqlProperties));
        engines.add("sqlite", DriverManager.getConnection("jdbc:sqlite::memory:"));
        engines.add("duckdb", DriverManager.getConnection("jdbc:duckdb:"));
        addOpenSearch();
    }

    private static void addOpenSearch() throws Exception {
        String url = System.getenv("CEL2SQL4J_OPENSEARCH_URL");
        if (url == null || url.isBlank()) {
            if (!"1".equals(System.getenv("CEL2SQL4J_TEST_OPENSEARCH"))) {
                engines.openSearchUnavailable(
                    "set CEL2SQL4J_TEST_OPENSEARCH=1 or CEL2SQL4J_OPENSEARCH_URL to run OpenSearch");
                return;
            }
            opensearch = new GenericContainer<>(OPENSEARCH_IMAGE)
                .withExposedPorts(9200)
                .withEnv("discovery.type", "single-node")
                .withEnv("DISABLE_SECURITY_PLUGIN", "true")
                .withEnv("DISABLE_INSTALL_DEMO_CONFIG", "true")
                .withEnv("OPENSEARCH_JAVA_OPTS", "-Xms512m -Xmx512m")
                .waitingFor(Wait.forHttp("/_cluster/health?wait_for_status=yellow").forPort(9200)
                    .withStartupTimeout(Duration.ofMinutes(5)));
            opensearch.start();
            url = "http://" + opensearch.getHost() + ":" + opensearch.getMappedPort(9200);
        }
        engines.addOpenSearch(url);
    }

    @AfterAll
    static void tearDown() throws SQLException {
        try {
            if (engines != null) {
                engines.close();
            }
        } finally {
            for (GenericContainer<?> container : new GenericContainer<?>[] {opensearch, postgres, mysql}) {
                if (container != null) {
                    container.stop();
                }
            }
        }
    }

    @TestFactory
    Stream<DynamicNode> conformance() {
        return new ConformanceRunner("text and rows checks on the engines (./gradlew integrationTest)",
            suite, Suite.ENGINES, engines).tests();
    }

    @Test
    void mysqlSessionIsUtf8mb4() throws Exception {
        assertThat(engines.scalar("mysql", "SELECT @@character_set_client")).isEqualTo("utf8mb4");
        assertThat(engines.scalar("mysql", "SELECT @@character_set_connection")).isEqualTo("utf8mb4");
        assertThat(engines.scalar("mysql", "SELECT @@character_set_results")).isIn("utf8mb4", null);
    }

    /** Printed with the summary: results can depend on the engine version (SPEC.md, "Tested engines"). */
    @Test
    void reportEngineVersions() throws Exception {
        System.out.println("conformance engines: PostgreSQL " + engines.scalar("postgresql", "SHOW server_version")
            + "; MySQL " + engines.scalar("mysql", "SELECT VERSION()")
            + "; SQLite " + engines.scalar("sqlite", "SELECT sqlite_version()")
            + "; DuckDB " + engines.scalar("duckdb", "SELECT version()")
            + (engines.openSearchVersion() == null ? "" : "; OpenSearch " + engines.openSearchVersion()));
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
