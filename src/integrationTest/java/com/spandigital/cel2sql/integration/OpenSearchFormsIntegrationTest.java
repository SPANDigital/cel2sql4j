package com.spandigital.cel2sql.integration;

import com.spandigital.cel2sql.Cel2Sql;
import com.spandigital.cel2sql.ConvertResult;
import com.spandigital.cel2sql.conformance.Environments;
import com.spandigital.cel2sql.conformance.Suite;
import com.spandigital.cel2sql.dialect.duckdb.DuckDbDialect;
import com.spandigital.cel2sql.dialect.opensearch.OpenSearchDialect;
import dev.cel.common.CelAbstractSyntaxTree;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

import java.sql.DriverManager;
import java.time.Duration;
import java.util.Set;
import java.util.TreeSet;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The OpenSearch forms that the conformance suite's cases do not reach (negations pushed down to
 * other leaves, unary minus inside arithmetic, cast {@code SUBSTRING} bounds, {@code exists()}
 * with the element on the right, constant conditions), run on the suite's {@code people} index on OpenSearch and
 * compared with the rows the same CEL selects on DuckDB, loaded from the suite's fixtures. Each
 * expression avoids columns that hold NULL, where SQL's logic and CEL's differ, and must run on the
 * SQL plugin's current engine.
 *
 * <p>Opt-in, as {@code ConformanceRowsIntegrationTest} is: {@code CEL2SQL4J_OPENSEARCH_URL} or
 * {@code CEL2SQL4J_TEST_OPENSEARCH=1}.</p>
 */
class OpenSearchFormsIntegrationTest {

    private static Suite suite;
    private static ConformanceEngines engines;
    private static GenericContainer<?> opensearch;

    @BeforeAll
    static void setUp() throws Exception {
        String url = System.getenv("CEL2SQL4J_OPENSEARCH_URL");
        if (url == null || url.isBlank()) {
            Assumptions.assumeTrue("1".equals(System.getenv("CEL2SQL4J_TEST_OPENSEARCH")),
                "set CEL2SQL4J_TEST_OPENSEARCH=1 or CEL2SQL4J_OPENSEARCH_URL to run OpenSearch");
            opensearch = new GenericContainer<>("opensearchproject/opensearch:3.5.0")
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
        suite = Suite.load(Suite.defaultDir());
        engines = new ConformanceEngines(suite);
        engines.add("duckdb", DriverManager.getConnection("jdbc:duckdb:"));
        engines.addOpenSearch(url);
    }

    @AfterAll
    static void tearDown() throws Exception {
        try {
            if (engines != null) {
                engines.close();
            }
        } finally {
            if (opensearch != null) {
                opensearch.stop();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "!(age in [30, 25])",
        "!name.contains(\"li\")",
        "!name.startsWith(\"A\")",
        "!name.endsWith(\"e\")",
        "!name.matches(\"^A\")",
        "!matches(name, \"a+\")",
        "!(age > 30 && name.startsWith(\"A\"))",
        "age > 10 && !(age < 20 || age > 40)",
        "!!(age < 20 || age > 40) && age > 10",
        "!(age >= 30)",
        "-age < -30",
        "10 - -age > 40",
        "(-age) * 2 < -60",
        "scores.exists(s, 86 < s)",
        "!string_list.exists(x, x > \"b\")",
        "[\"Al\", \"Bo\"].exists(p, name.startsWith(p)) || [17, 45].exists(a, age == a)",
        "([\"Al\", \"Bo\"].exists(p, name.startsWith(p)) ? 1 : 0) == 1",
        "age >= 30 && name.charAt(age - 30) == \"e\"",
        "age >= 30 && name.substring(age - 30, age - 29) == \"e\"",
        "age >= 30 && name.indexOf(\"e\", age - 30) > 2",
        "true",
        "!false && age > 30",
        "false || age > 40",
        "!(age > 30 && false)",
        "[].all(x, x == name) && age > 30",
        "!([].exists_one(x, x == name)) && age > 30",
        "[].exists_one(x, x == name) || age > 40",
    })
    void selectsTheRowsDuckDbSelects(String cel) throws Exception {
        Environments.Built env = Environments.build("default", suite.environments().get("default"), true);
        CelAbstractSyntaxTree ast = env.compiler().compile(cel).getAst();

        String want = Cel2Sql.convert(ast, env.options(new DuckDbDialect()));
        Set<Long> wantIds = new TreeSet<>(engines.queryIds("duckdb", "SELECT id FROM people WHERE " + want, null));

        String got = Cel2Sql.convert(ast, env.options(new OpenSearchDialect()));
        Set<Long> gotIds = new TreeSet<>(engines.queryIds("opensearch",
            "SELECT id FROM people AS people WHERE " + got, null));
        assertThat(gotIds).as("%s\n  opensearch: %s\n  duckdb: %s", cel, got, want).isEqualTo(wantIds);

        ConvertResult params = Cel2Sql.convertParameterized(ast, env.options(new OpenSearchDialect()));
        Set<Long> paramIds = new TreeSet<>(engines.queryIds("opensearch",
            "SELECT id FROM people AS people WHERE " + params.sql(), params.parameters()));
        assertThat(paramIds).as("%s (parameterized)\n  opensearch: %s", cel, params.sql()).isEqualTo(wantIds);
    }
}
