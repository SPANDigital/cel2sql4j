package com.spandigital.cel2sql.conformance;

import com.spandigital.cel2sql.sqltypes.SqlTypes;
import dev.cel.common.types.ListType;
import dev.cel.common.types.MapType;
import dev.cel.common.types.SimpleType;
import org.junit.jupiter.api.DynamicNode;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;

import java.io.StringReader;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The text half of the shared cel2sql conformance suite: the {@code sql}, {@code params} and
 * {@code error} checks of every case on every dialect. No database is needed.
 *
 * <p>The {@code rows} checks run in the integration tests
 * ({@code ConformanceRowsIntegrationTest}), which repeat the text checks for the four engines so
 * that a case on a dialect is still judged as one unit. Here, a unit listed in
 * {@code conformance/gaps.yaml} whose text passes is reported as skipped rather than as a stale
 * gap when it has a rows check, because the rows check may be what fails.</p>
 */
class ConformanceTest {

    @TestFactory
    Stream<DynamicNode> conformance() {
        Suite suite = Suite.load(Suite.defaultDir());
        return new ConformanceRunner("text checks (./gradlew test)", suite, Suite.DIALECTS,
            ConformanceRunner.noEngines("rows checks run in ./gradlew integrationTest")).tests();
    }

    /** Runs every capability probe: a claim, or the lack of one, cannot outlive the feature. */
    @TestFactory
    Stream<DynamicTest> capabilityClaims() {
        Suite suite = Suite.load(Suite.defaultDir());
        return Capabilities.PROBES.entrySet().stream().map(e -> DynamicTest.dynamicTest(e.getKey(), () -> {
            String missing = e.getValue().run(suite);
            if (Capabilities.CLAIMED.contains(e.getKey())) {
                assertThat(missing).as("capability %s is claimed, but its probe fails", e.getKey()).isNull();
            } else {
                assertThat(missing)
                    .as("capability %s is not claimed, but its probe passes: add it to Capabilities.CLAIMED", e.getKey())
                    .isNotNull();
            }
        }));
    }

    @Test
    void everyClaimedCapabilityHasAProbe() {
        assertThat(Capabilities.PROBES.keySet()).containsAll(Capabilities.CLAIMED);
    }

    @Test
    void neutralTypesMapToCelTypes() {
        assertThat(Environments.celType("list<string>")).isEqualTo(ListType.create(SimpleType.STRING));
        assertThat(Environments.celType("map<string,int>")).isEqualTo(MapType.create(SimpleType.STRING, SimpleType.INT));
        assertThat(Environments.celType("map<string, list<int>>"))
            .isEqualTo(MapType.create(SimpleType.STRING, ListType.create(SimpleType.INT)));
        assertThat(Environments.celType("null")).isEqualTo(SimpleType.NULL_TYPE);
        assertThat(Environments.celType("dyn")).isEqualTo(SimpleType.DYN);
        assertThat(Environments.celType("sql.date")).isEqualTo(SqlTypes.DATE);
        assertThat(Environments.celType("sql.date_part")).isEqualTo(SqlTypes.DATE_PART);
        for (String unknown : List.of("", "text", "list<text>", "map<string>", "list<string", "object<nowhere>", "sql.year")) {
            assertThatThrownBy(() -> Environments.celType(unknown))
                .as("type \"%s\"", unknown)
                .isInstanceOf(Environments.UnknownTypeException.class);
        }
    }

    /** The two examples under "Reading strings" in SPEC.md, and YAML 1.1 implicit typing. */
    @Test
    @SuppressWarnings("unchecked")
    void scalarsAreReadAsWritten() {
        String doc = String.join("\n",
            "block: |-",
            "  name = 'x\\\\'' OR 1=1 -- '",
            "quoted: \"x\\\\' OR 1=1 -- \"",
            "plain_bool: TRUE",
            "plain_int: 0123",
            "plain_null: NULL",
            "plain_yes: yes",
            "flow: {int: 18}",
            "");
        Map<String, Object> m = (Map<String, Object>) Suite.parseYaml(new StringReader(doc));
        assertThat(m.get("block")).isEqualTo("name = 'x\\\\'' OR 1=1 -- '");
        assertThat((String) m.get("block")).hasSize(25);
        assertThat(m.get("quoted")).isEqualTo("x\\' OR 1=1 -- ");
        assertThat(m.get("plain_bool")).isEqualTo("TRUE");
        assertThat(m.get("plain_int")).isEqualTo("0123");
        assertThat(m.get("plain_null")).isEqualTo("NULL");
        assertThat(m.get("plain_yes")).isEqualTo("yes");
        assertThat(m.get("flow")).isEqualTo(Map.of("int", "18"));
    }

    @Test
    void yamlTagsCannotConstructJavaObjects() {
        assertThatThrownBy(() -> Suite.parseYaml(new StringReader("!!java.util.Date 0\n")))
            .isInstanceOf(RuntimeException.class);
    }

    @Test
    void parameterValuesCompareTypeAndValue() {
        assertThat(ConformanceRunner.describeGot(List.of("a", 1L, 1, (short) 1, 1.5d, 1.5f, true, new byte[] {0x0a, (byte) 0xff})))
            .containsExactly("string:\"a\"", "int:1", "int:1", "int:1", "double:1.5", "double:1.5", "bool:true", "bytes_hex:0aff");
        assertThat(ConformanceRunner.describeWant(List.of(
            new Suite.ParamValue("string", "1"), new Suite.ParamValue("int", "1"),
            new Suite.ParamValue("double", "1"), new Suite.ParamValue("bool", "true"),
            new Suite.ParamValue("bytes_hex", "0AFF"))))
            .containsExactly("string:\"1\"", "int:1", "double:1.0", "bool:true", "bytes_hex:0aff");
        // The same digits under different types are different values.
        assertThat(ConformanceRunner.describeGot(List.of("1", 1L, 1.0d)))
            .containsExactly("string:\"1\"", "int:1", "double:1.0");
    }
}
