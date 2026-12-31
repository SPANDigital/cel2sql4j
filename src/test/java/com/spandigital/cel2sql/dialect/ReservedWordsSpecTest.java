package com.spandigital.cel2sql.dialect;

import com.spandigital.cel2sql.dialect.bigquery.BigQueryDialect;
import com.spandigital.cel2sql.dialect.duckdb.DuckDbDialect;
import com.spandigital.cel2sql.dialect.mysql.MySqlDialect;
import com.spandigital.cel2sql.dialect.opensearch.OpenSearchDialect;
import com.spandigital.cel2sql.dialect.postgres.PostgresDialect;
import com.spandigital.cel2sql.dialect.spark.SparkDialect;
import com.spandigital.cel2sql.dialect.sqlite.SqliteDialect;
import com.spandigital.cel2sql.error.ConversionException;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Each dialect's reserved words are exactly the list in the pinned suite's SPEC.md, appendix
 * "Reserved words" (conformance/SPEC.md). Regenerate the lists with
 * {@code scripts/sync-reserved-words.sh} after a sync that changes the appendix.
 */
class ReservedWordsSpecTest {

    /** Words off every list, which every dialect must accept (SPEC.md, "Reserved words"). */
    private static final List<String> OFF_EVERY_LIST = List.of("hour", "month", "name", "plan");

    static Stream<Arguments> dialects() {
        return Stream.of(
                Arguments.of("postgresql", new PostgresDialect()),
                Arguments.of("mysql", new MySqlDialect()),
                Arguments.of("sqlite", new SqliteDialect()),
                Arguments.of("duckdb", new DuckDbDialect()),
                Arguments.of("bigquery", new BigQueryDialect()),
                Arguments.of("spark", new SparkDialect()),
                Arguments.of("opensearch", new OpenSearchDialect()));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("dialects")
    void listEqualsSpecAppendix(String key, Dialect dialect) throws IOException {
        List<String> spec = specLists().get(key);
        assertThat(spec).as("SPEC.md has a list for %s", key).isNotNull().isNotEmpty();
        assertThat(new TreeSet<>(spec)).as("SPEC.md's list for %s has no duplicates", key).hasSize(spec.size());
        assertThat(new TreeSet<>(dialect.reservedKeywords()))
                .as("%s reserved words against SPEC.md (run scripts/sync-reserved-words.sh)", key)
                .isEqualTo(new TreeSet<>(spec));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("dialects")
    void everyListedWordIsRefusedIgnoringCase(String key, Dialect dialect) {
        for (String word : dialect.reservedKeywords()) {
            for (String form : List.of(word, word.toUpperCase(Locale.ROOT))) {
                assertThatThrownBy(() -> dialect.validateFieldName(form))
                        .as("%s field %s", key, form).isInstanceOf(ConversionException.class);
                assertThatThrownBy(() -> dialect.validateLoopVariableName(form))
                        .as("%s loop variable %s", key, form).isInstanceOf(ConversionException.class);
            }
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("dialects")
    void wordsOffTheListAreAccepted(String key, Dialect dialect) {
        for (String word : OFF_EVERY_LIST) {
            assertThatCode(() -> dialect.validateFieldName(word)).as("%s field %s", key, word)
                    .doesNotThrowAnyException();
            assertThatCode(() -> dialect.validateLoopVariableName(word)).as("%s loop variable %s", key, word)
                    .doesNotThrowAnyException();
        }
    }

    /** The lists of SPEC.md's appendix "Reserved words", keyed by the lowercased dialect heading. */
    static Map<String, List<String>> specLists() throws IOException {
        Path spec = Path.of(System.getProperty("conformance.dir", "conformance")).resolve("SPEC.md");
        Map<String, List<String>> lists = new LinkedHashMap<>();
        boolean inAppendix = false;
        boolean inBlock = false;
        String section = null;
        for (String line : Files.readAllLines(spec)) {
            if (inBlock) {
                if (line.startsWith("```")) {
                    inBlock = false;
                    continue;
                }
                for (String word : line.trim().split("\\s+")) {
                    if (!word.isEmpty()) {
                        lists.get(section).add(word.toLowerCase(Locale.ROOT));
                    }
                }
            } else if (line.startsWith("## ")) {
                inAppendix = line.equals("## Reserved words");
                section = null;
            } else if (inAppendix && line.startsWith("### ")) {
                section = line.substring(4).trim().toLowerCase(Locale.ROOT);
            } else if (inAppendix && section != null && line.startsWith("```text")) {
                inBlock = true;
                lists.put(section, new ArrayList<>());
            }
        }
        return lists;
    }

    @org.junit.jupiter.api.Test
    void specHasSevenLists() throws IOException {
        assertThat(specLists().keySet()).containsExactlyInAnyOrderElementsOf(
                Set.of("postgresql", "mysql", "sqlite", "duckdb", "bigquery", "spark", "opensearch"));
    }
}
