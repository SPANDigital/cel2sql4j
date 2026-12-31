package com.spandigital.cel2sql.dialect;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Set;

/**
 * The reserved words of each dialect, as the conformance suite's SPEC.md publishes them in its
 * appendix "Reserved words". A field name or a loop variable on its dialect's list, ignoring ASCII
 * case, fails with {@code invalid-field-name}; a word off the list is accepted unless another rule
 * (characters, length) refuses it.
 *
 * <p>The lists are data, in {@code reserved-words/<dialect>.txt} beside this class, generated from
 * the pinned SPEC.md by {@code scripts/sync-reserved-words.sh}. Internal to cel2sql4j's dialects.
 */
public final class ReservedWords {

    private ReservedWords() {}

    /**
     * Loads the list of {@code dialect} (one of {@code postgresql}, {@code mysql}, {@code sqlite},
     * {@code duckdb}, {@code bigquery}, {@code spark}, {@code opensearch}), lowercased.
     */
    public static Set<String> load(String dialect) {
        String resource = "reserved-words/" + dialect + ".txt";
        try (InputStream in = ReservedWords.class.getResourceAsStream(resource)) {
            if (in == null) {
                throw new IllegalStateException("missing resource " + resource);
            }
            Set<String> words = new LinkedHashSet<>();
            BufferedReader reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8));
            for (String line; (line = reader.readLine()) != null; ) {
                String word = line.strip();
                if (!word.isEmpty() && !word.startsWith("#")) {
                    words.add(word.toLowerCase(Locale.ROOT));
                }
            }
            return Collections.unmodifiableSet(words);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
