package com.spandigital.cel2sql.dialect.opensearch;

import com.spandigital.cel2sql.dialect.ReservedWords;
import com.spandigital.cel2sql.error.ConversionException;

import java.util.Set;
import java.util.regex.Pattern;

/**
 * OpenSearch SQL field name validation and reserved keywords.
 * Ported from the Go {@code dialect/opensearch/validation.go} implementation.
 */
final class OpenSearchValidation {

    /**
     * The longest name of a field: {@code index.mapping.field_name_length.limit}, 50,000 by
     * default on 3.5.0, counted for each segment of a path (cel2sql-conformance SPEC.md,
     * "Limits", "Column names").
     */
    static final int MAX_IDENTIFIER_LENGTH = 50_000;

    /**
     * Valid OpenSearch SQL bare identifiers. Field names in an index mapping may contain other
     * characters, but cel2sql never quotes identifiers, so only names that are valid bare
     * identifiers are accepted.
     */
    private static final Pattern FIELD_NAME_PATTERN = Pattern.compile("^[a-zA-Z_][a-zA-Z0-9_]*$");

    private static final String DIALECT = "opensearch";

    /**
     * The dialect's reserved words, lowercased: the list in the conformance suite's SPEC.md,
     * appendix "Reserved words" ({@link ReservedWords}).
     */
    private static final Set<String> RESERVED_SQL_KEYWORDS = ReservedWords.load(DIALECT);

    private OpenSearchValidation() {}

    static void validateFieldName(String name) throws ConversionException {
        validateFieldName(name, MAX_IDENTIFIER_LENGTH);
    }

    /** Validates a name held to {@code maxLength} characters, 0 for no limit. */
    static void validateFieldName(String name, int maxLength) throws ConversionException {
        if (name == null || name.isEmpty()) {
            throw new ConversionException("Invalid field name", "field name cannot be empty");
        }
        if (maxLength > 0 && name.length() > maxLength) {
            throw new ConversionException(
                    "Invalid field name",
                    String.format(java.util.Locale.ROOT, "field name length %d exceeds OpenSearch limit of %d",
                            name.length(), maxLength));
        }
        if (!FIELD_NAME_PATTERN.matcher(name).matches()) {
            throw new ConversionException(
                    "Invalid field name",
                    String.format("field name '%s' must start with a letter or underscore "
                            + "and contain only alphanumeric characters and underscores", name));
        }
        if (RESERVED_SQL_KEYWORDS.contains(name.toLowerCase(java.util.Locale.ROOT))) {
            throw new ConversionException(
                    "Invalid field name",
                    String.format("field name '%s' is a reserved SQL keyword and cannot be used "
                            + "without quoting", name));
        }
    }

    static Set<String> getReservedKeywords() {
        return RESERVED_SQL_KEYWORDS;
    }
}
