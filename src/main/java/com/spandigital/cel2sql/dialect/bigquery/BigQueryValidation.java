package com.spandigital.cel2sql.dialect.bigquery;

import com.spandigital.cel2sql.dialect.ReservedWords;
import com.spandigital.cel2sql.error.ConversionException;

import java.util.Set;
import java.util.regex.Pattern;

/**
 * BigQuery-specific field name validation and reserved keyword management.
 * Ported from the Go {@code dialect/bigquery/validation.go} implementation.
 */
final class BigQueryValidation {

    /** Maximum identifier length in BigQuery. */
    static final int MAX_IDENTIFIER_LENGTH = 300;

    /** Pattern for valid BigQuery identifiers: starts with letter or underscore, then alphanumeric or underscore. */
    private static final Pattern FIELD_NAME_PATTERN = Pattern.compile("^[a-zA-Z_][a-zA-Z0-9_]*$");

    private static final String DIALECT = "bigquery";

    /**
     * The dialect's reserved words, lowercased: the list in the conformance suite's SPEC.md,
     * appendix "Reserved words" ({@link ReservedWords}).
     */
    private static final Set<String> RESERVED_SQL_KEYWORDS = ReservedWords.load(DIALECT);

    private BigQueryValidation() {
        // utility class
    }

    /**
     * Validates a field name for use as a BigQuery identifier.
     *
     * @param name the field name to validate
     * @throws ConversionException if the field name is empty, too long, contains invalid characters,
     *                             or is a reserved keyword
     */
    static void validateFieldName(String name) throws ConversionException {
        if (name == null || name.isEmpty()) {
            throw new ConversionException("field name cannot be empty",
                    "field name cannot be empty");
        }
        if (name.length() > MAX_IDENTIFIER_LENGTH) {
            String detail = String.format(
                    "field name \"%s\" exceeds BigQuery maximum identifier length of %d characters",
                    name, MAX_IDENTIFIER_LENGTH);
            throw new ConversionException("Invalid field name", detail);
        }
        if (!FIELD_NAME_PATTERN.matcher(name).matches()) {
            String detail = String.format(
                    "field name \"%s\" must start with a letter or underscore and contain only alphanumeric characters and underscores",
                    name);
            throw new ConversionException("Invalid field name", detail);
        }
        if (RESERVED_SQL_KEYWORDS.contains(name.toLowerCase(java.util.Locale.ROOT))) {
            String detail = String.format(
                    "field name \"%s\" is a reserved SQL keyword and cannot be used without quoting",
                    name);
            throw new ConversionException("Invalid field name", detail);
        }
    }

    /**
     * Returns the set of reserved SQL keywords for BigQuery.
     *
     * @return an unmodifiable set of lowercased reserved keywords
     */
    static Set<String> getReservedKeywords() {
        return RESERVED_SQL_KEYWORDS;
    }
}
