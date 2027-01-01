package com.spandigital.cel2sql.dialect.spark;

import com.spandigital.cel2sql.dialect.ReservedWords;
import com.spandigital.cel2sql.error.ConversionException;

import java.util.Set;
import java.util.regex.Pattern;

/**
 * Spark-specific field name validation and reserved keyword management.
 * Ported from the Go {@code dialect/spark/validation.go} implementation.
 */
final class SparkValidation {

    /**
     * 0: Spark documents no limit on a column name, and 3.5.3 and 4.3.0 create and read one of
     * 1,000 characters (cel2sql-conformance SPEC.md, "Limits", "Column names"). Before suite
     * v0.31.0 this was 128, which Spark does not enforce.
     */
    static final int MAX_IDENTIFIER_LENGTH = 0;

    /** Pattern for valid Spark identifiers (unquoted form): letter or underscore start, alphanumeric or underscore body. */
    private static final Pattern FIELD_NAME_PATTERN = Pattern.compile("^[a-zA-Z_][a-zA-Z0-9_]*$");

    private static final String DIALECT = "spark";

    /**
     * The dialect's reserved words, lowercased: the list in the conformance suite's SPEC.md,
     * appendix "Reserved words" ({@link ReservedWords}).
     */
    private static final Set<String> RESERVED_SQL_KEYWORDS = ReservedWords.load(DIALECT);

    private SparkValidation() {}

    static void validateFieldName(String name) throws ConversionException {
        validateFieldName(name, MAX_IDENTIFIER_LENGTH);
    }

    /**
     * Validates a name held to {@code maxLength} characters, 0 for no limit. Spark limits neither
     * a column name nor an alias (cel2sql-conformance SPEC.md, "Limits").
     */
    static void validateFieldName(String name, int maxLength) throws ConversionException {
        if (name == null || name.isEmpty()) {
            throw new ConversionException(
                    "Invalid field name",
                    "field name cannot be empty");
        }
        if (maxLength > 0 && name.length() > maxLength) {
            throw new ConversionException(
                    "Invalid field name",
                    String.format(java.util.Locale.ROOT, "field name length %d exceeds Spark limit of %d",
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
