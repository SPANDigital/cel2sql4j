package com.spandigital.cel2sql.dialect.opensearch;

import com.spandigital.cel2sql.error.ConversionException;

import java.util.Set;
import java.util.regex.Pattern;

/**
 * OpenSearch SQL field name validation and reserved keywords.
 * Ported from the Go {@code dialect/opensearch/validation.go} implementation.
 */
final class OpenSearchValidation {

    /** OpenSearch documents no identifier length limit, so none is enforced. */
    static final int MAX_IDENTIFIER_LENGTH = 0;

    /**
     * Valid OpenSearch SQL bare identifiers. Field names in an index mapping may contain other
     * characters, but cel2sql never quotes identifiers, so only names that are valid bare
     * identifiers are accepted.
     */
    private static final Pattern FIELD_NAME_PATTERN = Pattern.compile("^[a-zA-Z_][a-zA-Z0-9_]*$");

    /**
     * The keywords of the OpenSearch SQL grammar ({@code OpenSearchSQLLexer.g4}) that cannot be
     * used as a bare identifier. The grammar's {@code keywordsCanBeId} rule lets function names
     * such as {@code nested}, {@code score}, {@code query} and words such as {@code host} or
     * {@code message} be used as field names, so those are deliberately absent.
     */
    private static final Set<String> RESERVED_SQL_KEYWORDS = Set.of(
            "all", "and", "as", "asc", "between",
            "boolean", "by", "case", "cast", "cross",
            "date", "datetime", "day", "delete", "desc",
            "describe", "distinct", "double", "else", "end",
            "escape", "exists", "false", "first", "float",
            "from", "group", "having", "hour", "in",
            "inner", "int", "integer", "interval", "is",
            "join", "last", "left", "like", "limit",
            "long", "match", "microsecond", "minus", "minute",
            "missing", "month", "natural", "not", "null",
            "nulls", "on", "or", "order", "outer",
            "over", "partition", "quarter", "regexp", "right",
            "second", "select", "show", "string", "then",
            "time", "timestamp", "true", "union", "using",
            "week", "when", "where", "year");

    private OpenSearchValidation() {}

    static void validateFieldName(String name) throws ConversionException {
        if (name == null || name.isEmpty()) {
            throw new ConversionException("Invalid field name", "field name cannot be empty");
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
