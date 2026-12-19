package com.spandigital.cel2sql.opensearch;

/**
 * Thrown when an OpenSearch index mapping cannot be turned into a schema: a malformed mapping,
 * an invalid index name, a mapping response without the index, or an index with no mapped
 * fields. The Java equivalent of Go's {@code opensearch.ErrInvalidSchema}.
 */
public class InvalidSchemaException extends Exception {
    private static final long serialVersionUID = 1L;

    public InvalidSchemaException(String message) {
        super(message);
    }

    public InvalidSchemaException(String message, Throwable cause) {
        super(message, cause);
    }
}
