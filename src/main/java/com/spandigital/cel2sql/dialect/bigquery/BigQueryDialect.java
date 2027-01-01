package com.spandigital.cel2sql.dialect.bigquery;

import com.spandigital.cel2sql.dialect.Dialect;
import com.spandigital.cel2sql.dialect.DialectName;
import com.spandigital.cel2sql.dialect.IndexAdvisor;
import com.spandigital.cel2sql.dialect.IndexPattern;
import com.spandigital.cel2sql.dialect.IndexRecommendation;
import com.spandigital.cel2sql.dialect.PatternType;
import com.spandigital.cel2sql.dialect.RegexResult;
import com.spandigital.cel2sql.dialect.SqlEmitters;
import com.spandigital.cel2sql.dialect.JSONPath;
import com.spandigital.cel2sql.dialect.SqlWriter;
import com.spandigital.cel2sql.error.ConversionException;

import java.util.List;
import java.util.Set;

/**
 * BigQuery dialect implementation.
 * Implements the {@link Dialect} interface for BigQuery-specific SQL generation.
 *
 * <p>Ported from the Go {@code dialect/bigquery/dialect.go} implementation.</p>
 */
public final class BigQueryDialect implements Dialect, IndexAdvisor {

    public BigQueryDialect() {
    }

    @Override
    public DialectName name() {
        return DialectName.BIGQUERY;
    }

    // --- Literals ---

    @Override
    public void writeStringLiteral(StringBuilder w, String value) {
        w.append('\'').append(escapeStringLiteral(value)).append('\'');
    }

    /**
     * Escapes a value for use inside a single-quoted BigQuery string literal.
     *
     * <p>BigQuery treats a backslash inside a quoted string as an escape
     * character, and rejects a quoted string that contains a raw newline or
     * carriage return. A value ending in a backslash would otherwise swallow the
     * quote that follows it and let the rest of the value run on as SQL, so
     * backslashes are doubled before the quote itself is escaped.</p>
     */
    static String escapeStringLiteral(String value) {
        return value.replace("\\", "\\\\")
                .replace("'", "\\'")
                .replace("\n", "\\n")
                .replace("\r", "\\r");
    }

    @Override
    public void writeBytesLiteral(StringBuilder w, byte[] value) {
        w.append("b\"");
        for (byte b : value) {
            w.append(String.format(java.util.Locale.ROOT, "\\%03o", b & 0xFF));
        }
        w.append('"');
    }

    @Override
    public void writeParamPlaceholder(StringBuilder w, int paramIndex) {
        w.append("@p").append(paramIndex);
    }

    // --- Operators ---

    @Override
    public void writeStringConcat(StringBuilder w, SqlWriter writeLHS, SqlWriter writeRHS) throws ConversionException {
        writeLHS.write();
        w.append(" || ");
        writeRHS.write();
    }

    @Override
    public void writeRegexMatch(StringBuilder w, SqlWriter writeTarget, String pattern, boolean caseInsensitive) throws ConversionException {
        w.append("REGEXP_CONTAINS(");
        writeTarget.write();
        // The pattern is inlined in parameterized mode too, so it goes through
        // the literal writer: a regex is full of backslashes, and BigQuery reads
        // a backslash inside a quoted string as an escape character.
        w.append(", ");
        // REGEXP_CONTAINS has no match option; RE2 reads the (?i) flag that convertRegex
        // removed, so it is put back.
        writeStringLiteral(w, caseInsensitive ? "(?i)" + pattern : pattern);
        w.append(')');
    }

    @Override
    public void writeRegexMatchExpression(StringBuilder w, SqlWriter writeTarget, SqlWriter writePattern)
            throws ConversionException {
        w.append("REGEXP_CONTAINS(");
        writeTarget.write();
        w.append(", ");
        writePattern.write();
        w.append(')');
    }

    @Override
    public void writeLikeEscape(StringBuilder w) {
        // No-op: BigQuery uses backslash as the default escape character, no ESCAPE keyword needed
    }

    /** BigQuery has no {@code POSITION ... IN}: {@code STRPOS(haystack, needle)}. */
    @Override
    public void writeStringPosition(StringBuilder w, SqlWriter writeNeedle, SqlWriter writeHaystack)
            throws ConversionException {
        w.append("STRPOS(");
        writeHaystack.write();
        w.append(", ");
        writeNeedle.write();
        w.append(')');
    }

    @Override
    public void writeArrayMembership(StringBuilder w, SqlWriter writeElem, SqlWriter writeArray) throws ConversionException {
        writeElem.write();
        w.append(" IN UNNEST(");
        writeArray.write();
        w.append(')');
    }

    // --- Type Casting ---

    @Override
    public void writeCastToNumeric(StringBuilder w) {
        w.append("::FLOAT64");
    }

    /** BigQuery has no {@code ::} cast: {@code CAST(value AS FLOAT64)}. */
    @Override
    public void writeJSONNumber(StringBuilder w, SqlWriter writeValue) throws ConversionException {
        w.append("CAST(");
        writeValue.write();
        w.append(" AS FLOAT64)");
    }

    @Override
    public void writeTypeName(StringBuilder w, String celTypeName) {
        switch (celTypeName) {
            case "bool" -> w.append("BOOL");
            case "bytes" -> w.append("BYTES");
            case "double" -> w.append("FLOAT64");
            case "int" -> w.append("INT64");
            case "string" -> w.append("STRING");
            case "uint" -> w.append("INT64");
            default -> w.append(celTypeName.toUpperCase(java.util.Locale.ROOT));
        }
    }

    @Override
    public void writeEpochExtract(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        w.append("UNIX_SECONDS(");
        writeExpr.write();
        w.append(')');
    }

    @Override
    public void writeTimestampCast(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        w.append("CAST(");
        writeExpr.write();
        w.append(" AS TIMESTAMP)");
    }

    /** Null: {@code DIV(a, b)}, which truncates; {@code /} gives a {@code FLOAT64} (SPEC.md, "Integer division"). */
    @Override
    public String intDivisionOperator() {
        return null;
    }

    /** {@code TIMESTAMP_SECONDS(n)}: {@code timestamp(n)} of an int (cel2sql-conformance SPEC.md, "Timestamps from numbers"). */
    @Override
    public void writeTimestampFromUnixSeconds(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        w.append("TIMESTAMP_SECONDS(");
        writeExpr.write();
        w.append(')');
    }

    // --- Arrays ---

    @Override
    public void writeArrayLiteralOpen(StringBuilder w) {
        w.append('[');
    }

    @Override
    public void writeArrayLiteralClose(StringBuilder w) {
        w.append(']');
    }

    @Override
    public void writeArrayLength(StringBuilder w, int dimension, SqlWriter writeExpr) throws ConversionException {
        // No COALESCE, as the conformance suite expects: BigQuery stores no NULL array (a NULL
        // written to an ARRAY column is an empty array), and ARRAY_LENGTH of an empty array is 0,
        // unlike PostgreSQL's ARRAY_LENGTH, which is NULL for an empty array.
        w.append("ARRAY_LENGTH(");
        writeExpr.write();
        w.append(')');
    }

    @Override
    public void writeListIndex(StringBuilder w, SqlWriter writeArray, SqlWriter writeIndex) throws ConversionException {
        writeArray.write();
        w.append("[SAFE_OFFSET(");
        writeIndex.write();
        w.append(")]");
    }

    @Override
    public void writeListIndexConst(StringBuilder w, SqlWriter writeArray, long index) throws ConversionException {
        writeArray.write();
        w.append("[SAFE_OFFSET(").append(index).append(")]");
    }

    @Override
    public void writeEmptyTypedArray(StringBuilder w, String typeName) {
        w.append("ARRAY<").append(bigqueryTypeName(typeName)).append(">[]");
    }

    // --- JSON ---

    @Override
    public void writeJSONFieldAccess(StringBuilder w, SqlWriter writeBase, String fieldName, boolean isFinal) throws ConversionException {
        validateJSONKey(fieldName); // a step of a $ path has room only for a plain name
        String escapedField = escapeJSONFieldName(fieldName);
        if (isFinal) {
            w.append("JSON_VALUE(");
        } else {
            w.append("JSON_QUERY(");
        }
        writeBase.write();
        w.append(", '$.").append(escapedField).append("')");
    }

    /**
     * A path with a list index in it is one path, as an index is one step of it:
     * {@code JSON_VALUE(tree, '$.rows[0].a.b')}, {@code JSON_QUERY} where not {@code isFinal}
     * (cel2sql-conformance SPEC.md, "JSON key chains", "A chain after a list index"). A path of
     * keys only chains a call per key, as before.
     */
    @Override
    public void writeJSONPathAccess(StringBuilder w, SqlWriter writeBase, List<String> path, boolean isFinal)
            throws ConversionException {
        if (!Dialect.hasJSONListIndexStep(path)) {
            Dialect.super.writeJSONPathAccess(w, writeBase, path, isFinal);
            return;
        }
        int computed = -1;
        for (int i = 0; i < path.size() && computed < 0; i++) {
            if (Dialect.computedJSONListIndex(path, i) != null) {
                computed = i;
            }
        }
        if (computed >= 0) {
            // A computed index K reads the element from the list as an array,
            // JSON_QUERY_ARRAY(tree, '$.rows')[SAFE_OFFSET(K)], NULL past the end and for a NULL K,
            // and the rest of the path from the element (cel2sql-conformance SPEC.md, "Computed
            // list indexes", "An index into a JSON list").
            int c = computed;
            JSONPath full = JSONPath.of(path);
            SqlWriter index = Dialect.computedJSONListIndex(path, c);
            SqlWriter element = () -> {
                w.append("JSON_QUERY_ARRAY(");
                writeBase.write();
                if (c > 0) {
                    w.append(", ");
                    SqlEmitters.writeJsonPathString(w, full.subList(0, c), BigQueryDialect::escapeJSONFieldName,
                            SqlEmitters.PathConcat.CONCAT);
                }
                w.append(")[SAFE_OFFSET(");
                index.write();
                w.append(")]");
            };
            JSONPath rest = full.subList(c + 1, path.size());
            if (rest.isEmpty()) {
                if (isFinal) {
                    w.append("JSON_VALUE(");
                    element.write();
                    w.append(')');
                } else {
                    element.write();
                }
            } else if (Dialect.hasComputedJSONListIndex(rest)) {
                writeJSONPathAccess(w, element, rest, isFinal);
            } else {
                w.append(isFinal ? "JSON_VALUE(" : "JSON_QUERY(");
                element.write();
                w.append(", ");
                SqlEmitters.writeJsonPathString(w, rest, BigQueryDialect::escapeJSONFieldName,
                        SqlEmitters.PathConcat.CONCAT);
                w.append(')');
            }
            return;
        }
        w.append(isFinal ? "JSON_VALUE(" : "JSON_QUERY(");
        writeBase.write();
        w.append(", '$");
        for (int i = 0; i < path.size(); i++) {
            w.append(Dialect.jsonPathStep(path, i, escapeJSONFieldName(path.get(i))));
        }
        w.append("')");
    }

    /**
     * {@code JSON_QUERY(x, '$.k') IS NOT NULL}: on a {@code JSON} value {@code JSON_QUERY} gives
     * the JSON value {@code null} for a key whose value is JSON null, which is not SQL NULL, so the
     * test tells such a key from a missing one, where {@code JSON_VALUE} gives SQL NULL for both
     * (cel2sql-conformance SPEC.md, "has() on BigQuery and Spark").
     */
    @Override
    public void writeJSONExistence(StringBuilder w, boolean isJSONB, String fieldName, SqlWriter writeBase) throws ConversionException {
        validateJSONKey(fieldName); // a step of a $ path has room only for a plain name
        String escapedField = escapeJSONFieldName(fieldName);
        w.append("JSON_QUERY(");
        writeBase.write();
        w.append(", '$.").append(escapedField).append("') IS NOT NULL");
    }

    @Override
    public void writeJSONArrayElements(StringBuilder w, boolean isJSONB, boolean asText, SqlWriter writeExpr) throws ConversionException {
        // JSON_VALUE_ARRAY gives each element as text; JSON_QUERY_ARRAY keeps them JSON.
        w.append(asText ? "UNNEST(JSON_VALUE_ARRAY(" : "UNNEST(JSON_QUERY_ARRAY(");
        writeExpr.write();
        w.append("))");
    }

    @Override
    public void writeJSONArrayLength(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        w.append("ARRAY_LENGTH(JSON_QUERY_ARRAY(");
        writeExpr.write();
        w.append("))");
    }

    /** {@code JSON_TYPE(JSON_QUERY(x, '$.k')) = 'null'}; {@code JSON_TYPE} takes a {@code JSON} value. */
    @Override
    public void writeJSONNullTest(StringBuilder w, SqlWriter writeBase, List<String> path, boolean isJSONB)
            throws ConversionException {
        w.append("JSON_TYPE(");
        writeJSONPathAccess(w, writeBase, path, false);
        w.append(") = 'null'");
    }

    /**
     * {@code CASE JSON_TYPE(X) WHEN 'array' THEN 'q' IN UNNEST(JSON_VALUE_ARRAY(X)) WHEN 'object' THEN
     * X['q'] IS NOT NULL END}: the JSON subscript operator takes the key as a value, and gives SQL
     * NULL only for a missing key, JSON null for a key that holds null. {@code JSON_KEYS} is not
     * used: it quotes a key "containing special characters".
     */
    @Override
    public void writeDynJSONMembership(StringBuilder w, SqlWriter writeElem, SqlWriter writeRoot, List<String> path,
                                       boolean coalesce, boolean objectOnly) throws ConversionException {
        SqlWriter x = () -> writeJSONValueAt(w, writeRoot, path);
        Dialect.writeJSONTypeMembershipCase(w, () -> {
            w.append("JSON_TYPE(");
            x.write();
            w.append(')');
        }, "array", "object", () -> {
            writeElem.write();
            w.append(" IN UNNEST(JSON_VALUE_ARRAY(");
            x.write();
            w.append("))");
        }, () -> {
            x.write();
            w.append('[');
            writeElem.write();
            w.append("] IS NOT NULL");
        }, coalesce, objectOnly);
    }

    /** {@code JSON_TYPE(NULL) = 'null'}. */
    @Override
    public void writeJSONNullTestOf(StringBuilder w, SqlWriter writeJSON, boolean isJSONB)
            throws ConversionException {
        w.append("JSON_TYPE(");
        writeJSON.write();
        w.append(") = 'null'");
    }

    /** {@code INT64}. */
    @Override
    public String computedIndexIntType() {
        return "INT64";
    }

    /** {@code JSON_TYPE(JSON_QUERY(tree, '$.n')) = 'number'}. */
    @Override
    public void writeJSONIndexNumberTest(StringBuilder w, SqlWriter writeBase, List<String> path)
            throws ConversionException {
        w.append("JSON_TYPE(");
        writeJSONPathAccess(w, writeBase, path, false);
        w.append(") = 'number'");
    }

    /** {@code JSON_TYPE(JSON_QUERY(x, '$.a')) = 'object'}, {@code JSON_TYPE(x)} for no steps. */
    @Override
    public void writeJSONObjectTest(StringBuilder w, SqlWriter writeBase, List<String> parentPath, boolean isJSONB)
            throws ConversionException {
        w.append("JSON_TYPE(");
        writeJSONValueAt(w, writeBase, parentPath);
        w.append(") = 'object'");
    }

    @Override
    public void writeJSONExtractPath(StringBuilder w, List<String> pathSegments, SqlWriter writeRoot) throws ConversionException {
        if (Dialect.hasComputedJSONListIndex(pathSegments)) {
            writeJSONPathAccess(w, writeRoot, pathSegments, false);
            w.append(" IS NOT NULL");
            return;
        }
        SqlEmitters.writeJsonPathProbe(w, "JSON_QUERY", writeRoot, pathSegments, " IS NOT NULL", BigQueryDialect::escapeJSONFieldName);
    }

    @Override
    public void writeJSONArrayMembership(StringBuilder w, String jsonFunc, SqlWriter writeElem, SqlWriter writeArray) throws ConversionException {
        writeElem.write();
        w.append(" IN UNNEST(JSON_VALUE_ARRAY(");
        writeArray.write();
        w.append("))");
    }

    @Override
    public void writeNestedJSONArrayMembership(StringBuilder w, SqlWriter writeElem, SqlWriter writeArray) throws ConversionException {
        writeElem.write();
        w.append(" IN UNNEST(JSON_VALUE_ARRAY(");
        writeArray.write();
        w.append("))");
    }

    // --- Timestamps ---

    @Override
    public void writeDuration(StringBuilder w, long value, String unit) {
        w.append("INTERVAL ").append(value).append(' ').append(unit);
    }

    @Override
    public void writeInterval(StringBuilder w, SqlWriter writeValue, String unit) throws ConversionException {
        w.append("INTERVAL ");
        writeValue.write();
        w.append(' ').append(unit);
    }

    /**
     * A time and an interval are {@code TIME_ADD(x, INTERVAL n UNIT)} and {@code TIME_SUB(...)}:
     * BigQuery's interval operators take a {@code DATE}, a {@code DATETIME} or a
     * {@code TIMESTAMP}, not a {@code TIME} (cel2sql-conformance SPEC.md, "Intervals", Times).
     * A date or datetime keeps the infix operator.
     */
    @Override
    public void writeDateIntervalArithmetic(StringBuilder w, String op, String sqlType, SqlWriter writeValue,
                                            SqlWriter writeInterval) throws ConversionException {
        if (!"TIME".equals(sqlType)) {
            Dialect.super.writeDateIntervalArithmetic(w, op, sqlType, writeValue, writeInterval);
            return;
        }
        w.append("+".equals(op) ? "TIME_ADD(" : "TIME_SUB(");
        writeValue.write();
        w.append(", ");
        writeInterval.write();
        w.append(')');
    }

    /** Every form is one term; {@code (EXTRACT(DAYOFWEEK FROM x) - 1)} is in parentheses already. */
    @Override
    public boolean isCompoundExtract(String part) {
        return false;
    }

    @Override
    public void writeExtract(StringBuilder w, String part, SqlWriter writeExpr, SqlWriter writeTZ) throws ConversionException {
        boolean isDOW = "DOW".equals(part);
        if (isDOW) {
            w.append("(EXTRACT(DAYOFWEEK FROM ");
            writeExpr.write();
            if (writeTZ != null) {
                w.append(" AT TIME ZONE ");
                writeTZ.write();
            }
            w.append(") - 1)");
        } else {
            // BigQuery names the day-of-year field DAYOFYEAR.
            SqlEmitters.writeStandardExtract(w, "DOY".equals(part) ? "DAYOFYEAR" : part, writeExpr, writeTZ);
        }
    }

    /**
     * {@code ts + d}, the {@code TIMESTAMP + INTERVAL} operator, for a duration that is not a
     * literal, such as a conditional: {@code TIMESTAMP_ADD} takes only {@code INTERVAL n unit}
     * with {@code n} an {@code INT64} (cel2sql-conformance SPEC.md, "Durations").
     */
    @Override
    public void writeTimestampMoveByValue(StringBuilder w, String op, SqlWriter writeTS, SqlWriter writeDur)
            throws ConversionException {
        writeTS.write();
        w.append(' ').append(op).append(' ');
        writeDur.write();
    }

    @Override
    public void writeTimestampArithmetic(StringBuilder w, String op, SqlWriter writeTS, SqlWriter writeDur) throws ConversionException {
        if ("+".equals(op)) {
            w.append("TIMESTAMP_ADD(");
        } else {
            w.append("TIMESTAMP_SUB(");
        }
        writeTS.write();
        w.append(", ");
        writeDur.write();
        w.append(')');
    }

    // --- String Functions ---

    @Override
    public void writeContains(StringBuilder w, SqlWriter writeHaystack, SqlWriter writeNeedle) throws ConversionException {
        w.append("STRPOS(");
        writeHaystack.write();
        w.append(", ");
        writeNeedle.write();
        w.append(") > 0");
    }

    @Override
    public void writeSplit(StringBuilder w, SqlWriter writeStr, SqlWriter writeDelim) throws ConversionException {
        SqlEmitters.writeBinaryCall(w, "SPLIT", writeStr, writeDelim);
    }

    /**
     * {@code CASE WHEN ARRAY_LENGTH(A) > n THEN ARRAY_CONCAT(ARRAY_SLICE(A, 0, n-2),
     * [ARRAY_TO_STRING(ARRAY_SLICE(A, n-1, -1), d)]) ELSE A END}: where the split has more than
     * {@code n} pieces, the first {@code n - 1} and the rest joined back together with the
     * delimiter. {@code ARRAY_SLICE} counts from 0 and takes -1 for the last element. Unlike
     * {@code ARRAY(SELECT ...)}, the form is NULL for a NULL string.
     */
    @Override
    public void writeSplitWithLimit(StringBuilder w, SqlWriter writeStr, SqlWriter writeDelim, long limit) throws ConversionException {
        w.append("CASE WHEN ARRAY_LENGTH(");
        writeSplit(w, writeStr, writeDelim);
        w.append(") > ").append(limit).append(" THEN ARRAY_CONCAT(ARRAY_SLICE(");
        writeSplit(w, writeStr, writeDelim);
        w.append(", 0, ").append(limit - 2).append("), [ARRAY_TO_STRING(ARRAY_SLICE(");
        writeSplit(w, writeStr, writeDelim);
        w.append(", ").append(limit - 1).append(", -1), ");
        writeDelim.write();
        w.append(")]) ELSE ");
        writeSplit(w, writeStr, writeDelim);
        w.append(" END");
    }

    @Override
    public void writeJoin(StringBuilder w, SqlWriter writeArray, SqlWriter writeDelim) throws ConversionException {
        SqlEmitters.writeArrayJoin(w, "ARRAY_TO_STRING", writeArray, writeDelim, false);
    }

    @Override
    public void writeFormat(StringBuilder w, String formatSpec, java.util.List<SqlWriter> writeArgs) throws ConversionException {
        // BigQuery FORMAT() accepts C-style %s, %d, %f — pass through unchanged.
        w.append("FORMAT(");
        writeStringLiteral(w, formatSpec);
        for (SqlWriter arg : writeArgs) {
            w.append(", ");
            arg.write();
        }
        w.append(')');
    }

    // --- Comprehensions ---

    @Override
    public void writeUnnest(StringBuilder w, SqlWriter writeSource) throws ConversionException {
        w.append("UNNEST(");
        writeSource.write();
        w.append(')');
    }

    @Override
    public void writeArraySubqueryOpen(StringBuilder w) {
        w.append("ARRAY(SELECT ");
    }

    @Override
    public void writeArraySubqueryExprClose(StringBuilder w) {
        // No-op for BigQuery
    }

    // --- Struct ---

    @Override
    public void writeStructOpen(StringBuilder w) {
        w.append("STRUCT(");
    }

    @Override
    public void writeStructClose(StringBuilder w) {
        w.append(')');
    }

    // --- Validation ---

    /** {@inheritDoc} the documented limit for a column name. */
    @Override
    public int maxGeneratedNameLength() {
        return 300;
    }

    @Override
    public int maxIdentifierLength() {
        return BigQueryValidation.MAX_IDENTIFIER_LENGTH;
    }

    @Override
    public void validateFieldName(String name) throws ConversionException {
        BigQueryValidation.validateFieldName(name);
    }

    @Override
    public Set<String> reservedKeywords() {
        return BigQueryValidation.getReservedKeywords();
    }

    // --- Regex ---

    @Override
    public RegexResult convertRegex(String re2Pattern) throws ConversionException {
        return BigQueryRegex.convertRE2ToBigQuery(re2Pattern);
    }

    @Override
    public boolean supportsRegex() {
        return true;
    }

    // --- Capabilities ---

    /** {@code x IN UNNEST(...)} is NULL for a list that holds a NULL and not {@code x} (SPEC.md, "NULL columns"). */
    @Override
    public boolean jsonArrayMembershipNeedsCoalesce() {
        return true;
    }

    /** A NULL written to an {@code ARRAY} column is read back as an empty array (SPEC.md, "NULL list columns"). */
    @Override
    public boolean listColumnsCanBeNull() {
        return false;
    }

    @Override
    public boolean supportsNativeArrays() {
        return true;
    }

    @Override
    public boolean supportsJSONB() {
        return false;
    }

    @Override
    public boolean supportsIndexAnalysis() {
        return true;
    }

    // --- Index Advisor ---

    @Override
    public IndexRecommendation recommendIndex(IndexPattern pattern) {
        String table = pattern.tableHint() != null && !pattern.tableHint().isEmpty() ? pattern.tableHint() : "table_name";
        String col = pattern.column();
        String safeName = sanitizeIndexName(col);

        return switch (pattern.pattern()) {
            case COMPARISON -> new IndexRecommendation(col, "CLUSTERING",
                    String.format("-- Add '%s' as a clustering key on %s", col, table),
                    String.format("Comparison operations on '%s' benefit from clustering for efficient range queries", col));
            case JSON_ACCESS -> new IndexRecommendation(col, "SEARCH_INDEX",
                    String.format("CREATE SEARCH INDEX idx_%s ON %s (%s);", safeName, table, col),
                    String.format("JSON field access on '%s' benefits from a search index", col));
            case REGEX_MATCH -> null;
            case ARRAY_MEMBERSHIP, ARRAY_COMPREHENSION -> null;
            case JSON_ARRAY_COMPREHENSION -> new IndexRecommendation(col, "SEARCH_INDEX",
                    String.format("CREATE SEARCH INDEX idx_%s ON %s (%s);", safeName, table, col),
                    String.format("JSON array comprehension on '%s' benefits from a search index", col));
        };
    }

    @Override
    public List<PatternType> supportedPatterns() {
        return List.of(PatternType.COMPARISON, PatternType.JSON_ACCESS, PatternType.JSON_ARRAY_COMPREHENSION);
    }

    // --- Internal helpers ---

    private static String escapeJSONFieldName(String fieldName) {
        return escapeStringLiteral(fieldName);
    }

    private static String sanitizeIndexName(String column) {
        String sanitized = column.replace(".", "_").replace(" ", "_").replace("-", "_");
        return sanitized.length() > 50 ? sanitized.substring(0, 50) : sanitized;
    }

    private static String bigqueryTypeName(String typeName) {
        return switch (typeName.toLowerCase(java.util.Locale.ROOT)) {
            case "text", "string", "varchar" -> "STRING";
            case "int", "integer", "bigint", "int64" -> "INT64";
            case "double", "float", "real", "float64" -> "FLOAT64";
            case "boolean", "bool" -> "BOOL";
            case "bytes", "bytea", "blob" -> "BYTES";
            default -> typeName.toUpperCase(java.util.Locale.ROOT);
        };
    }

    // --- SQL date and time types ---

    /**
     * {@code CAST(s AS DATETIME)}, {@code DATETIME(date, time)}, {@code CURRENT_DATETIME(tz)}
     * and {@code TIMESTAMP(dt, tz)}, BigQuery's own functions.
     */
    @Override
    public void writeSqlTypeFunction(StringBuilder w, String function, List<SqlWriter> args)
            throws ConversionException {
        switch (function) {
            case "datetime" -> {
                if (args.size() == 2) {
                    SqlEmitters.writeCall(w, "DATETIME", args);
                } else {
                    SqlEmitters.writeCast(w, args.get(0), "DATETIME");
                }
            }
            case "current_datetime" -> SqlEmitters.writeCall(w, "CURRENT_DATETIME", args);
            case "timestamp" -> SqlEmitters.writeCall(w, "TIMESTAMP", args);
            default -> Dialect.super.writeSqlTypeFunction(w, function, args);
        }
    }

    /**
     * {@code DIV(UNIX_MICROS(TIMESTAMP_MICROS(0) + d), n)}, {@code n} the microseconds in the
     * unit: the epoch moved by {@code d}, in microseconds (cel2sql-conformance SPEC.md, "Duration
     * accessors", written from BigQuery's documentation).
     */
    @Override
    public void writeDurationTotal(StringBuilder w, String part, SqlWriter writeDuration, boolean compound)
            throws ConversionException {
        w.append("DIV(UNIX_MICROS(TIMESTAMP_MICROS(0) + ");
        if (compound) {
            w.append('(');
        }
        writeDuration.write();
        if (compound) {
            w.append(')');
        }
        w.append("), ").append(Dialect.durationPartMicros(part)).append(')');
    }

    /** A literal above 2^63 - 1, the largest {@code INT64} literal, is {@code NUMERIC '...'}. */
    @Override
    public void writeUintLiteral(StringBuilder w, String digits) {
        if (new java.math.BigInteger(digits).compareTo(java.math.BigInteger.valueOf(Long.MAX_VALUE)) > 0) {
            w.append("NUMERIC '").append(digits).append('\'');
        } else {
            w.append(digits);
        }
    }

    /** False: BigQuery has no array of arrays. */
    @Override
    public boolean supportsListsOfLists() {
        return false;
    }

    /** {@code JSON_VALUE_ARRAY(x)}: each element as text. */
    @Override
    public void writeJSONArrayInConcat(StringBuilder w, SqlWriter writeArray, boolean isJSONB)
            throws ConversionException {
        w.append("JSON_VALUE_ARRAY(");
        writeArray.write();
        w.append(')');
    }

    /** {@code ARRAY(SELECT CAST(e AS INT64) FROM UNNEST(JSON_VALUE_ARRAY(x)) AS e)}, {@code FLOAT64}. */
    @Override
    public void writeTypedJSONArray(StringBuilder w, SqlWriter writeArray, boolean isJSONB, String elemType)
            throws ConversionException {
        w.append("ARRAY(SELECT CAST(e AS ").append("DOUBLE".equals(elemType) ? "FLOAT64" : "INT64")
            .append(") FROM UNNEST(");
        writeJSONArrayInConcat(w, writeArray, isJSONB);
        w.append(") AS e)");
    }

    /** True: a JSON list of numbers is a native array of its type (SPEC.md, "JSON lists"). */
    @Override
    public boolean supportsTypedJSONArrays() {
        return true;
    }

    /** True: {@code x IN UNNEST(NULL)} is false (SPEC.md, "NULL lists in a concatenation"). */
    @Override
    public boolean concatenationMembershipNeedsGuard() {
        return true;
    }
}
