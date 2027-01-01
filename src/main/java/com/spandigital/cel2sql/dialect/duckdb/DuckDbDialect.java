package com.spandigital.cel2sql.dialect.duckdb;

import com.spandigital.cel2sql.dialect.Dialect;
import com.spandigital.cel2sql.dialect.DialectName;
import com.spandigital.cel2sql.dialect.IndexAdvisor;
import com.spandigital.cel2sql.dialect.IndexPattern;
import com.spandigital.cel2sql.dialect.IndexRecommendation;
import com.spandigital.cel2sql.dialect.PatternType;
import com.spandigital.cel2sql.dialect.RegexResult;
import com.spandigital.cel2sql.dialect.SqlEmitters;
import com.spandigital.cel2sql.dialect.SqlWriter;
import com.spandigital.cel2sql.error.ConversionException;

import java.util.HexFormat;
import java.util.List;
import java.util.Set;

/**
 * DuckDB dialect implementation.
 * Implements the {@link Dialect} interface for DuckDB-specific SQL generation.
 *
 * <p>Ported from the Go {@code dialect/duckdb/dialect.go} implementation.</p>
 */
public final class DuckDbDialect implements Dialect, IndexAdvisor {

    public DuckDbDialect() {
    }

    @Override
    public DialectName name() {
        return DialectName.DUCKDB;
    }

    // --- Literals ---

    @Override
    public void writeStringLiteral(StringBuilder w, String value) {
        String escaped = value.replace("'", "''");
        w.append('\'').append(escaped).append('\'');
    }

    @Override
    public void writeBytesLiteral(StringBuilder w, byte[] value) {
        w.append("'\\x");
        w.append(HexFormat.of().formatHex(value));
        w.append('\'');
    }

    /**
     * {@code '\xHH\xHH...'::BLOB}, every byte escaped. A string cast to BLOB reads
     * {@code \xHH} as one byte and any other character as itself, so the hex digits cannot be
     * run together as in {@link #writeBytesLiteral}.
     */
    @Override
    public void writeTypedBytesLiteral(StringBuilder w, byte[] value) {
        HexFormat hex = HexFormat.of().withUpperCase();
        w.append('\'');
        for (byte b : value) {
            w.append("\\x").append(hex.toHexDigits(b));
        }
        w.append("'::BLOB");
    }

    /** DuckDB has no {@code LENGTH} for a BLOB; {@code octet_length} counts its bytes. */
    @Override
    public void writeBytesLength(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        w.append("octet_length(");
        writeExpr.write();
        w.append(')');
    }

    @Override
    public void writeParamPlaceholder(StringBuilder w, int paramIndex) {
        w.append('$').append(paramIndex);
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
        // regexp_matches finds the pattern anywhere in the string, as CEL's matches() does, on
        // every DuckDB version. The ~ operator must match the whole string before DuckDB 2.0.
        w.append("regexp_matches(");
        writeTarget.write();
        w.append(", ");
        writeStringLiteral(w, pattern);
        if (caseInsensitive) {
            w.append(", 'i'");
        }
        w.append(')');
    }

    @Override
    public void writeRegexMatchExpression(StringBuilder w, SqlWriter writeTarget, SqlWriter writePattern)
            throws ConversionException {
        w.append("regexp_matches(");
        writeTarget.write();
        w.append(", ");
        writePattern.write();
        w.append(')');
    }

    @Override
    public void writeLikeEscape(StringBuilder w) {
        w.append(" ESCAPE '\\'");
    }

    @Override
    public void writeArrayMembership(StringBuilder w, SqlWriter writeElem, SqlWriter writeArray) throws ConversionException {
        writeElem.write();
        w.append(" = ANY(");
        writeArray.write();
        w.append(')');
    }

    // --- Type Casting ---

    @Override
    public void writeCastToNumeric(StringBuilder w) {
        w.append("::DOUBLE");
    }

    @Override
    public void writeTypeName(StringBuilder w, String celTypeName) {
        switch (celTypeName) {
            case "bool" -> w.append("BOOLEAN");
            case "bytes" -> w.append("BLOB");
            case "double" -> w.append("DOUBLE");
            case "int" -> w.append("BIGINT");
            case "string" -> w.append("VARCHAR");
            case "uint" -> w.append("UBIGINT");
            default -> w.append(celTypeName.toUpperCase(java.util.Locale.ROOT));
        }
    }

    @Override
    public void writeEpochExtract(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        w.append("EXTRACT(EPOCH FROM ");
        writeExpr.write();
        w.append(")::BIGINT");
    }

    @Override
    public void writeTimestampCast(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        w.append("CAST(");
        writeExpr.write();
        w.append(" AS TIMESTAMPTZ)");
    }

    /**
     * {@code //}, which truncates toward zero, also for negatives, and is exact for a
     * {@code BIGINT} beyond 2^53; {@code /} gives a {@code DOUBLE} (SPEC.md, "Integer division").
     */
    @Override
    public String intDivisionOperator() {
        return "//";
    }

    /** {@code to_timestamp(n)}: {@code timestamp(n)} of an int (cel2sql-conformance SPEC.md, "Timestamps from numbers"). */
    @Override
    public void writeTimestampFromUnixSeconds(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        w.append("to_timestamp(");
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
        w.append("COALESCE(array_length(");
        writeExpr.write();
        w.append("), 0)");
    }

    /** {@code array_length(x)}, without the {@code COALESCE} of a stored array's length. */
    @Override
    public void writeSplitLength(StringBuilder w, SqlWriter writeSplit) throws ConversionException {
        w.append("array_length(");
        writeSplit.write();
        w.append(')');
    }

    @Override
    public void writeListIndex(StringBuilder w, SqlWriter writeArray, SqlWriter writeIndex) throws ConversionException {
        writeArray.write();
        w.append('[');
        writeIndex.write();
        w.append(" + 1]");
    }

    @Override
    public void writeListIndexConst(StringBuilder w, SqlWriter writeArray, long index) throws ConversionException {
        writeArray.write();
        w.append('[').append(index + 1).append(']');
    }

    @Override
    public void writeEmptyTypedArray(StringBuilder w, String typeName) {
        w.append("[]::").append(typeName).append("[]");
    }

    // --- JSON ---

    @Override
    public void writeJSONFieldAccess(StringBuilder w, SqlWriter writeBase, String fieldName, boolean isFinal) throws ConversionException {
        SqlEmitters.writeArrowJsonAccess(w, writeBase, fieldName, isFinal, DuckDbDialect::escapeJSONFieldName);
    }

    /**
     * A chain of more than one step is parenthesized: DuckDB 2.0 reads
     * {@code a->'k'->>'j' = 'v'} as {@code a->('k'->>('j' = 'v'))}.
     */
    @Override
    public void writeJSONPathAccess(StringBuilder w, SqlWriter writeBase, List<String> path, boolean isFinal)
            throws ConversionException {
        if (path.size() > 1) {
            w.append('(');
            Dialect.super.writeJSONPathAccess(w, writeBase, path, isFinal);
            w.append(')');
        } else {
            Dialect.super.writeJSONPathAccess(w, writeBase, path, isFinal);
        }
    }

    /**
     * A single-step access is parenthesized too: before 2.0, {@code ->} and {@code ->>} bind
     * more loosely than an operator to their left, so DuckDB 1.x reads
     * {@code age > 30 AND page->>'title' = 'test'} with {@code age > 30 AND page} as the left
     * operand of {@code ->>}, and {@code 'test' = page->>'title'} as
     * {@code ('test' = page)->>'title'}. A chain of two or more steps is parenthesized already.
     */
    @Override
    public void writeJSONComparisonOperand(StringBuilder w, SqlWriter writeBase, List<String> path, boolean isFinal)
            throws ConversionException {
        if (path.size() == 1) {
            w.append('(');
            writeJSONPathAccess(w, writeBase, path, isFinal);
            w.append(')');
        } else {
            writeJSONPathAccess(w, writeBase, path, isFinal);
        }
    }

    /** Parenthesized as an operand of a comparison is: {@link #writeJSONComparisonOperand}. */
    @Override
    public void writeJSONConcatOperand(StringBuilder w, SqlWriter writeBase, List<String> path, boolean isFinal,
                                       boolean leftOperand) throws ConversionException {
        writeJSONComparisonOperand(w, writeBase, path, isFinal);
    }

    @Override
    public void writeJSONExistence(StringBuilder w, boolean isJSONB, String fieldName, SqlWriter writeBase) throws ConversionException {
        validateJSONKey(fieldName); // a step of a $ path has room only for a plain name
        w.append("json_exists(");
        writeBase.write();
        String escapedField = escapeJSONFieldName(fieldName);
        w.append(", '$.").append(escapedField).append("')");
    }

    @Override
    public void writeJSONArrayElements(StringBuilder w, boolean isJSONB, boolean asText, SqlWriter writeExpr) throws ConversionException {
        // A JSON array cast to a list is unnested as a native list. Cast to VARCHAR[], each
        // element is its text without the quotes of a JSON string, on 1.4, 1.5 and 2.0.
        w.append("UNNEST(CAST(");
        writeExpr.write();
        w.append(asText ? " AS VARCHAR[]))" : " AS JSON[]))");
    }

    /** {@code UNNEST(CAST(x AS VARCHAR[])) AS _t(iterVar)}, named as {@link #writeComprehensionSource} names it. */
    @Override
    public void writeJSONArrayComprehensionSource(StringBuilder w, SqlWriter writeArray, boolean isJSONB,
                                                  String iterVar) throws ConversionException {
        writeJSONArrayComprehensionSource(w, writeArray, isJSONB, true, iterVar);
    }

    /**
     * {@code UNNEST(CAST(x AS VARCHAR[])) AS _t(iterVar)} for elements as text, and
     * {@code UNNEST(CAST(x AS JSON[])) AS _t(iterVar)} for elements as JSON values.
     */
    @Override
    public void writeJSONArrayComprehensionSource(StringBuilder w, SqlWriter writeArray, boolean isJSONB,
                                                  boolean asText, String iterVar) throws ConversionException {
        writeJSONArrayElements(w, isJSONB, asText, writeArray);
        w.append(" AS _t(").append(iterVar).append(')');
    }

    /** The length of an empty JSON array is 0; a missing list stays NULL. */
    @Override
    public void writeJSONArrayLength(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        w.append("json_array_length(");
        writeExpr.write();
        w.append(')');
    }

    /** {@code json_type(x->'k') = 'NULL'}. */
    @Override
    public void writeJSONNullTest(StringBuilder w, SqlWriter writeBase, List<String> path, boolean isJSONB)
            throws ConversionException {
        w.append("json_type(");
        writeJSONPathAccess(w, writeBase, path, false);
        w.append(") = 'NULL'");
    }

    /**
     * {@code CASE json_type(X) WHEN 'ARRAY' THEN EXISTS (SELECT 1 FROM json_each(X) WHERE
     * json_extract_string(value, '$') = 'q') WHEN 'OBJECT' THEN list_contains(json_keys(X), 'q') END}.
     */
    @Override
    public void writeDynJSONMembership(StringBuilder w, SqlWriter writeElem, SqlWriter writeRoot, List<String> path,
                                       boolean coalesce, boolean objectOnly) throws ConversionException {
        writeDynJSONMembership(w, writeElem, true, writeRoot, path, coalesce, objectOnly);
    }

    /**
     * As {@link #writeDynJSONMembership(StringBuilder, SqlWriter, SqlWriter, List, boolean, boolean)};
     * a value sought that is not a literal is written outside the subquery over
     * {@code json_each}, {@code e IN (SELECT json_extract_string(value, '$') FROM json_each(X))},
     * so that a column {@code value} is not captured.
     */
    @Override
    public void writeDynJSONMembership(StringBuilder w, SqlWriter writeElem, boolean elemIsLiteral,
                                       SqlWriter writeRoot, List<String> path, boolean coalesce,
                                       boolean objectOnly) throws ConversionException {
        SqlWriter x = () -> writeJSONValueAt(w, writeRoot, path);
        Dialect.writeJSONTypeMembershipCase(w, () -> {
            w.append("json_type(");
            x.write();
            w.append(')');
        }, "ARRAY", "OBJECT", () -> {
            writeJsonEachTextMembership(w, x, writeElem, elemIsLiteral);
        }, () -> {
            // list_contains(l, NULL) is NULL; a NULL column sought is FALSE.
            if (!elemIsLiteral) {
                w.append("COALESCE(");
            }
            w.append("list_contains(json_keys(");
            x.write();
            w.append("), ");
            writeElem.write();
            w.append(')');
            if (!elemIsLiteral) {
                w.append(", FALSE)");
            }
        }, false, objectOnly);
    }

    /** {@code json_type(NULL) = 'NULL'}. */
    @Override
    public void writeJSONNullTestOf(StringBuilder w, SqlWriter writeJSON, boolean isJSONB)
            throws ConversionException {
        w.append("json_type(");
        writeJSON.write();
        w.append(") = 'NULL'");
    }

    /** {@code json_type(tree->'n') IN ('BIGINT', 'UBIGINT', 'DOUBLE')}. */
    @Override
    public void writeJSONIndexNumberTest(StringBuilder w, SqlWriter writeBase, List<String> path)
            throws ConversionException {
        w.append("json_type(");
        writeJSONPathAccess(w, writeBase, path, false);
        w.append(") IN ('BIGINT', 'UBIGINT', 'DOUBLE')");
    }

    /** {@code json_type(x->'a') = 'OBJECT'}, a path of two steps or more in parentheses. */
    @Override
    public void writeJSONObjectTest(StringBuilder w, SqlWriter writeBase, List<String> parentPath, boolean isJSONB)
            throws ConversionException {
        w.append("json_type(");
        writeJSONValueAt(w, writeBase, parentPath);
        w.append(") = 'OBJECT'");
    }

    @Override
    public void writeJSONExtractPath(StringBuilder w, List<String> pathSegments, SqlWriter writeRoot) throws ConversionException {
        SqlEmitters.writeJsonPathProbe(w, "json_exists", writeRoot, pathSegments, "",
                DuckDbDialect::escapeJSONFieldName, SqlEmitters.PathConcat.PIPES);
    }

    @Override
    public void writeJSONArrayMembership(StringBuilder w, String jsonFunc, SqlWriter writeElem, SqlWriter writeArray) throws ConversionException {
        writeJsonEachTextMembership(w, writeArray, writeElem);
    }

    /**
     * The {@code value} column of DuckDB's {@code json_each} is JSON, and comparing it with a
     * string parses the string as JSON, which fails; {@code json_extract_string} gives the
     * element as text.
     */
    @Override
    public void writeJSONArrayMembership(StringBuilder w, String jsonFunc, SqlWriter writeElem,
                                         boolean elemIsLiteral, SqlWriter writeArray) throws ConversionException {
        writeJsonEachTextMembership(w, writeArray, writeElem, elemIsLiteral);
    }

    @Override
    public void writeNestedJSONArrayMembership(StringBuilder w, SqlWriter writeElem, boolean elemIsLiteral,
                                               SqlWriter writeArray) throws ConversionException {
        writeJsonEachTextMembership(w, writeArray, writeElem, elemIsLiteral);
    }

    /**
     * {@link #writeJsonEachTextMembership(StringBuilder, SqlWriter, SqlWriter)} for a literal; any
     * other value sought is read outside the subquery, so that a column {@code value} is not
     * captured, {@code COALESCE(e IN (SELECT json_extract_string(value, '$') FROM json_each(X)), FALSE)}:
     * a JSON null in the list or a NULL column does not make it NULL (a value read from JSON is
     * guarded by the converter).
     */
    private static void writeJsonEachTextMembership(StringBuilder w, SqlWriter writeArray, SqlWriter writeElem,
                                                    boolean elemIsLiteral) throws ConversionException {
        if (elemIsLiteral) {
            writeJsonEachTextMembership(w, writeArray, writeElem);
            return;
        }
        w.append("COALESCE(");
        writeElem.write();
        w.append(" IN (SELECT json_extract_string(value, '$') FROM json_each(");
        writeArray.write();
        w.append(")), FALSE)");
    }

    private static void writeJsonEachTextMembership(StringBuilder w, SqlWriter writeArray, SqlWriter writeElem)
            throws ConversionException {
        w.append("EXISTS (SELECT 1 FROM json_each(");
        writeArray.write();
        w.append(") WHERE json_extract_string(value, '$') = ");
        writeElem.write();
        w.append(')');
    }

    /** A JSON value sought that names a column of {@code json_each} is read outside the subquery. */
    @Override
    public void writeJSONValueInJSONArray(StringBuilder w, String jsonFunc, SqlWriter writeElem,
                                          boolean exposesName, SqlWriter writeArray) throws ConversionException {
        if (exposesName) {
            writeJsonEachTextMembership(w, writeArray, writeElem, false);
        } else {
            writeJSONValueInJSONArray(w, jsonFunc, writeElem, writeArray);
        }
    }

    @Override
    public void writeNestedJSONArrayMembership(StringBuilder w, SqlWriter writeElem, SqlWriter writeArray) throws ConversionException {
        writeJsonEachTextMembership(w, writeArray, writeElem);
    }

    // --- Timestamps ---

    @Override
    public void writeDuration(StringBuilder w, long value, String unit) {
        // INTERVAL -30 MINUTE is a parser error on DuckDB; a negative count is parenthesized.
        w.append("INTERVAL ");
        if (value < 0) {
            w.append('(').append(value).append(')');
        } else {
            w.append(value);
        }
        w.append(' ').append(unit);
    }

    @Override
    public void writeInterval(StringBuilder w, SqlWriter writeValue, String unit) throws ConversionException {
        // INTERVAL takes a number literal or a parenthesized expression: INTERVAL (age) DAY.
        w.append("INTERVAL ");
        int start = w.length();
        writeValue.write();
        String count = w.substring(start);
        if (!count.matches("[0-9]+")) {
            w.setLength(start);
            w.append('(').append(count).append(')');
        }
        w.append(' ').append(unit);
    }

    /** Only {@code EXTRACT(MILLISECONDS FROM x) % 1000} has an operator at its top level. */
    @Override
    public boolean isCompoundExtract(String part) {
        return "MILLISECOND".equals(part);
    }

    @Override
    public void writeExtract(StringBuilder w, String part, SqlWriter writeExpr, SqlWriter writeTZ) throws ConversionException {
        if ("MILLISECOND".equals(part)) {
            // EXTRACT(MILLISECONDS ...) is the seconds and their fraction, in milliseconds: 7123.
            SqlEmitters.writeStandardExtract(w, "MILLISECONDS", writeExpr, writeTZ);
            w.append(" % 1000");
            return;
        }
        // EXTRACT(DOW ...) is 0 for Sunday, as in CEL, and EXTRACT(SECOND ...) is a whole number.
        SqlEmitters.writeStandardExtract(w, part, writeExpr, writeTZ);
    }

    @Override
    public void writeTimestampArithmetic(StringBuilder w, String op, SqlWriter writeTS, SqlWriter writeDur) throws ConversionException {
        writeTS.write();
        w.append(' ').append(op).append(' ');
        writeDur.write();
    }

    // --- String Functions ---

    @Override
    public void writeContains(StringBuilder w, SqlWriter writeHaystack, SqlWriter writeNeedle) throws ConversionException {
        w.append("CONTAINS(");
        writeHaystack.write();
        w.append(", ");
        writeNeedle.write();
        w.append(')');
    }

    @Override
    public void writeSplit(StringBuilder w, SqlWriter writeStr, SqlWriter writeDelim) throws ConversionException {
        SqlEmitters.writeBinaryCall(w, "STRING_SPLIT", writeStr, writeDelim);
    }

    /**
     * {@code CASE WHEN array_length(A) > n THEN A[1:n-1] || [array_to_string(A[n:], d)] ELSE A END}:
     * where the split has more than {@code n} pieces, the first {@code n - 1} and the rest joined
     * back together with the delimiter.
     */
    @Override
    public void writeSplitWithLimit(StringBuilder w, SqlWriter writeStr, SqlWriter writeDelim, long limit) throws ConversionException {
        w.append("CASE WHEN array_length(");
        writeSplit(w, writeStr, writeDelim);
        w.append(") > ").append(limit).append(" THEN ");
        writeSplit(w, writeStr, writeDelim);
        w.append("[1:").append(limit - 1).append("] || [array_to_string(");
        writeSplit(w, writeStr, writeDelim);
        w.append('[').append(limit).append(":], ");
        writeDelim.write();
        w.append(")] ELSE ");
        writeSplit(w, writeStr, writeDelim);
        w.append(" END");
    }

    @Override
    public void writeJoin(StringBuilder w, SqlWriter writeArray, SqlWriter writeDelim) throws ConversionException {
        SqlEmitters.writeArrayJoin(w, "ARRAY_TO_STRING", writeArray, writeDelim, false);
    }

    @Override
    public void writeFormat(StringBuilder w, String formatSpec, java.util.List<SqlWriter> writeArgs) throws ConversionException {
        // DuckDB's printf() supports C-style %s/%d/%f directly.
        w.append("printf(");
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
    public void writeComprehensionSource(StringBuilder w, SqlWriter writeSource, String iterVar) throws ConversionException {
        writeUnnest(w, writeSource);
        w.append(" AS _t(").append(iterVar).append(')');
    }

    @Override
    public void writeArraySubqueryOpen(StringBuilder w) {
        w.append("ARRAY(SELECT ");
    }

    @Override
    public void writeArraySubqueryExprClose(StringBuilder w) {
        // No-op for DuckDB
    }

    // --- Struct ---

    @Override
    public void writeStructOpen(StringBuilder w) {
        w.append("ROW(");
    }

    @Override
    public void writeStructClose(StringBuilder w) {
        w.append(')');
    }

    // --- Validation ---

    @Override
    public int maxIdentifierLength() {
        return DuckDbValidation.MAX_IDENTIFIER_LENGTH;
    }

    @Override
    public void validateFieldName(String name) throws ConversionException {
        DuckDbValidation.validateFieldName(name);
    }

    @Override
    public Set<String> reservedKeywords() {
        return DuckDbValidation.getReservedKeywords();
    }

    // --- Regex ---

    @Override
    public RegexResult convertRegex(String re2Pattern) throws ConversionException {
        return DuckDbRegex.convertRE2ToDuckDB(re2Pattern);
    }

    @Override
    public boolean supportsRegex() {
        return true;
    }

    // --- Capabilities ---

    /** {@code x = ANY(NULL)} is false, not NULL (1.4.5, 1.5.6 and 2.0.0). */
    @Override
    public boolean listColumnMembershipNeedsGuard() {
        return true;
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
            case COMPARISON -> new IndexRecommendation(col, "ART",
                    String.format("CREATE INDEX idx_%s ON %s (%s);", safeName, table, col),
                    String.format("Comparison operations on '%s' benefit from an ART index for efficient range queries and equality checks", col));
            case JSON_ACCESS -> new IndexRecommendation(col, "ART",
                    String.format("CREATE INDEX idx_%s_json ON %s (%s);", safeName, table, col),
                    String.format("JSON field access on '%s' may benefit from an ART index", col));
            case REGEX_MATCH -> null;
            case ARRAY_MEMBERSHIP, ARRAY_COMPREHENSION -> new IndexRecommendation(col, "ART",
                    String.format("CREATE INDEX idx_%s ON %s (%s);", safeName, table, col),
                    String.format("Array operations on '%s' may benefit from an ART index", col));
            case JSON_ARRAY_COMPREHENSION -> new IndexRecommendation(col, "ART",
                    String.format("CREATE INDEX idx_%s_json ON %s (%s);", safeName, table, col),
                    String.format("JSON array comprehension on '%s' may benefit from an ART index", col));
        };
    }

    @Override
    public List<PatternType> supportedPatterns() {
        return List.of(PatternType.COMPARISON, PatternType.JSON_ACCESS, PatternType.ARRAY_MEMBERSHIP,
                PatternType.ARRAY_COMPREHENSION, PatternType.JSON_ARRAY_COMPREHENSION);
    }

    // --- Internal helpers ---

    private static String escapeJSONFieldName(String fieldName) {
        return fieldName.replace("'", "''");
    }

    private static String sanitizeIndexName(String column) {
        String sanitized = column.replace(".", "_").replace(" ", "_").replace("-", "_");
        return sanitized.length() > 50 ? sanitized.substring(0, 50) : sanitized;
    }

    /** {@code (slots->>0)}: in parentheses, as a key is ("JSON access on DuckDB"). */
    @Override
    public void writeJSONListIndexComparisonOperand(StringBuilder w, SqlWriter writeElement)
            throws ConversionException {
        int start = w.length();
        writeElement.write();
        if (!isOneParenGroup(w, start)) {
            w.insert(start, '(').append(')');
        }
    }

    /**
     * {@code (v)::DOUBLE}; a chain written in parentheses already serves as the parentheses of
     * the cast, {@code (nums_doc->'nums'->>0)::DOUBLE} (SPEC.md, "JSON lists").
     */
    @Override
    public void writeJSONNumber(StringBuilder w, SqlWriter writeValue) throws ConversionException {
        int start = w.length();
        writeValue.write();
        if (!isOneParenGroup(w, start)) {
            w.insert(start, '(').append(')');
        }
        writeCastToNumeric(w);
    }

    /** Whether {@code w} from {@code start} is one parenthesized group, outside string literals. */
    private static boolean isOneParenGroup(StringBuilder w, int start) {
        if (w.length() - start < 2 || w.charAt(start) != '(' || w.charAt(w.length() - 1) != ')') {
            return false;
        }
        int depth = 0;
        boolean quoted = false;
        for (int i = start; i < w.length(); i++) {
            char c = w.charAt(i);
            if (c == '\'') {
                quoted = !quoted;
            } else if (!quoted && c == '(') {
                depth++;
            } else if (!quoted && c == ')') {
                depth--;
                if (depth == 0 && i < w.length() - 1) {
                    return false;
                }
            }
        }
        return depth == 0;
    }

    /** {@code CAST(x->>'k' AS UBIGINT)}. */
    @Override
    public void writeJSONUint(StringBuilder w, SqlWriter writeValue) throws ConversionException {
        w.append("CAST(");
        writeValue.write();
        w.append(" AS UBIGINT)");
    }

    /** True: {@code ARRAY(SELECT ...)} over a NULL list is an empty list. */
    @Override
    public boolean guardsConcatenationAggregates() {
        return true;
    }

    /**
     * {@code epoch_us(d) // 60000000}: {@code epoch_us} is the length of {@code d} in whole
     * microseconds, a BIGINT, and {@code //} truncates toward zero. {@code EXTRACT(EPOCH ...)} is
     * a DOUBLE, which lost the last digit of 1001 ms (cel2sql-conformance SPEC.md, "Duration
     * accessors"). {@code d} is a function argument and takes no parentheses.
     */
    @Override
    public void writeDurationTotal(StringBuilder w, String part, SqlWriter writeDuration, boolean compound)
            throws ConversionException {
        w.append("epoch_us(");
        writeDuration.write();
        w.append(") // ").append(Dialect.durationPartMicros(part));
    }

    /** True: {@code ... // n}, parenthesized as an operand of arithmetic. */
    @Override
    public boolean isCompoundDurationTotal() {
        return true;
    }

    /** {@code (CAST(x AS VARCHAR[]))}, NULL for a NULL value, in parentheses as an operand of {@code ||}. */
    @Override
    public void writeJSONArrayInConcat(StringBuilder w, SqlWriter writeArray, boolean isJSONB)
            throws ConversionException {
        w.append('(');
        writeTypedJSONArray(w, writeArray, isJSONB, "VARCHAR");
        w.append(')');
    }

    /** {@code CAST(x AS BIGINT[])}, {@code CAST(x AS DOUBLE[])}. */
    @Override
    public void writeTypedJSONArray(StringBuilder w, SqlWriter writeArray, boolean isJSONB, String elemType)
            throws ConversionException {
        w.append("CAST(");
        writeArray.write();
        w.append(" AS ").append(elemType).append("[])");
    }

    /** {@code (CAST(x AS BIGINT[]))}: in parentheses as an operand of {@code ||}. */
    @Override
    public void writeTypedJSONArrayInConcat(StringBuilder w, SqlWriter writeArray, boolean isJSONB, String elemType)
            throws ConversionException {
        w.append('(');
        writeTypedJSONArray(w, writeArray, isJSONB, elemType);
        w.append(')');
    }

    /** True: a JSON list of numbers is a native array of its type (SPEC.md, "JSON lists"). */
    @Override
    public boolean supportsTypedJSONArrays() {
        return true;
    }
}
