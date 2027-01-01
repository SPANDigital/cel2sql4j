package com.spandigital.cel2sql.dialect.mysql;

import com.spandigital.cel2sql.dialect.Dialect;
import com.spandigital.cel2sql.dialect.JSONPath;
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
 * MySQL dialect implementation.
 * Implements the {@link Dialect} interface for MySQL-specific SQL generation.
 *
 * <p>Ported from the Go {@code dialect/mysql/dialect.go} implementation.</p>
 */
public final class MySqlDialect implements Dialect, IndexAdvisor {

    public MySqlDialect() {
    }

    @Override
    public DialectName name() {
        return DialectName.MYSQL;
    }

    /** No interval value compares by length here (cel2sql-conformance SPEC.md, "Durations outside timestamp arithmetic"). */
    @Override
    public boolean supportsDurationValues() {
        return false;
    }

    // --- Literals ---

    @Override
    public void writeStringLiteral(StringBuilder w, String value) {
        w.append('\'').append(escapeStringLiteral(value)).append('\'');
    }

    /**
     * Escapes a value for use inside a single-quoted MySQL string literal.
     *
     * <p>MySQL treats a backslash inside a quoted string as an escape character
     * unless the {@code NO_BACKSLASH_ESCAPES} SQL mode is enabled, which it is
     * not by default. A value ending in a backslash would otherwise swallow the
     * quote that follows it and let the rest of the value run on as SQL, so
     * backslashes are doubled before the quote itself is escaped.</p>
     */
    static String escapeStringLiteral(String value) {
        return value.replace("\\", "\\\\").replace("'", "''");
    }

    @Override
    public void writeBytesLiteral(StringBuilder w, byte[] value) {
        w.append("X'");
        w.append(HexFormat.of().formatHex(value));
        w.append('\'');
    }

    @Override
    public void writeParamPlaceholder(StringBuilder w, int paramIndex) {
        w.append('?');
    }

    // --- Operators ---

    @Override
    public void writeStringConcat(StringBuilder w, SqlWriter writeLHS, SqlWriter writeRHS) throws ConversionException {
        w.append("CONCAT(");
        writeLHS.write();
        w.append(", ");
        writeRHS.write();
        w.append(')');
    }

    @Override
    public void writeRegexMatch(StringBuilder w, SqlWriter writeTarget, String pattern, boolean caseInsensitive) throws ConversionException {
        if (caseInsensitive) {
            // REGEXP follows the column's collation, which may compare case-sensitively;
            // match type 'i' ignores case whatever the collation.
            w.append("REGEXP_LIKE(");
            writeTarget.write();
            w.append(", ");
            writeStringLiteral(w, pattern);
            w.append(", 'i')");
            return;
        }
        SqlEmitters.writeInfixRegex(w, writeTarget, " REGEXP ", pattern, this::writeStringLiteral);
    }

    @Override
    public void writeRegexMatchExpression(StringBuilder w, SqlWriter writeTarget, SqlWriter writePattern)
            throws ConversionException {
        writeTarget.write();
        w.append(" REGEXP ");
        writePattern.write();
    }

    /** True: {@code JSON_ARRAYAGG} of no rows is NULL. */
    @Override
    public boolean emptyListAggregateIsNull() {
        return true;
    }

    /** {@code ||} is logical OR on MySQL; lists are JSON arrays, joined by {@code JSON_MERGE_PRESERVE}. */
    @Override
    public void writeListConcat(StringBuilder w, SqlWriter writeLHS, SqlWriter writeRHS) throws ConversionException {
        w.append("JSON_MERGE_PRESERVE(");
        writeLHS.write();
        w.append(", ");
        writeRHS.write();
        w.append(')');
    }

    @Override
    public void writeLikeEscape(StringBuilder w) {
        w.append(" ESCAPE '\\\\'");
    }

    /** {@code ||} is logical OR on MySQL: the pattern is {@code CONCAT(<escaped prefix>, '%')}. */
    @Override
    public void writeStartsWithExpression(StringBuilder w, SqlWriter writeTarget, SqlWriter writePrefix)
            throws ConversionException {
        writeTarget.write();
        w.append(" LIKE CONCAT(");
        writeEscapedLikePrefix(w, writePrefix);
        w.append(", ");
        writeStringLiteral(w, "%");
        w.append(')');
        writeLikeEscape(w);
    }

    @Override
    public void writeArrayMembership(StringBuilder w, SqlWriter writeElem, SqlWriter writeArray) throws ConversionException {
        w.append("JSON_OVERLAPS(JSON_ARRAY(");
        writeElem.write();
        w.append("), ");
        writeArray.write();
        w.append(')');
    }

    /**
     * Writes {@code v MEMBER OF(list)}. {@code JSON_ARRAY(NULL)} is {@code [null]}, which
     * overlaps no list of strings, so the {@code JSON_OVERLAPS} form is false for a missing key,
     * where CEL fails, and its {@code NOT} true; {@code MEMBER OF} is NULL for a NULL value.
     */
    @Override
    public void writeJSONValueMembership(StringBuilder w, SqlWriter writeElem, SqlWriter writeArray)
            throws ConversionException {
        writeElem.write();
        w.append(" MEMBER OF(");
        writeArray.write();
        w.append(')');
    }

    /** Writes {@code v MEMBER OF(array)}, as {@link #writeJSONValueMembership}. */
    @Override
    public void writeJSONValueInJSONArray(StringBuilder w, String jsonFunc, SqlWriter writeElem,
                                          SqlWriter writeArray) throws ConversionException {
        writeJSONValueMembership(w, writeElem, writeArray);
    }

    // --- Type Casting ---

    @Override
    public void writeCastToNumeric(StringBuilder w) {
        w.append(" + 0");
    }

    /**
     * {@code double} is {@code DOUBLE} (a cast target from MySQL 8.0.17), not {@code DECIMAL},
     * which is {@code DECIMAL(10, 0)} and rounds: {@code CAST('1.5' AS DECIMAL)} is 2
     * (cel2sql-conformance SPEC.md, "double()").
     */
    @Override
    public void writeTypeName(StringBuilder w, String celTypeName) {
        switch (celTypeName) {
            case "bool" -> w.append("UNSIGNED");
            case "bytes" -> w.append("BINARY");
            case "double" -> w.append("DOUBLE");
            case "int" -> w.append("SIGNED");
            case "string" -> w.append("CHAR");
            case "uint" -> w.append("UNSIGNED");
            default -> w.append(celTypeName.toUpperCase(java.util.Locale.ROOT));
        }
    }

    /** MySQL has no boolean type: TRUE is 1, and {@code CAST(TRUE AS CHAR)} is {@code '1'}. */
    @Override
    public void writeBoolToStringCast(StringBuilder w, SqlWriter writeExpr, SqlWriter writeNotExpr)
            throws ConversionException {
        SqlEmitters.writeBoolNameCase(w, writeExpr, writeNotExpr);
    }

    /** MySQL's {@code LENGTH} counts bytes; {@code CHAR_LENGTH} counts characters. */
    @Override
    public void writeStringLength(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        w.append("CHAR_LENGTH(");
        writeExpr.write();
        w.append(')');
    }

    @Override
    public void writeEpochExtract(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        w.append("UNIX_TIMESTAMP(");
        writeExpr.write();
        w.append(')');
    }

    /**
     * {@code CAST(x AS DATETIME(6))}: the form of a value known only when the query runs, such as
     * a string that is not a literal, keeps up to six digits of a fraction of a second, which
     * {@code DATETIME}, {@code DATETIME(0)}, would round, and compares by value with a whole second
     * (cel2sql-conformance SPEC.md, "Timestamp literals"). MySQL reads the {@code T} and the
     * {@code Z} of an ISO 8601 string, with warning 1292 for the {@code Z}, which strict mode makes
     * an error in {@code UPDATE}, {@code DELETE} and {@code INSERT ... SELECT}.
     */
    @Override
    public void writeTimestampCast(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        SqlEmitters.writeCast(w, writeExpr, "DATETIME(6)");
    }

    /**
     * {@code TIMESTAMP '1970-01-01 00:00:00' + INTERVAL n SECOND}: {@code timestamp(n)} of an int,
     * the UTC {@code DATETIME} whatever the session's {@code time_zone}, and right for a negative
     * {@code n}, where {@code FROM_UNIXTIME(n)} is neither (cel2sql-conformance SPEC.md,
     * "Timestamps from numbers"). {@code n} is the quantity of the {@code INTERVAL}, which MySQL
     * reads whole; a move by a duration follows the form from the left.
     */
    @Override
    public void writeTimestampFromUnixSeconds(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        w.append("TIMESTAMP '1970-01-01 00:00:00' + INTERVAL ");
        writeExpr.write();
        w.append(" SECOND");
    }

    /** {@code DIV}, which truncates; {@code /} gives a {@code DECIMAL} (SPEC.md, "Integer division"). */
    @Override
    public String intDivisionOperator() {
        return "DIV";
    }

    /**
     * {@code CAST(s AS DATETIME(6))} for a literal with a fraction of a second, which
     * {@code DATETIME}, {@code DATETIME(0)}, would round; {@code CAST(s AS DATETIME)} otherwise.
     */
    @Override
    public void writeTimestampLiteralCast(StringBuilder w, String literal, SqlWriter writeExpr)
            throws ConversionException {
        SqlEmitters.writeCast(w, writeExpr,
                SqlEmitters.timestampFractionDigits(literal) == 0 ? "DATETIME" : "DATETIME(6)");
    }

    // --- Arrays ---

    @Override
    public void writeArrayLiteralOpen(StringBuilder w) {
        w.append("JSON_ARRAY(");
    }

    @Override
    public void writeArrayLiteralClose(StringBuilder w) {
        w.append(')');
    }

    @Override
    public void writeArrayLength(StringBuilder w, int dimension, SqlWriter writeExpr) throws ConversionException {
        w.append("COALESCE(JSON_LENGTH(");
        writeExpr.write();
        w.append("), 0)");
    }

    @Override
    public void writeListIndex(StringBuilder w, SqlWriter writeArray, SqlWriter writeIndex) throws ConversionException {
        w.append("JSON_EXTRACT(");
        writeArray.write();
        w.append(", CONCAT('$[', ");
        writeIndex.write();
        w.append(", ']'))");
    }

    @Override
    public void writeListIndexConst(StringBuilder w, SqlWriter writeArray, long index) throws ConversionException {
        w.append("JSON_EXTRACT(");
        writeArray.write();
        w.append(", '$[").append(index).append("]')");
    }

    /**
     * {@code string_list->>'$[0]'} for a column at a literal index ({@code ->>} follows only a
     * column), {@code JSON_UNQUOTE(JSON_EXTRACT(l, p))} for any other list or index.
     */
    @Override
    public void writeTextListIndex(StringBuilder w, SqlWriter writeArray, SqlWriter writeIndex, long index,
                                   boolean column) throws ConversionException {
        if (writeIndex == null && column) {
            writeArray.write();
            w.append("->>'$[").append(index).append("]'");
            return;
        }
        w.append("JSON_UNQUOTE(");
        if (writeIndex == null) {
            writeListIndexConst(w, writeArray, index);
        } else {
            writeListIndex(w, writeArray, writeIndex);
        }
        w.append(')');
    }

    @Override
    public void writeEmptyTypedArray(StringBuilder w, String typeName) {
        w.append("JSON_ARRAY()");
    }

    // --- JSON ---

    @Override
    public void writeJSONFieldAccess(StringBuilder w, SqlWriter writeBase, String fieldName, boolean isFinal) throws ConversionException {
        validateJSONKey(fieldName); // a step of a $ path has room only for a plain name
        writeBase.write();
        String escapedField = escapeJSONFieldName(fieldName);
        if (isFinal) {
            w.append("->>'$.").append(escapedField).append('\'');
        } else {
            w.append("->'$.").append(escapedField).append('\'');
        }
    }

    /**
     * MySQL allows {@code ->} and {@code ->>} only directly after a column, so a nested access
     * is one path: {@code col->>'$.a.b'}.
     */
    @Override
    public void writeJSONPathAccess(StringBuilder w, SqlWriter writeBase, List<String> path, boolean isFinal)
            throws ConversionException {
        if (path.isEmpty()) {
            throw new IllegalArgumentException("a JSON path needs at least one key");
        }
        writeArrayGuarded(w, writeBase, path, () -> writeRawPathAccess(w, writeBase, path, isFinal));
    }

    private void writeRawPathAccess(StringBuilder w, SqlWriter writeBase, List<String> path, boolean isFinal)
            throws ConversionException {
        if (Dialect.hasComputedJSONListIndex(path)) {
            // A computed index makes the path an expression, which ->> does not take:
            // JSON_UNQUOTE(JSON_EXTRACT(x, CONCAT('$.rows[', K, '].a'))) (cel2sql-conformance
            // SPEC.md, "Computed list indexes", "An index into a JSON list").
            w.append(isFinal ? "JSON_UNQUOTE(JSON_EXTRACT(" : "JSON_EXTRACT(");
            writeBase.write();
            w.append(", ");
            SqlEmitters.writeJsonPathString(w, path, MySqlDialect::escapeJSONFieldName, SqlEmitters.PathConcat.CONCAT);
            w.append(isFinal ? "))" : ")");
            return;
        }
        writeBase.write();
        w.append(isFinal ? "->>'$" : "->'$");
        writePathText(w, path);
        w.append('\'');
    }

    private static void writePathText(StringBuilder w, List<String> path) throws ConversionException {
        for (int i = 0; i < path.size(); i++) {
            w.append(Dialect.jsonPathStep(path, i, escapeJSONFieldName(path.get(i))));
        }
    }

    /**
     * Writes {@code JSON_TYPE(x->'$.rows') = 'ARRAY'}, joined by {@code AND}, for each list that
     * a list index of {@code path} reads with more steps after it, and answers whether there was
     * one. MySQL reads {@code [0]} of a value that is not an array as the value itself, where CEL
     * fails (cel2sql-conformance SPEC.md, "JSON key chains", "A chain after a list index").
     */
    private boolean writeArrayTests(StringBuilder w, SqlWriter writeBase, List<String> path)
            throws ConversionException {
        boolean any = false;
        for (int i = 0; i < path.size(); i++) {
            if (!Dialect.isJSONListIndexStep(path, i)) {
                continue;
            }
            if (any) {
                w.append(" AND ");
            }
            w.append("JSON_TYPE(");
            if (i == 0) {
                writeBase.write();
            } else {
                writeRawPathAccess(w, writeBase, path.subList(0, i), false);
            }
            w.append(") = 'ARRAY'");
            any = true;
        }
        return any;
    }

    /**
     * Whether {@code path} has a list index. From v0.34.0 a list index that is the last step is
     * tested too: {@code doc->>'$.labels[0]'} was {@code x} where {@code labels} is the string
     * {@code x} (cel2sql-conformance SPEC.md, "JSON key chains", "An index reads only a list").
     */
    private static boolean needsArrayTest(List<String> path) {
        return Dialect.hasJSONListIndexStep(path);
    }

    /**
     * Writes {@code read} as it is, or as {@code CASE WHEN <array tests> THEN <read> END} where
     * {@code path} reads through a list index ({@link #writeArrayTests}).
     */
    private void writeArrayGuarded(StringBuilder w, SqlWriter writeBase, List<String> path, SqlWriter read)
            throws ConversionException {
        if (!needsArrayTest(path)) {
            read.write();
            return;
        }
        w.append("CASE WHEN ");
        writeArrayTests(w, writeBase, path);
        w.append(" THEN ");
        read.write();
        w.append(" END");
    }

    @Override
    public void writeJSONExistence(StringBuilder w, boolean isJSONB, String fieldName, SqlWriter writeBase) throws ConversionException {
        validateJSONKey(fieldName); // a step of a $ path has room only for a plain name
        String escapedField = escapeJSONFieldName(fieldName);
        w.append("JSON_CONTAINS_PATH(");
        writeBase.write();
        w.append(", 'one', '$.").append(escapedField).append("')");
    }

    @Override
    public void writeJSONArrayElements(StringBuilder w, boolean isJSONB, boolean asText, SqlWriter writeExpr) throws ConversionException {
        // A TEXT column is NULL for an element that is an object; a JSON column keeps it.
        w.append("JSON_TABLE(");
        writeExpr.write();
        w.append(asText ? ", '$[*]' COLUMNS(value TEXT PATH '$'))" : ", '$[*]' COLUMNS(value JSON PATH '$'))");
    }

    @Override
    public void writeJSONArrayLength(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        // The length of an empty JSON array is 0; a missing list stays NULL.
        w.append("JSON_LENGTH(");
        writeExpr.write();
        w.append(')');
    }

    /**
     * {@code CASE JSON_TYPE(X) WHEN 'ARRAY' THEN JSON_OVERLAPS(JSON_ARRAY('q'), X) WHEN 'OBJECT' THEN
     * 'q' MEMBER OF(JSON_KEYS(X)) END}: {@code JSON_KEYS} gives the keys as they are.
     */
    @Override
    public void writeDynJSONMembership(StringBuilder w, SqlWriter writeElem, SqlWriter writeRoot, List<String> path,
                                       boolean coalesce, boolean objectOnly) throws ConversionException {
        writeDynJSONMembership(w, writeElem, true, writeRoot, path, coalesce, objectOnly);
    }

    /**
     * As {@link #writeDynJSONMembership(StringBuilder, SqlWriter, SqlWriter, List, boolean, boolean)};
     * a value sought that is not a literal may be NULL, read from JSON where it is missing, and
     * {@code JSON_ARRAY(NULL)} is {@code [null]}, not NULL: the test is NULL for it, as CEL fails
     * ({@link #writeJSONOverlapsMembership}).
     */
    @Override
    public void writeDynJSONMembership(StringBuilder w, SqlWriter writeElem, boolean elemIsLiteral,
                                       SqlWriter writeRoot, List<String> path, boolean coalesce,
                                       boolean objectOnly) throws ConversionException {
        SqlWriter x = () -> writeJSONValueAt(w, writeRoot, path);
        Dialect.writeJSONTypeMembershipCase(w, () -> {
            w.append("JSON_TYPE(");
            x.write();
            w.append(')');
        }, "ARRAY", "OBJECT", () -> writeJSONOverlapsMembership(w, writeElem, elemIsLiteral, x), () -> {
            // NULL MEMBER OF(...) is NULL; a NULL column sought is FALSE (X is an object here).
            if (!elemIsLiteral) {
                w.append("COALESCE(");
            }
            writeElem.write();
            w.append(" MEMBER OF(JSON_KEYS(");
            x.write();
            w.append("))");
            if (!elemIsLiteral) {
                w.append(", FALSE)");
            }
        }, false, objectOnly);
    }

    /** {@code JSON_TYPE(NULL) = 'NULL'}. */
    @Override
    public void writeJSONNullTestOf(StringBuilder w, SqlWriter writeJSON, boolean isJSONB)
            throws ConversionException {
        w.append("JSON_TYPE(");
        writeJSON.write();
        w.append(") = 'NULL'");
    }

    /** {@code SIGNED}. */
    @Override
    public String computedIndexIntType() {
        return "SIGNED";
    }

    /** {@code JSON_TYPE(tree->'$.n') IN ('INTEGER', 'UNSIGNED INTEGER', 'DOUBLE', 'DECIMAL')}. */
    @Override
    public void writeJSONIndexNumberTest(StringBuilder w, SqlWriter writeBase, List<String> path)
            throws ConversionException {
        w.append("JSON_TYPE(");
        writeJSONPathAccess(w, writeBase, path, false);
        w.append(") IN ('INTEGER', 'UNSIGNED INTEGER', 'DOUBLE', 'DECIMAL')");
    }

    /** {@code JSON_TYPE(x->'$.k') = 'NULL'}. */
    @Override
    public void writeJSONNullTest(StringBuilder w, SqlWriter writeBase, List<String> path, boolean isJSONB)
            throws ConversionException {
        w.append("JSON_TYPE(");
        writeJSONPathAccess(w, writeBase, path, false);
        w.append(") = 'NULL'");
    }

    /** {@code NOT (x <=> v)}: {@code <=>} is the null-safe equality (SPEC.md, "NULL columns"). */
    @Override
    public void writeNullSafeNotEquals(StringBuilder w, SqlWriter writeLHS, SqlWriter writeRHS)
            throws ConversionException {
        w.append("NOT (");
        writeLHS.write();
        w.append(" <=> ");
        writeRHS.write();
        w.append(')');
    }

    /** {@code x <=> v}. */
    @Override
    public void writeNullSafeEquals(StringBuilder w, SqlWriter writeLHS, SqlWriter writeRHS)
            throws ConversionException {
        writeLHS.write();
        w.append(" <=> ");
        writeRHS.write();
    }

    /** {@code JSON_OVERLAPS(JSON_ARRAY(x), ...)} is false for a NULL {@code x}: {@code [null]} overlaps no list of values. */
    @Override
    public boolean literalListMembershipIsNullSafe() {
        return true;
    }

    /** {@code JSON_LENGTH(x)}: a list column is JSON text, and the length of NULL is NULL. */
    @Override
    public void writeListColumnLength(StringBuilder w, SqlWriter writeList) throws ConversionException {
        w.append("JSON_LENGTH(");
        writeList.write();
        w.append(')');
    }

    /** {@code JSON_OVERLAPS} and {@code MEMBER OF} are NULL for a NULL list or value. */
    @Override
    public boolean jsonArrayMembershipIsNullSafe() {
        return true;
    }

    /**
     * 8.0 and 8.4 make a semijoin of {@code TRUE IN (SELECT ... FROM JSON_TABLE(outer.col ...))}
     * that loses the correlation, as they do of {@code EXISTS}.
     */
    @Override
    public boolean anyOfSubqueryNeedsTruthTest() {
        return true;
    }

    /** {@code JSON_TYPE(x->'$.a') = 'OBJECT'}, {@code JSON_TYPE(x)} for no steps. */
    @Override
    public void writeJSONObjectTest(StringBuilder w, SqlWriter writeBase, List<String> parentPath, boolean isJSONB)
            throws ConversionException {
        w.append("JSON_TYPE(");
        if (parentPath.isEmpty()) {
            writeBase.write();
        } else {
            writeRawPathAccess(w, writeBase, parentPath, false);
        }
        w.append(") = 'OBJECT'");
    }

    /**
     * The guard of {@code has()} away from the top: the tests that each list a list index reads
     * is an array join the test of the parent, {@code CASE WHEN JSON_TYPE(tree->'$.rows') = 'ARRAY'
     * AND JSON_TYPE(tree->'$.rows[0].a') = 'OBJECT' THEN JSON_CONTAINS_PATH(...) END}.
     */
    @Override
    public void writeGuardedJSONPresence(StringBuilder w, boolean isJSONB, List<String> path, SqlWriter writeRoot)
            throws ConversionException {
        w.append("CASE WHEN ");
        if (writeArrayTests(w, writeRoot, path)) {
            w.append(" AND ");
        }
        writeJSONObjectTest(w, writeRoot, path.subList(0, path.size() - 1), isJSONB);
        w.append(" THEN ");
        writeRawExtractPath(w, path, writeRoot);
        w.append(" END");
    }

    @Override
    public void writeJSONExtractPath(StringBuilder w, List<String> pathSegments, SqlWriter writeRoot) throws ConversionException {
        writeArrayGuarded(w, writeRoot, pathSegments, () -> writeRawExtractPath(w, pathSegments, writeRoot));
    }

    private void writeRawExtractPath(StringBuilder w, List<String> pathSegments, SqlWriter writeRoot)
            throws ConversionException {
        w.append("JSON_CONTAINS_PATH(");
        writeRoot.write();
        w.append(", 'one', ");
        SqlEmitters.writeJsonPathString(w, pathSegments, MySqlDialect::escapeJSONFieldName,
                SqlEmitters.PathConcat.CONCAT);
        w.append(')');
    }

    @Override
    public void writeJSONArrayMembership(StringBuilder w, String jsonFunc, SqlWriter writeElem, SqlWriter writeArray) throws ConversionException {
        w.append("JSON_OVERLAPS(JSON_ARRAY(");
        writeElem.write();
        w.append("), ");
        writeArray.write();
        w.append(')');
    }

    @Override
    public void writeNestedJSONArrayMembership(StringBuilder w, SqlWriter writeElem, SqlWriter writeArray) throws ConversionException {
        w.append("JSON_OVERLAPS(JSON_ARRAY(");
        writeElem.write();
        w.append("), ");
        writeArray.write();
        w.append(')');
    }

    @Override
    public void writeJSONArrayMembership(StringBuilder w, String jsonFunc, SqlWriter writeElem,
                                         boolean elemIsLiteral, SqlWriter writeArray) throws ConversionException {
        writeJSONOverlapsMembership(w, writeElem, elemIsLiteral, writeArray);
    }

    @Override
    public void writeNestedJSONArrayMembership(StringBuilder w, SqlWriter writeElem, boolean elemIsLiteral,
                                               SqlWriter writeArray) throws ConversionException {
        writeJSONOverlapsMembership(w, writeElem, elemIsLiteral, writeArray);
    }

    /**
     * {@code JSON_OVERLAPS(JSON_ARRAY('q'), X)} for a literal; for any other value sought,
     * {@code COALESCE(e MEMBER OF(X), CASE WHEN X IS NOT NULL THEN FALSE END)}:
     * {@code JSON_ARRAY(NULL)} is {@code [null]} and would find a JSON null, where a NULL column
     * sought is FALSE; a missing list stays NULL (a value read from JSON, NULL where it is missing,
     * is guarded by the converter).
     */
    private static void writeJSONOverlapsMembership(StringBuilder w, SqlWriter writeElem, boolean elemIsLiteral,
                                                    SqlWriter writeArray) throws ConversionException {
        if (elemIsLiteral) {
            w.append("JSON_OVERLAPS(JSON_ARRAY(");
            writeElem.write();
            w.append("), ");
            writeArray.write();
            w.append(')');
            return;
        }
        w.append("COALESCE(");
        writeElem.write();
        w.append(" MEMBER OF(");
        writeArray.write();
        w.append("), CASE WHEN ");
        writeArray.write();
        w.append(" IS NOT NULL THEN FALSE END)");
    }

    // --- Timestamps ---

    /**
     * {@code INTERVAL n UNIT}. MySQL has no {@code MILLISECOND} unit ({@code INTERVAL 100
     * MILLISECOND} is a syntax error on 8.0 and 8.4), so a duration in milliseconds is written in
     * microseconds, {@code INTERVAL 100000 MICROSECOND} (cel2sql-conformance SPEC.md, "Durations").
     */
    @Override
    public void writeDuration(StringBuilder w, long value, String unit) {
        if ("MILLISECOND".equals(unit)) {
            w.append("INTERVAL ").append(value * 1000).append(" MICROSECOND");
            return;
        }
        w.append("INTERVAL ").append(value).append(' ').append(unit);
    }

    @Override
    public void writeInterval(StringBuilder w, SqlWriter writeValue, String unit) throws ConversionException {
        w.append("INTERVAL ");
        writeValue.write();
        w.append(' ').append(unit);
    }

    /** {@code DAYOFWEEK(x) - 1} and {@code EXTRACT(MICROSECOND FROM x) DIV 1000} have an operator at their top level. */
    @Override
    public boolean isCompoundExtract(String part) {
        return "DOW".equals(part) || "MILLISECOND".equals(part);
    }

    @Override
    public void writeExtract(StringBuilder w, String part, SqlWriter writeExpr, SqlWriter writeTZ) throws ConversionException {
        // MySQL has no AT TIME ZONE. With a zone, the timestamp is converted first and the
        // field is read from the result.
        SqlWriter writeLocal = writeTZ == null ? writeExpr : () -> writeConvertTZ(w, writeExpr, writeTZ);
        switch (part) {
            // DAYOFWEEK is 1 for Sunday; CEL has 0 for Sunday.
            case "DOW" -> {
                w.append("DAYOFWEEK(");
                writeLocal.write();
                w.append(") - 1");
            }
            // EXTRACT has no day-of-year field on MySQL.
            case "DOY" -> {
                w.append("DAYOFYEAR(");
                writeLocal.write();
                w.append(')');
            }
            // EXTRACT has no millisecond field on MySQL; MICROSECOND is the fraction of the second.
            case "MILLISECOND" -> {
                SqlEmitters.writeStandardExtract(w, "MICROSECOND", writeLocal, null);
                w.append(" DIV 1000");
            }
            default -> SqlEmitters.writeStandardExtract(w, part, writeLocal, null);
        }
    }

    /**
     * Writes {@code CONVERT_TZ(expr, '+00:00', tz)}: the timestamp, taken as UTC, in the zone
     * {@code tz}. A named zone needs the server's time zone tables; without them CONVERT_TZ
     * returns NULL.
     */
    private static void writeConvertTZ(StringBuilder w, SqlWriter writeExpr, SqlWriter writeTZ) throws ConversionException {
        w.append("CONVERT_TZ(");
        writeExpr.write();
        w.append(", '+00:00', ");
        writeTZ.write();
        w.append(')');
    }

    @Override
    public void writeTimestampArithmetic(StringBuilder w, String op, SqlWriter writeTS, SqlWriter writeDur) throws ConversionException {
        writeTS.write();
        w.append(' ').append(op).append(' ');
        writeShift(w, writeDur);
    }

    /** {@code x + INTERVAL 1 HOUR}, the shift checked by {@link #writeShift}. */
    @Override
    public void writeTimestampIntervalArithmetic(StringBuilder w, String op, SqlWriter writeTS,
                                                 SqlWriter writeInterval) throws ConversionException {
        writeTimestampArithmetic(w, op, writeTS, writeInterval);
    }

    /** {@code birthday + INTERVAL 1 DAY}, the shift checked by {@link #writeShift}. */
    @Override
    public void writeDateIntervalArithmetic(StringBuilder w, String op, String sqlType, SqlWriter writeValue,
                                            SqlWriter writeInterval) throws ConversionException {
        writeTimestampArithmetic(w, op, writeValue, writeInterval);
    }

    /**
     * Writes the duration or interval a value is moved by, which must be an {@code INTERVAL n
     * UNIT} literal form: MySQL has no interval value, so {@code INTERVAL} is part of the
     * {@code +} and {@code -} syntax and cannot be a branch of a {@code CASE}
     * ({@code x + (CASE c WHEN TRUE THEN INTERVAL 1 HOUR ... END)} is a syntax error on 8.0 and
     * 8.4), and a duration column would be added as a number. Anything else is refused.
     */
    private static void writeShift(StringBuilder w, SqlWriter writeShift) throws ConversionException {
        int start = w.length();
        writeShift.write();
        if (!w.substring(start).startsWith("INTERVAL ")) {
            throw ConversionException.of("Unsupported dialect feature",
                    "moving a value by a duration or an interval that is not a literal duration() or an interval() "
                            + "is not supported in MySQL, which has no interval value");
        }
    }

    // --- String Functions ---

    @Override
    public void writeContains(StringBuilder w, SqlWriter writeHaystack, SqlWriter writeNeedle) throws ConversionException {
        w.append("LOCATE(");
        writeNeedle.write();
        w.append(", ");
        writeHaystack.write();
        w.append(") > 0");
    }

    /**
     * MySQL has no function that splits a string into an array. {@code JSON_ARRAY(str)} ignores
     * the delimiter, and building JSON text by replacing the delimiter breaks when it occurs
     * inside an escape that {@code JSON_QUOTE} writes, so split() is refused.
     */
    @Override
    public void writeSplit(StringBuilder w, SqlWriter writeStr, SqlWriter writeDelim) throws ConversionException {
        throw ConversionException.of("Unsupported operation", "string split is not supported in MySQL");
    }

    @Override
    public void writeSplitWithLimit(StringBuilder w, SqlWriter writeStr, SqlWriter writeDelim, long limit) throws ConversionException {
        throw ConversionException.of("Unsupported operation", "string split is not supported in MySQL");
    }

    /**
     * MySQL has no function that joins the elements of a JSON array, so join() is refused
     * (cel2sql-conformance SPEC.md, "Joining a list"): {@code JSON_UNQUOTE(l)} is the JSON text of
     * the list whatever the delimiter, and {@code GROUP_CONCAT} over {@code JSON_TABLE} truncates
     * at {@code group_concat_max_len} and is NULL for an empty list, whose join is the empty
     * string.
     */
    @Override
    public void writeJoin(StringBuilder w, SqlWriter writeArray, SqlWriter writeDelim) throws ConversionException {
        throw ConversionException.of("Unsupported operation", "array join is not supported in MySQL");
    }

    @Override
    public void writeFormat(StringBuilder w, String formatSpec, java.util.List<SqlWriter> writeArgs) throws ConversionException {
        // MySQL has no printf-style FORMAT(); FORMAT(N, decimals) formats numbers only.
        // Rather than emit incorrect SQL, fail explicitly so callers know to handle
        // the formatting in application code or pick a different dialect.
        throw ConversionException.of(
                "Unsupported operation",
                "format() is not supported in MySQL: MySQL has no printf-style FORMAT function");
    }

    // --- Comprehensions ---

    @Override
    public void writeUnnest(StringBuilder w, SqlWriter writeSource) throws ConversionException {
        w.append("JSON_TABLE(");
        writeSource.write();
        w.append(", '$[*]' COLUMNS(value TEXT PATH '$'))");
    }

    /** The source is {@code JSON_TABLE(...) AS x}, a row whose {@code value} column is the element. */
    @Override
    public void writeComprehensionElement(StringBuilder w, String iterVar) {
        w.append(iterVar).append(".value");
    }

    /**
     * True: JSON_TABLE cannot take a subquery that refers to a column of the outer query, so a
     * map() or filter() that is the range of another comprehension is a derived table.
     */
    @Override
    public boolean writesComprehensionRangeAsDerivedTable() {
        return true;
    }

    /** True: {@code JSON_TABLE(doc->>'$.labels', ...)}, the form the conformance suite expects. */
    @Override
    public boolean readsJSONArrayComprehensionRangeAsText() {
        return true;
    }

    @Override
    public void writeComprehensionExists(StringBuilder w, SqlWriter writeBody) throws ConversionException {
        // Not EXISTS: the MySQL 8.x optimizer turns a correlated EXISTS into a
        // semijoin and loses the correlation to JSON_TABLE, silently matching
        // nothing (works from 9.x). COUNT comparisons are never transformed.
        w.append("(SELECT COUNT(*) FROM ");
        writeBody.write();
        w.append(") > 0");
    }

    @Override
    public void writeComprehensionNotExists(StringBuilder w, SqlWriter writeBody) throws ConversionException {
        w.append("(SELECT COUNT(*) FROM ");
        writeBody.write();
        w.append(") = 0");
    }

    @Override
    public void writeArraySubqueryOpen(StringBuilder w) {
        w.append("(SELECT JSON_ARRAYAGG(");
    }

    @Override
    public void writeArraySubqueryExprClose(StringBuilder w) {
        w.append(')');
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

    /** {@inheritDoc} the documented limit for an alias. */
    @Override
    public int maxGeneratedNameLength() {
        return 256;
    }

    @Override
    public int maxIdentifierLength() {
        return MySqlValidation.MAX_IDENTIFIER_LENGTH;
    }

    @Override
    public void validateFieldName(String name) throws ConversionException {
        MySqlValidation.validateFieldName(name);
    }

    /** {@inheritDoc} MySQL's limit for an alias, 256, not the 64 of a column name. */
    @Override
    public void validateLoopVariableName(String name) throws ConversionException {
        MySqlValidation.validateFieldName(name, maxGeneratedNameLength());
    }

    @Override
    public Set<String> reservedKeywords() {
        return MySqlValidation.getReservedKeywords();
    }

    // --- Regex ---

    @Override
    public RegexResult convertRegex(String re2Pattern) throws ConversionException {
        return MySqlRegex.convertRE2ToMySQL(re2Pattern);
    }

    @Override
    public boolean supportsRegex() {
        return true;
    }

    // --- Capabilities ---

    @Override
    public boolean supportsNativeArrays() {
        return false;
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
            case COMPARISON -> new IndexRecommendation(col, "BTREE",
                    String.format("CREATE INDEX idx_%s ON %s (%s);", safeName, table, col),
                    String.format("Comparison operations on '%s' benefit from a B-tree index for efficient range queries and equality checks", col));
            case JSON_ACCESS -> new IndexRecommendation(col, "BTREE",
                    String.format("CREATE INDEX idx_%s_json ON %s ((CAST(%s->>'$.key' AS CHAR(255))));", safeName, table, col),
                    String.format("JSON field access on '%s' benefits from a functional B-tree index", col));
            case REGEX_MATCH -> new IndexRecommendation(col, "FULLTEXT",
                    String.format("CREATE FULLTEXT INDEX idx_%s_ft ON %s (%s);", safeName, table, col),
                    String.format("Regex matching on '%s' may benefit from a FULLTEXT index for pattern matching", col));
            case ARRAY_MEMBERSHIP, ARRAY_COMPREHENSION -> null;
            case JSON_ARRAY_COMPREHENSION -> new IndexRecommendation(col, "BTREE",
                    String.format("CREATE INDEX idx_%s_json ON %s ((CAST(%s->>'$.key' AS CHAR(255))));", safeName, table, col),
                    String.format("JSON array comprehension on '%s' may benefit from a functional B-tree index", col));
        };
    }

    @Override
    public List<PatternType> supportedPatterns() {
        return List.of(PatternType.COMPARISON, PatternType.JSON_ACCESS, PatternType.REGEX_MATCH, PatternType.JSON_ARRAY_COMPREHENSION);
    }

    // --- Internal helpers ---

    private static String escapeJSONFieldName(String fieldName) {
        return escapeStringLiteral(fieldName);
    }

    private static String sanitizeIndexName(String column) {
        String sanitized = column.replace(".", "_").replace(" ", "_").replace("-", "_");
        return sanitized.length() > 50 ? sanitized.substring(0, 50) : sanitized;
    }

    // --- SQL date and time types ---

    /**
     * {@code CAST(s AS DATETIME)} and {@code TIMESTAMP(date, time)}; the time zone conversions
     * through {@code CONVERT_TZ}, which needs the server's time zone tables for a named zone (as
     * a timestamp accessor with a zone does): {@code timestamp(dt, tz)} is
     * {@code CONVERT_TZ(dt, tz, '+00:00')}, the UTC datetime a timestamp is stored as, and
     * {@code current_datetime(tz)} is {@code CONVERT_TZ(UTC_TIMESTAMP(), '+00:00', tz)}.
     */
    @Override
    public void writeSqlTypeFunction(StringBuilder w, String function, List<SqlWriter> args)
            throws ConversionException {
        switch (function) {
            case "datetime" -> {
                if (args.size() == 2) {
                    SqlEmitters.writeCall(w, "TIMESTAMP", args);
                } else {
                    SqlEmitters.writeCast(w, args.get(0), "DATETIME");
                }
            }
            case "current_datetime" -> {
                w.append("CONVERT_TZ(UTC_TIMESTAMP(), '+00:00', ");
                args.get(0).write();
                w.append(')');
            }
            case "timestamp" -> {
                w.append("CONVERT_TZ(");
                args.get(0).write();
                w.append(", ");
                args.get(1).write();
                w.append(", '+00:00')");
            }
            default -> Dialect.super.writeSqlTypeFunction(w, function, args);
        }
    }

    /** {@code CAST(x->>'$.k' AS UNSIGNED)}. */
    @Override
    public void writeJSONUint(StringBuilder w, SqlWriter writeValue) throws ConversionException {
        w.append("CAST(");
        writeValue.write();
        w.append(" AS UNSIGNED)");
    }

    /** False: {@code JSON_OVERLAPS} of a NULL list is NULL. */
    @Override
    public boolean jsonColumnMembershipNeedsGuard() {
        return false;
    }

    /** True: {@code JSON_ARRAYAGG} of no rows is NULL for an empty list as for a NULL one. */
    @Override
    public boolean guardsConcatenationAggregates() {
        return true;
    }

    /** True: {@code JSON_MERGE_PRESERVE(a, b)}. */
    @Override
    public boolean listConcatIsFunction() {
        return true;
    }

    /** False: the JSON array is kept, whatever its elements. */
    @Override
    public boolean jsonArrayInConcatIsText() {
        return false;
    }

    /** The JSON array itself: MySQL's lists are JSON arrays already. */
    @Override
    public void writeJSONArrayInConcat(StringBuilder w, SqlWriter writeArray, boolean isJSONB)
            throws ConversionException {
        writeArray.write();
    }
}
