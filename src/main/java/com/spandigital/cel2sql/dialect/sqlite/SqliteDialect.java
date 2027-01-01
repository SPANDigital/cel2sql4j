package com.spandigital.cel2sql.dialect.sqlite;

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
 * SQLite dialect implementation.
 * Implements the {@link Dialect} interface for SQLite-specific SQL generation.
 *
 * <p>Ported from the Go {@code dialect/sqlite/dialect.go} implementation.</p>
 */
public final class SqliteDialect implements Dialect, IndexAdvisor {

    public SqliteDialect() {
    }

    @Override
    public DialectName name() {
        return DialectName.SQLITE;
    }

    /** No interval value compares by length here (cel2sql-conformance SPEC.md, "Durations outside timestamp arithmetic"). */
    @Override
    public boolean supportsDurationValues() {
        return false;
    }

    // --- Literals ---

    @Override
    public void writeStringLiteral(StringBuilder w, String value) {
        String escaped = value.replace("'", "''");
        w.append('\'').append(escaped).append('\'');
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
        writeLHS.write();
        w.append(" || ");
        writeRHS.write();
    }

    @Override
    public void writeRegexMatch(StringBuilder w, SqlWriter writeTarget, String pattern, boolean caseInsensitive) throws ConversionException {
        throw ConversionException.of("Unsupported operation", "regex matching is not supported in SQLite");
    }

    @Override
    public void writeLikeEscape(StringBuilder w) {
        w.append(" ESCAPE '\\'");
    }

    /**
     * Refused: a list is JSON text on SQLite, and SQLite has no function that joins two JSON
     * arrays; {@code ||} joins their text, {@code [1][2,3]}, which is not JSON.
     */
    @Override
    public void writeListConcat(StringBuilder w, SqlWriter writeLHS, SqlWriter writeRHS) throws ConversionException {
        throw ConversionException.of("Unsupported operation", "list concatenation is not supported in SQLite");
    }

    /** SQLite has no {@code POSITION}: {@code INSTR(haystack, needle)}. */
    @Override
    public void writeStringPosition(StringBuilder w, SqlWriter writeNeedle, SqlWriter writeHaystack)
            throws ConversionException {
        w.append("INSTR(");
        writeHaystack.write();
        w.append(", ");
        writeNeedle.write();
        w.append(')');
    }

    /** Refused: SQLite has no function that reverses a string. */
    @Override
    public void writeReverse(StringBuilder w, SqlWriter writeStr) throws ConversionException {
        throw ConversionException.of("Unsupported operation", "string reverse is not supported in SQLite");
    }

    @Override
    public void writeArrayMembership(StringBuilder w, SqlWriter writeElem, SqlWriter writeArray) throws ConversionException {
        writeElem.write();
        w.append(" IN (SELECT value FROM json_each(");
        writeArray.write();
        w.append("))");
    }

    // --- Type Casting ---

    @Override
    public void writeCastToNumeric(StringBuilder w) {
        w.append(" + 0");
    }

    @Override
    public void writeTypeName(StringBuilder w, String celTypeName) {
        switch (celTypeName) {
            case "bool" -> w.append("INTEGER");
            case "bytes" -> w.append("BLOB");
            case "double" -> w.append("REAL");
            case "int" -> w.append("INTEGER");
            case "string" -> w.append("TEXT");
            case "uint" -> w.append("INTEGER");
            default -> w.append(celTypeName.toUpperCase(java.util.Locale.ROOT));
        }
    }

    /** SQLite has no boolean type: TRUE is 1, and {@code CAST(TRUE AS TEXT)} is {@code '1'}. */
    @Override
    public void writeBoolToStringCast(StringBuilder w, SqlWriter writeExpr, SqlWriter writeNotExpr)
            throws ConversionException {
        SqlEmitters.writeBoolNameCase(w, writeExpr, writeNotExpr);
    }

    @Override
    public void writeEpochExtract(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        w.append("CAST(strftime('%s', ");
        writeExpr.write();
        w.append(") AS INTEGER)");
    }

    @Override
    public void writeTimestampCast(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        w.append("datetime(");
        writeExpr.write();
        w.append(')');
    }

    /**
     * {@code datetime(n, 'unixepoch')}: {@code timestamp(n)} of an int. {@code datetime(n)} reads
     * {@code n} as a Julian day number (cel2sql-conformance SPEC.md, "Timestamps from numbers").
     */
    @Override
    public void writeTimestampFromUnixSeconds(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        w.append("datetime(");
        writeExpr.write();
        w.append(", 'unixepoch')");
    }

    /**
     * {@code datetime(s)} for a literal of whole seconds, whose text then equals a stored whole
     * second; {@code strftime('%Y-%m-%d %H:%M:%f', s)} for a fraction of one to three digits,
     * which {@code datetime()} would drop. {@code %f} keeps milliseconds only, so a finer fraction
     * would compare as another instant and is refused.
     */
    @Override
    public void writeTimestampLiteralCast(StringBuilder w, String literal, SqlWriter writeExpr)
            throws ConversionException {
        int digits = SqlEmitters.timestampFractionDigits(literal);
        if (digits == 0) {
            writeTimestampCast(w, writeExpr);
        } else if (digits <= 3) {
            w.append(FRACTIONAL_TIMESTAMP_OPEN);
            writeExpr.write();
            w.append(')');
        } else {
            throw ConversionException.of("Unsupported dialect feature",
                    "a timestamp literal with a fraction of a second finer than a millisecond is not supported in SQLite");
        }
    }

    /**
     * {@code %}: SQLite's {@code MOD()} is a {@code REAL}, which reads its operands as doubles,
     * so {@code MOD(9007199254741025, 4)} is 0.0; {@code %} takes two {@code INTEGER}s and has the
     * sign of the dividend (cel2sql-conformance SPEC.md, "Integer division").
     */
    @Override
    public String moduloOperator() {
        return "%";
    }

    /** True: SQLite compares two timestamps by their {@code julianday()}. */
    @Override
    public boolean comparesTimestampsByValue() {
        return true;
    }

    /**
     * Writes one side of a comparison of two timestamps as its {@code julianday()}:
     * {@code julianday(x)} for a column or another timestamp expression, {@code julianday(s)}
     * for a literal {@code timestamp(s)}, written as it is, and {@code julianday(x, m1, m2, ...)}
     * for {@code x} moved by durations whose modifiers are {@code m1, m2, ...}. SQLite holds a
     * timestamp as text, which compares as time only when both sides have as many digits in
     * their fraction, and {@code julianday()} reads either to the millisecond
     * (cel2sql-conformance SPEC.md, "Timestamp comparisons on SQLite"). A literal with a
     * fraction finer than a millisecond fails, as in {@link #writeTimestampLiteralCast}.
     */
    @Override
    public void writeTimestampComparisonOperand(StringBuilder w, TimestampOperand operand)
            throws ConversionException {
        if (operand.literal() != null && SqlEmitters.timestampFractionDigits(operand.literal()) > 3) {
            throw ConversionException.of("Unsupported dialect feature",
                    "a timestamp literal with a fraction of a second finer than a millisecond is not supported in SQLite");
        }
        w.append("julianday(");
        operand.write().write();
        if (operand.unixSeconds()) {
            // julianday(n) reads n as a Julian day number (SPEC.md, "Timestamps from numbers").
            w.append(", 'unixepoch'");
        }
        for (TimestampMove move : operand.moves()) {
            w.append(", ");
            int moveStart = w.length();
            move.write().write();
            if ("-".equals(move.op())) {
                negateModifier(w, moveStart);
            }
        }
        w.append(')');
    }

    /**
     * Opens the form of a timestamp with a fraction of a second: a timestamp literal with one
     * ({@link #writeTimestampLiteralCast}), and arithmetic on a timestamp
     * ({@link #writeTimestampArithmetic}).
     */
    private static final String FRACTIONAL_TIMESTAMP_OPEN = "strftime('%Y-%m-%d %H:%M:%f', ";

    // --- Arrays ---

    @Override
    public void writeArrayLiteralOpen(StringBuilder w) {
        w.append("json_array(");
    }

    @Override
    public void writeArrayLiteralClose(StringBuilder w) {
        w.append(')');
    }

    @Override
    public void writeArrayLength(StringBuilder w, int dimension, SqlWriter writeExpr) throws ConversionException {
        w.append("COALESCE(json_array_length(");
        writeExpr.write();
        w.append("), 0)");
    }

    /**
     * {@code json_extract(l, '$[' || (i) || ']')}: {@code ||} binds more tightly than every other
     * binary operator, so the index is always in parentheses (cel2sql-conformance SPEC.md,
     * "Computed list indexes"); {@code '$[' || n + 1 || ']'} would be a number.
     */
    @Override
    public void writeListIndex(StringBuilder w, SqlWriter writeArray, SqlWriter writeIndex) throws ConversionException {
        w.append("json_extract(");
        writeArray.write();
        w.append(", '$[' || (");
        writeIndex.write();
        w.append(") || ']')");
    }

    @Override
    public void writeListIndexConst(StringBuilder w, SqlWriter writeArray, long index) throws ConversionException {
        w.append("json_extract(");
        writeArray.write();
        w.append(", '$[").append(index).append("]')");
    }

    @Override
    public void writeEmptyTypedArray(StringBuilder w, String typeName) {
        w.append("json_array()");
    }

    // --- JSON ---

    @Override
    public void writeJSONFieldAccess(StringBuilder w, SqlWriter writeBase, String fieldName, boolean isFinal) throws ConversionException {
        validateJSONKey(fieldName); // a step of a $ path has room only for a plain name
        String escapedField = escapeJSONFieldName(fieldName);
        w.append("json_extract(");
        writeBase.write();
        w.append(", '$.").append(escapedField).append("')");
    }

    /**
     * A path of several keys is one path, {@code json_extract(x, '$.a.b')} (cel2sql-conformance
     * SPEC.md, "JSON lists"): nested, the outer call reads the inner one's JSON string as JSON, so
     * a field under a string would be found where CEL fails.
     */
    @Override
    public void writeJSONPathAccess(StringBuilder w, SqlWriter writeBase, List<String> path, boolean isFinal)
            throws ConversionException {
        if (path.isEmpty()) {
            throw new IllegalArgumentException("a JSON path needs at least one key");
        }
        w.append("json_extract(");
        writeBase.write();
        w.append(", ");
        writeJSONPath(w, path);
        w.append(')');
    }

    /**
     * {@code '$.a.b'}: the keys of {@code path}, escaped, in a string literal; a computed list index
     * joins it by {@code ||}, in parentheses, {@code '$.rows[' || (K) || '].a'}.
     */
    private static void writeJSONPath(StringBuilder w, List<String> path) throws ConversionException {
        SqlEmitters.writeJsonPathString(w, path, SqliteDialect::escapeJSONFieldName, SqlEmitters.PathConcat.PIPES);
    }

    /**
     * {@code CASE json_type(tree, '$.p') WHEN 'array' THEN EXISTS (SELECT 1 FROM json_each(X) WHERE
     * value = 'q') WHEN 'object' THEN EXISTS (SELECT 1 FROM json_each(X) WHERE key = 'q') END}: the
     * key is the {@code key} column of {@code json_each}, never a path.
     */
    @Override
    public void writeDynJSONMembership(StringBuilder w, SqlWriter writeElem, SqlWriter writeRoot, List<String> path,
                                       boolean coalesce, boolean objectOnly) throws ConversionException {
        writeDynJSONMembership(w, writeElem, true, writeRoot, path, coalesce, objectOnly);
    }

    /**
     * As {@link #writeDynJSONMembership(StringBuilder, SqlWriter, SqlWriter, List, boolean, boolean)};
     * a value sought that is not a literal is written outside the subquery, {@code e IN (SELECT key
     * FROM json_each(X))}, so that a column {@code key} or {@code value} is not captured.
     */
    @Override
    public void writeDynJSONMembership(StringBuilder w, SqlWriter writeElem, boolean elemIsLiteral,
                                       SqlWriter writeRoot, List<String> path, boolean coalesce,
                                       boolean objectOnly) throws ConversionException {
        SqlWriter x = () -> writeJSONValueAt(w, writeRoot, path);
        Dialect.writeJSONTypeMembershipCase(w, () -> {
            w.append("json_type(");
            writeRoot.write();
            if (!path.isEmpty()) {
                w.append(", ");
                writeJSONPath(w, path);
            }
            w.append(')');
        }, "array", "object", () -> writeJsonEachMembership(w, x, "value", writeElem, elemIsLiteral),
                () -> writeJsonEachMembership(w, x, "key", writeElem, elemIsLiteral), false, objectOnly);
    }

    /**
     * {@code CASE r.type WHEN 'array' THEN ... WHEN 'object' THEN ... END}: {@code json_each} gives
     * the JSON type of the element, and {@code json_type(r.value)} fails on a string element.
     */
    @Override
    public void writeDynJSONElementMembership(StringBuilder w, SqlWriter writeElem, boolean elemIsLiteral,
                                              String iterVar, SqlWriter writeRoot, boolean coalesce)
            throws ConversionException {
        Dialect.writeJSONTypeMembershipCase(w, () -> w.append(iterVar).append(".type"), "array", "object",
                () -> writeJsonEachMembership(w, writeRoot, "value", writeElem, elemIsLiteral),
                () -> writeJsonEachMembership(w, writeRoot, "key", writeElem, elemIsLiteral), false, false);
    }

    /**
     * {@code EXISTS (SELECT 1 FROM json_each(X) WHERE <column> = 'q')} for a literal, and
     * {@code COALESCE(e IN (SELECT <column> FROM json_each(X)), FALSE)} for any other value sought,
     * read outside the subquery so that no column of {@code json_each} ({@code key}, {@code value},
     * {@code type}, {@code rowid}, ...) captures a name in it.
     */
    private static void writeJsonEachMembership(StringBuilder w, SqlWriter writeJSON, String column,
                                                SqlWriter writeElem, boolean elemIsLiteral) throws ConversionException {
        if (elemIsLiteral) {
            w.append("EXISTS (SELECT 1 FROM json_each(");
            writeJSON.write();
            w.append(") WHERE ").append(column).append(" = ");
            writeElem.write();
            w.append(')');
            return;
        }
        // IN is NULL for a NULL value sought (a NULL column) or a list holding a JSON null, where
        // EXISTS was FALSE. A value read from JSON, NULL where it is missing, is guarded by the
        // converter, so that it stays NULL.
        w.append("COALESCE(");
        writeElem.write();
        w.append(" IN (SELECT ").append(column).append(" FROM json_each(");
        writeJSON.write();
        w.append(")), FALSE)");
    }

    /** {@code json_type(NULL) = 'null'}. */
    @Override
    public void writeJSONNullTestOf(StringBuilder w, SqlWriter writeJSON, boolean isJSONB)
            throws ConversionException {
        w.append("json_type(");
        writeJSON.write();
        w.append(") = 'null'");
    }

    /** {@code json_type(tree, '$.n') IN ('integer', 'real')}. */
    @Override
    public void writeJSONIndexNumberTest(StringBuilder w, SqlWriter writeBase, List<String> path)
            throws ConversionException {
        w.append("json_type(");
        writeBase.write();
        w.append(", ");
        writeJSONPath(w, path);
        w.append(") IN ('integer', 'real')");
    }

    /** {@code json_extract(tree, '$.n')}, a number already for a JSON number. */
    @Override
    public void writeJSONIndexValue(StringBuilder w, SqlWriter writeBase, List<String> path)
            throws ConversionException {
        writeJSONPathAccess(w, writeBase, path, true);
    }

    @Override
    public void writeJSONExistence(StringBuilder w, boolean isJSONB, String fieldName, SqlWriter writeBase) throws ConversionException {
        validateJSONKey(fieldName); // a step of a $ path has room only for a plain name
        String escapedField = escapeJSONFieldName(fieldName);
        w.append("json_type(");
        writeBase.write();
        w.append(", '$.").append(escapedField).append("') IS NOT NULL");
    }

    @Override
    public void writeJSONArrayElements(StringBuilder w, boolean isJSONB, boolean asText, SqlWriter writeExpr) throws ConversionException {
        w.append("json_each(");
        writeExpr.write();
        w.append(')');
    }

    @Override
    public void writeJSONArrayLength(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        // The length of an empty JSON array is 0; a missing list stays NULL.
        w.append("json_array_length(");
        writeExpr.write();
        w.append(')');
    }

    /**
     * {@code json_type(x, '$.a.k') = 'null'}: the one path of the read, under {@code json_type},
     * which is {@code 'null'} for a JSON null and SQL NULL for a missing key.
     */
    @Override
    public void writeJSONNullTest(StringBuilder w, SqlWriter writeBase, List<String> path, boolean isJSONB)
            throws ConversionException {
        w.append("json_type(");
        writeBase.write();
        w.append(", ");
        writeJSONPath(w, path);
        w.append(") = 'null'");
    }

    /** {@code json_type(x, '$.a') = 'object'}: one path under {@code json_type}; {@code json_type(x)} for none. */
    @Override
    public void writeJSONObjectTest(StringBuilder w, SqlWriter writeBase, List<String> parentPath, boolean isJSONB)
            throws ConversionException {
        w.append("json_type(");
        writeBase.write();
        if (!parentPath.isEmpty()) {
            w.append(", ");
            writeJSONPath(w, parentPath);
        }
        w.append(") = 'object'");
    }

    @Override
    public void writeJSONExtractPath(StringBuilder w, List<String> pathSegments, SqlWriter writeRoot) throws ConversionException {
        SqlEmitters.writeJsonPathProbe(w, "json_type", writeRoot, pathSegments, " IS NOT NULL",
                SqliteDialect::escapeJSONFieldName, SqlEmitters.PathConcat.PIPES);
    }

    @Override
    public void writeJSONArrayMembership(StringBuilder w, String jsonFunc, SqlWriter writeElem, SqlWriter writeArray) throws ConversionException {
        SqlEmitters.writeJsonEachMembership(w, writeArray, writeElem);
    }

    /** A JSON value sought that names a column of {@code json_each} is read outside the subquery. */
    @Override
    public void writeJSONValueInJSONArray(StringBuilder w, String jsonFunc, SqlWriter writeElem,
                                          boolean exposesName, SqlWriter writeArray) throws ConversionException {
        if (exposesName) {
            writeJsonEachMembership(w, writeArray, "value", writeElem, false);
        } else {
            writeJSONValueInJSONArray(w, jsonFunc, writeElem, writeArray);
        }
    }

    @Override
    public void writeNestedJSONArrayMembership(StringBuilder w, SqlWriter writeElem, SqlWriter writeArray) throws ConversionException {
        SqlEmitters.writeJsonEachMembership(w, writeArray, writeElem);
    }

    /** As {@link #writeDynJSONMembership}: a value that is not a literal is read outside the subquery. */
    @Override
    public void writeJSONArrayMembership(StringBuilder w, String jsonFunc, SqlWriter writeElem,
                                         boolean elemIsLiteral, SqlWriter writeArray) throws ConversionException {
        writeJsonEachMembership(w, writeArray, "value", writeElem, elemIsLiteral);
    }

    /** As {@link #writeDynJSONMembership}: a value that is not a literal is read outside the subquery. */
    @Override
    public void writeNestedJSONArrayMembership(StringBuilder w, SqlWriter writeElem, boolean elemIsLiteral,
                                               SqlWriter writeArray) throws ConversionException {
        writeJsonEachMembership(w, writeArray, "value", writeElem, elemIsLiteral);
    }

    // --- Timestamps ---

    /**
     * A modifier such as {@code '+90 seconds'} or {@code '-1 hours'}. SQLite has no millisecond
     * or microsecond modifier ({@code '+100 milliseconds'} makes {@code datetime()} and
     * {@code julianday()} NULL), so a duration in milliseconds or microseconds is a number of
     * seconds with its fraction, in the fewest digits: {@code '+0.1 seconds'},
     * {@code '-1.5 seconds'} (cel2sql-conformance SPEC.md, "Durations").
     */
    /**
     * A millisecond: SQLite computes a time to the millisecond, so
     * {@code strftime('%Y-%m-%d %H:%M:%f', '2024-05-01 08:00:07.1', '+0.0015 seconds')} is
     * {@code 07.102}, and a duration that is not a whole number of milliseconds fails
     * (cel2sql-conformance SPEC.md, "Durations finer than a dialect keeps").
     */
    @Override
    public long durationResolutionNanos() {
        return 1_000_000L;
    }

    @Override
    public void writeDuration(StringBuilder w, long value, String unit) {
        int digits = switch (unit) {
            case "MILLISECOND" -> 3;
            case "MICROSECOND" -> 6;
            default -> 0;
        };
        if (digits == 0) {
            w.append(String.format(java.util.Locale.ROOT, "'%+d %ss'", value, unit.toLowerCase(java.util.Locale.ROOT)));
            return;
        }
        java.math.BigDecimal seconds = java.math.BigDecimal.valueOf(value, digits).stripTrailingZeros();
        w.append('\'').append(value < 0 ? "" : "+").append(seconds.toPlainString()).append(" seconds'");
    }

    /**
     * A SQLite interval is a modifier of {@code date()}, {@code datetime()} or {@code time()}
     * (see {@link #writeDateIntervalArithmetic}), a string such as {@code '+2 days'}. An unsigned
     * integer literal follows {@code '+'||}: {@code '+'||2||' days'}. Any other quantity, a
     * negative literal, an expression or a parameter, is in parentheses with no sign of its own,
     * {@code (-2)||' days'}: {@code '+'||-2||' days'} is {@code '+-2 days'}, which {@code date()}
     * rejects, and {@code '+'||age - 19||' days'} groups as {@code ('+'||age) - (19||' days')},
     * since {@code ||} binds more tightly than {@code -}.
     */
    @Override
    public void writeInterval(StringBuilder w, SqlWriter writeValue, String unit) throws ConversionException {
        int start = w.length();
        writeValue.write();
        String quantity = w.substring(start);
        w.setLength(start);
        if (UNSIGNED_INTEGER.matcher(quantity).matches()) {
            w.append("'+'||").append(quantity);
        } else {
            w.append('(').append(quantity).append(')');
        }
        w.append("||' ").append(unit.toLowerCase(java.util.Locale.ROOT)).append("s'");
    }

    private static final java.util.regex.Pattern UNSIGNED_INTEGER = java.util.regex.Pattern.compile("[0-9]+");

    /** Every form is one {@code CAST(... AS INTEGER)}. */
    @Override
    public boolean isCompoundExtract(String part) {
        return false;
    }

    @Override
    public void writeExtract(StringBuilder w, String part, SqlWriter writeExpr, SqlWriter writeTZ) throws ConversionException {
        if (writeTZ != null) {
            // SQLite has no time zone data. Ignoring the zone would return the UTC field.
            throw ConversionException.of("Unsupported operation",
                    "timestamp accessors with a time zone are not supported in SQLite");
        }
        if ("MILLISECOND".equals(part)) {
            // strftime('%f') is the seconds with three decimals, "07.123": the digits after the
            // point are the milliseconds.
            w.append("CAST(substr(strftime('%f', ");
            writeExpr.write();
            w.append("), 4) AS INTEGER)");
            return;
        }
        String format = switch (part) {
            case "YEAR" -> "%Y";
            case "MONTH" -> "%m";
            case "DAY" -> "%d";
            case "HOUR" -> "%H";
            case "MINUTE" -> "%M";
            case "SECOND" -> "%S";
            case "DOY" -> "%j";
            case "DOW" -> "%w";
            default -> throw ConversionException.of("Unsupported operation",
                    "unsupported extract part: " + part);
        };
        w.append("CAST(strftime('").append(format).append("', ");
        writeExpr.write();
        w.append(") AS INTEGER)");
    }

    /**
     * SQLite has no interval type: a duration is a {@code datetime()} modifier such as
     * {@code '+1 hours'}, and subtracting one means writing the modifier with the opposite sign.
     * Prefixing the modifier with another sign does not work, because {@code '-+1 hours'} is not
     * a valid modifier and makes {@code datetime()} return NULL.
     *
     * <p>The timestamp moved is always {@code strftime('%Y-%m-%d %H:%M:%f', x, m)}, whatever
     * {@code x} and {@code m} are, and each move is one call, so moves nest:
     * {@code datetime(x, m)} drops any fraction of a second, the one {@code x} holds as well as
     * one {@code m} adds, and {@code (updated_at + duration("1h")).getMilliseconds()} would be 0
     * (cel2sql-conformance SPEC.md, "Durations", "Outside a comparison on SQLite"). This is the
     * form outside a comparison, such as the operand of an accessor; in a comparison of two
     * timestamps each side is {@code julianday(x, m)} instead (SPEC.md, "Timestamp comparisons
     * on SQLite").</p>
     */
    @Override
    public void writeTimestampArithmetic(StringBuilder w, String op, SqlWriter writeTS, SqlWriter writeDur) throws ConversionException {
        w.append(FRACTIONAL_TIMESTAMP_OPEN);
        writeTS.write();
        w.append(", ");
        int start = w.length();
        writeDur.write();
        if ("-".equals(op)) {
            negateModifier(w, start);
        }
        w.append(')');
    }

    /** A CEL timestamp moved by an interval: {@code strftime('%Y-%m-%d %H:%M:%f', x, m)}, as for a duration: {@code datetime()} would drop a fraction of a second (cel2sql-conformance SPEC.md, "Intervals"). */
    @Override
    public void writeTimestampIntervalArithmetic(StringBuilder w, String op, SqlWriter writeTS,
                                                 SqlWriter writeInterval) throws ConversionException {
        writeTimestampArithmetic(w, op, writeTS, writeInterval);
    }

    /**
     * SQLite has no date or time type and no interval: a date, time or datetime is text, and
     * adding an interval is applying the modifier {@link #writeInterval} writes with the
     * function of the value's type, {@code date(birthday, '+'||1||' months')}, which keeps its
     * format. {@code -} writes the modifier with the opposite sign, as for a timestamp.
     */
    @Override
    public void writeDateIntervalArithmetic(StringBuilder w, String op, String sqlType, SqlWriter writeValue,
                                            SqlWriter writeInterval) throws ConversionException {
        writeModified(w, sqlType.toLowerCase(java.util.Locale.ROOT), op, writeValue, writeInterval);
    }

    /**
     * Writes {@code function(x, m)}, a date, time or datetime of the {@code sql-datetime}
     * environment moved by the modifier {@code m}, with the sign of {@code m} flipped for
     * {@code -} (cel2sql-conformance SPEC.md, "Intervals"). {@code datetime()} drops a fraction
     * of a second, so where the result has one, {@code datetime(x, m)} is
     * {@code strftime('%Y-%m-%d %H:%M:%f', x, m)}: where {@code x} is itself written in
     * {@link #FRACTIONAL_TIMESTAMP_OPEN} form, and where {@code m} is a duration with a fraction
     * of a second such as {@code '+0.1 seconds'} ({@link #writeDuration}). A CEL timestamp is
     * moved by {@link #writeTimestampArithmetic} instead.
     */
    private static void writeModified(StringBuilder w, String function, String op, SqlWriter writeValue,
                                      SqlWriter writeModifier) throws ConversionException {
        int open = w.length();
        w.append(function).append('(');
        int valueStart = w.length();
        writeValue.write();
        boolean fractional = isFractionalTimestamp(w, valueStart);
        w.append(", ");
        int start = w.length();
        writeModifier.write();
        if ("-".equals(op)) {
            negateModifier(w, start);
        }
        fractional |= isFractionalSecondsModifier(w.substring(start));
        w.append(')');
        if ("datetime".equals(function) && fractional) {
            w.replace(open, valueStart, FRACTIONAL_TIMESTAMP_OPEN);
        }
    }

    /**
     * Whether {@code modifier} is one {@link #writeDuration} writes with a fraction of a second,
     * such as {@code '+0.1 seconds'} or {@code '-1.5 seconds'}.
     */
    private static boolean isFractionalSecondsModifier(String modifier) {
        return FRACTIONAL_SECONDS_MODIFIER.matcher(modifier).matches();
    }

    private static final java.util.regex.Pattern FRACTIONAL_SECONDS_MODIFIER =
        java.util.regex.Pattern.compile("'[+-][0-9]+\\.[0-9]+ seconds'");

    /**
     * Whether the SQL from offset {@code start} to the end of {@code w} is one call in
     * {@link #FRACTIONAL_TIMESTAMP_OPEN} form: it opens with it, and the parenthesis that opens
     * closes at the end. Parentheses in quoted text do not count.
     */
    private static boolean isFractionalTimestamp(StringBuilder w, int start) {
        return isSingleCall(w, start, FRACTIONAL_TIMESTAMP_OPEN, true);
    }

    /**
     * Whether the SQL from offset {@code start} to the end of {@code w} is one call that opens
     * with {@code open}, whose parenthesis closes at the end. Unless {@code anyArguments}, the
     * call must also have one argument: no comma at its own level. Parentheses and commas in
     * quoted text do not count.
     */
    private static boolean isSingleCall(StringBuilder w, int start, String open, boolean anyArguments) {
        if (!w.substring(start).startsWith(open)) {
            return false;
        }
        int depth = 0;
        boolean inQuote = false;
        for (int i = start; i < w.length(); i++) {
            char ch = w.charAt(i);
            if (ch == '\'') {
                inQuote = !inQuote; // '' inside quoted text toggles twice
            } else if (inQuote) {
                continue;
            } else if (ch == '(') {
                depth++;
            } else if (ch == ')') {
                depth--;
                if (depth == 0) {
                    return i == w.length() - 1;
                }
            } else if (ch == ',' && depth == 1 && !anyArguments) {
                return false;
            }
        }
        return false;
    }

    /**
     * Negates the datetime() modifier that begins at offset {@code start} in {@code w}.
     * Modifiers are written by {@link #writeDuration} and {@link #writeInterval}. One that opens
     * with a quote followed by an explicit sign has the sign flipped: {@code '+'||1||' months'}
     * becomes {@code '-'||1||' months'}. One whose quantity is in parentheses,
     * {@code (-2)||' days'}, has the quantity negated, {@code -(-2)||' days'}, as flipping a sign
     * in front of it would give {@code '--2 days'}.
     *
     * <p>Any other modifier, such as the {@code CASE} of a conditional
     * ({@code x - (c ? interval(1, HOUR) : interval(2, HOUR))}) or a duration column, has no sign
     * this can flip: it is refused, as it would otherwise move the timestamp the wrong way, or,
     * negated as a whole, make it NULL.</p>
     *
     * @throws ConversionException for a modifier that is not one of those forms
     */
    private static void negateModifier(StringBuilder w, int start) throws ConversionException {
        String modifier = w.substring(start);
        if (DURATION_MODIFIER.matcher(modifier).matches() || LITERAL_INTERVAL_MODIFIER.matcher(modifier).matches()) {
            char sign = w.charAt(start + 1);
            w.setCharAt(start + 1, sign == '+' ? '-' : '+');
            return;
        }
        java.util.regex.Matcher m = INTERVAL_SUFFIX.matcher(modifier);
        if (m.find() && m.start() > 0) {
            StringBuilder quantity = new StringBuilder(modifier.substring(0, m.start()));
            if (isSingleCall(quantity, 0, "(", true)) {
                w.insert(start, '-');
                return;
            }
        }
        throw ConversionException.of("Unsupported dialect feature",
                "subtracting a duration or an interval that is not a literal duration() or an interval() is not "
                        + "supported in SQLite, which cannot negate its modifier");
    }

    /** A modifier of {@link #writeDuration}: one quoted string with its sign, {@code '+1 hours'}. */
    private static final java.util.regex.Pattern DURATION_MODIFIER =
            java.util.regex.Pattern.compile("'[+-][^']*'");

    /** A modifier of {@link #writeInterval} for an unsigned integer literal, {@code '+'||1||' hours'}. */
    private static final java.util.regex.Pattern LITERAL_INTERVAL_MODIFIER =
            java.util.regex.Pattern.compile("'\\+'\\|\\|[0-9]+\\|\\|' [a-z]+s'");

    /** The unit {@link #writeInterval} writes after a quantity in parentheses, {@code ||' days'}. */
    private static final java.util.regex.Pattern INTERVAL_SUFFIX =
            java.util.regex.Pattern.compile("\\|\\|' [a-z]+s'$");

    // --- String Functions ---

    @Override
    public void writeContains(StringBuilder w, SqlWriter writeHaystack, SqlWriter writeNeedle) throws ConversionException {
        w.append("INSTR(");
        writeHaystack.write();
        w.append(", ");
        writeNeedle.write();
        w.append(") > 0");
    }

    @Override
    public void writeSplit(StringBuilder w, SqlWriter writeStr, SqlWriter writeDelim) throws ConversionException {
        throw ConversionException.of("Unsupported operation", "string split is not supported in SQLite");
    }

    @Override
    public void writeSplitWithLimit(StringBuilder w, SqlWriter writeStr, SqlWriter writeDelim, long limit) throws ConversionException {
        throw ConversionException.of("Unsupported operation", "string split is not supported in SQLite");
    }

    @Override
    public void writeJoin(StringBuilder w, SqlWriter writeArray, SqlWriter writeDelim) throws ConversionException {
        throw ConversionException.of("Unsupported operation", "array join is not supported in SQLite");
    }

    @Override
    public void writeFormat(StringBuilder w, String formatSpec, java.util.List<SqlWriter> writeArgs) throws ConversionException {
        // SQLite's printf() supports C-style %s/%d/%f directly.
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
        w.append("json_each(");
        writeSource.write();
        w.append(')');
    }

    /**
     * {@code r.type = 'object'}: {@code json_each} gives the JSON type of each element, and
     * {@code json_type(r.value, '$.a')} fails on a string element, whose {@code value} is text.
     */
    @Override
    public boolean writeComprehensionElementObjectTest(StringBuilder w, String iterVar) {
        w.append(iterVar).append(".type = 'object'");
        return true;
    }

    /** The source is {@code json_each(...) AS x}, a row whose {@code value} column is the element. */
    @Override
    public void writeComprehensionElement(StringBuilder w, String iterVar) {
        w.append(iterVar).append(".value");
    }

    @Override
    public void writeArraySubqueryOpen(StringBuilder w) {
        w.append("(SELECT json_group_array(");
    }

    @Override
    public void writeArraySubqueryExprClose(StringBuilder w) {
        w.append(')');
    }

    // --- Struct ---

    @Override
    public void writeStructOpen(StringBuilder w) {
        w.append("json_object(");
    }

    @Override
    public void writeStructClose(StringBuilder w) {
        w.append(')');
    }

    // --- Validation ---

    @Override
    public int maxIdentifierLength() {
        return 0;
    }

    @Override
    public void validateFieldName(String name) throws ConversionException {
        SqliteValidation.validateFieldName(name);
    }

    @Override
    public Set<String> reservedKeywords() {
        return SqliteValidation.getReservedKeywords();
    }

    // --- Regex ---

    @Override
    public RegexResult convertRegex(String re2Pattern) throws ConversionException {
        throw ConversionException.of("Unsupported operation", "regex is not supported in SQLite");
    }

    @Override
    public boolean supportsRegex() {
        return false;
    }

    // --- Capabilities ---

    /** {@code x IS NOT v} (SPEC.md, "NULL columns"). */
    @Override
    public void writeNullSafeNotEquals(StringBuilder w, SqlWriter writeLHS, SqlWriter writeRHS)
            throws ConversionException {
        writeLHS.write();
        w.append(" IS NOT ");
        writeRHS.write();
    }

    /** {@code x IS v}. */
    @Override
    public void writeNullSafeEquals(StringBuilder w, SqlWriter writeLHS, SqlWriter writeRHS)
            throws ConversionException {
        writeLHS.write();
        w.append(" IS ");
        writeRHS.write();
    }

    /** {@code x IN (SELECT value FROM json_each(NULL))} is false, not NULL. */
    @Override
    public boolean listColumnMembershipNeedsGuard() {
        return true;
    }

    /** {@code json_array_length(x)}: a list column is JSON text, and the length of NULL is NULL. */
    @Override
    public void writeListColumnLength(StringBuilder w, SqlWriter writeList) throws ConversionException {
        w.append("json_array_length(");
        writeList.write();
        w.append(')');
    }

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
            default -> null;
        };
    }

    @Override
    public List<PatternType> supportedPatterns() {
        return List.of(PatternType.COMPARISON);
    }

    // --- Internal helpers ---

    private static String escapeJSONFieldName(String fieldName) {
        return fieldName.replace("'", "''");
    }

    private static String sanitizeIndexName(String column) {
        String sanitized = column.replace(".", "_").replace(" ", "_").replace("-", "_");
        return sanitized.length() > 50 ? sanitized.substring(0, 50) : sanitized;
    }

    // --- SQL date and time types ---

    /**
     * SQLite keeps dates and times as text, made by its own {@code date()}, {@code time()} and
     * {@code datetime()}: {@code TIME(s)}, {@code DATETIME(s)}, {@code DATETIME(date || ' ' || time)}.
     * It has no time zone data, so {@code current_datetime(tz)} and {@code timestamp(dt, tz)}
     * throw, as a timestamp accessor with a zone does.
     */
    @Override
    public void writeSqlTypeFunction(StringBuilder w, String function, List<SqlWriter> args)
            throws ConversionException {
        switch (function) {
            case "time" -> SqlEmitters.writeCall(w, "TIME", args);
            case "datetime" -> {
                if (args.size() == 2) {
                    w.append("DATETIME(");
                    args.get(0).write();
                    w.append(" || ' ' || ");
                    args.get(1).write();
                    w.append(')');
                } else {
                    SqlEmitters.writeCall(w, "DATETIME", args);
                }
            }
            case "current_datetime", "timestamp" -> throw ConversionException.of("Unsupported operation",
                    function + "() with a time zone is not supported in SQLite");
            default -> Dialect.super.writeSqlTypeFunction(w, function, args);
        }
    }

    /** Refused: {@code json_extract} gives a {@code REAL} for an integer above 2^63 - 1. */
    @Override
    public void writeJSONUint(StringBuilder w, SqlWriter writeValue) throws ConversionException {
        throw ConversionException.of("Unsupported dialect feature",
                "a JSON uint is not supported by SQLite, whose json_extract gives a REAL above 2^63 - 1");
    }
}
