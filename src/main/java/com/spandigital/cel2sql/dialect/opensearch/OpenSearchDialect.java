package com.spandigital.cel2sql.dialect.opensearch;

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

import java.util.List;
import java.util.Set;

/**
 * OpenSearch SQL dialect implementation.
 *
 * <p>OpenSearch SQL is the query language of the OpenSearch SQL plugin
 * ({@code POST _plugins/_sql}). Its grammar is MySQL-flavoured, but it is a search engine, not
 * a relational database: there are no array values, no JSON functions, no array-building
 * subqueries and no user-managed indexes. Object fields are addressed by dot path
 * ({@code a.b.c}).</p>
 *
 * <p>The SQL written is what the plugin's current engine runs, by the rules of the
 * cel2sql-conformance suite's SPEC.md, "OpenSearch" (settled on OpenSearch 3.5.0): no
 * {@code IS TRUE}/{@code IS FALSE}, {@code nested(path, condition)} or PartiQL {@code EXISTS},
 * which run on the legacy engine only; negation pushed down to the leaves, since {@code NOT} is
 * a {@code must_not} query ({@link #pushesNegationDown}); {@code exists()} as a predicate on the
 * multi-valued field ({@link #existsAsFieldPredicate}); {@code REGEXP} patterns wrapped to match
 * any part of the string; {@code LOCATE} in place of {@code LIKE}, which ignores case.</p>
 *
 * <p>Features OpenSearch SQL cannot express (bytes literals, {@code split()}/{@code join()},
 * list indexing and length, {@code all()}, {@code exists_one()}, {@code map()},
 * {@code filter()}, membership in a multi-valued field, time zones, {@code has()} on a JSON or
 * map key, the length of a string, {@code format()}) throw a {@link ConversionException} whose
 * user message is {@value #UNSUPPORTED}.</p>
 *
 * <p>Ported from the Go {@code dialect/opensearch/dialect.go} implementation. It implements
 * {@link IndexAdvisor} only to return no recommendations, as Spark does: OpenSearch indexes
 * every mapped field itself.</p>
 */
public final class OpenSearchDialect implements Dialect, IndexAdvisor {

    /** The user message of every error for a feature OpenSearch SQL cannot express. */
    static final String UNSUPPORTED = "Unsupported dialect feature";

    public OpenSearchDialect() {
    }

    @Override
    public DialectName name() {
        return DialectName.OPENSEARCH;
    }

    /** No interval value compares by length here (cel2sql-conformance SPEC.md, "Durations outside timestamp arithmetic"). */
    @Override
    public boolean supportsDurationValues() {
        return false;
    }

    private static ConversionException unsupported(String feature) {
        return ConversionException.of(UNSUPPORTED, "unsupported dialect feature: " + feature + " (OpenSearch SQL)");
    }

    // --- Literals ---

    @Override
    public void writeStringLiteral(StringBuilder w, String value) {
        w.append('\'').append(escapeStringLiteral(value)).append('\'');
    }

    /**
     * Escapes a value for use inside a single-quoted OpenSearch SQL string literal.
     *
     * <p>OpenSearch SQL treats a backslash inside a quoted string as an escape character when
     * it is followed by a quote or another backslash. A value ending in a backslash would
     * otherwise swallow the quote that follows it and let the rest of the value run on as SQL,
     * so backslashes are doubled before the quote itself is escaped.</p>
     */
    static String escapeStringLiteral(String value) {
        return value.replace("\\", "\\\\").replace("'", "''");
    }

    /** Throws: OpenSearch SQL has no binary literal syntax. */
    @Override
    public void writeBytesLiteral(StringBuilder w, byte[] value) throws ConversionException {
        throw unsupported("bytes literal");
    }

    /**
     * Writes a positional parameter ({@code ?}), bound through the request's
     * {@code "parameters"} array or a JDBC {@code PreparedStatement}.
     */
    @Override
    public void writeParamPlaceholder(StringBuilder w, int paramIndex) {
        w.append('?');
    }

    // --- Operators ---

    /** Writes string concatenation with the two-argument {@code CONCAT()}. */
    @Override
    public void writeStringConcat(StringBuilder w, SqlWriter writeLHS, SqlWriter writeRHS) throws ConversionException {
        w.append("CONCAT(");
        writeLHS.write();
        w.append(", ");
        writeRHS.write();
        w.append(')');
    }

    /**
     * {@code DATE_ADD(x, INTERVAL n UNIT)} or {@code DATE_SUB(...)}: there is no {@code +} or
     * {@code -} between a date or time and an interval, as for a timestamp and a duration. For a
     * time it is cast back, {@code CAST(DATE_ADD(x, ...) AS TIME)}: {@code DATE_ADD} of a
     * {@code TIME} is a {@code TIMESTAMP} on the current day, which equals no {@code TIME}
     * (cel2sql-conformance SPEC.md, "Intervals", Times).
     */
    @Override
    public void writeDateIntervalArithmetic(StringBuilder w, String op, String sqlType, SqlWriter writeValue,
                                            SqlWriter writeInterval) throws ConversionException {
        boolean time = "TIME".equals(sqlType);
        if (time) {
            w.append("CAST(");
        }
        writeTimestampArithmetic(w, op, writeValue, writeInterval);
        if (time) {
            w.append(" AS TIME)");
        }
    }

    /** Throws: OpenSearch has no array values to concatenate. */
    @Override
    public void writeListConcat(StringBuilder w, SqlWriter writeLHS, SqlWriter writeRHS) throws ConversionException {
        throw unsupported("list concatenation");
    }

    /** Matches any character, a line break included: {@code .} does not. */
    private static final String ANY = "[\\s\\S]*";

    /**
     * Writes {@code (target REGEXP '[\s\S]*(?:pattern)[\s\S]*') = 1}. The plugin's
     * {@code REGEXP} returns an integer, not a boolean, so a bare {@code REGEXP} in {@code WHERE}
     * fails with "wrong result type instead of boolean"; the comparison makes it a predicate.
     * {@code REGEXP} is Java's {@code Pattern.matches}, which matches the whole string, where
     * CEL's {@code matches()} matches any part of it, so the pattern is wrapped; the group keeps
     * an alternation inside it, and {@code ^} and {@code $} keep their meaning. The pattern keeps
     * any inline {@code (?i)} flag, which the Java regex engine honours, so
     * {@code caseInsensitive} is ignored.
     */
    @Override
    public void writeRegexMatch(StringBuilder w, SqlWriter writeTarget, String pattern, boolean caseInsensitive)
            throws ConversionException {
        writeLiteralRegexMatch(w, writeTarget, pattern, false);
    }

    /** Writes {@link #writeRegexMatch} with {@code != 1}: a missing field is not selected. */
    @Override
    public void writeNegatedRegexMatch(StringBuilder w, SqlWriter writeTarget, String pattern, boolean caseInsensitive)
            throws ConversionException {
        writeLiteralRegexMatch(w, writeTarget, pattern, true);
    }

    private void writeLiteralRegexMatch(StringBuilder w, SqlWriter writeTarget, String pattern, boolean negated)
            throws ConversionException {
        w.append('(');
        writeTarget.write();
        w.append(" REGEXP ");
        writeStringLiteral(w, ANY + "(?:" + pattern + ")" + ANY);
        w.append(negated ? ") != 1" : ") = 1");
    }

    /**
     * Writes {@code (target REGEXP CONCAT('[\s\S]*(?:', pattern, ')[\s\S]*')) = 1} for a
     * pattern that is not a literal, wrapped as {@link #writeRegexMatch} wraps a literal.
     */
    @Override
    public void writeRegexMatchExpression(StringBuilder w, SqlWriter writeTarget, SqlWriter writePattern)
            throws ConversionException {
        writeColumnRegexMatch(w, writeTarget, writePattern, false);
    }

    /** Writes {@link #writeRegexMatchExpression} with {@code != 1}. */
    @Override
    public void writeNegatedRegexMatchExpression(StringBuilder w, SqlWriter writeTarget, SqlWriter writePattern)
            throws ConversionException {
        writeColumnRegexMatch(w, writeTarget, writePattern, true);
    }

    private void writeColumnRegexMatch(StringBuilder w, SqlWriter writeTarget, SqlWriter writePattern, boolean negated)
            throws ConversionException {
        w.append('(');
        writeTarget.write();
        w.append(" REGEXP CONCAT(");
        writeStringLiteral(w, ANY + "(?:");
        w.append(", ");
        writePattern.write();
        w.append(", ");
        writeStringLiteral(w, ")" + ANY);
        w.append(negated ? ")) != 1" : ")) = 1");
    }

    /**
     * Writes {@code field = true}. The SQL plugin silently ignores a bare boolean column used as
     * a predicate (every document matches) and rejects {@code NOT column}, so the comparison is
     * always spelled out.
     */
    @Override
    public void writeBooleanFieldPredicate(StringBuilder w, SqlWriter writeField) throws ConversionException {
        writeField.write();
        w.append(" = true");
    }

    /**
     * Writes {@code x = true}, {@code x = false}, {@code NOT x = true} or {@code NOT x = false}.
     * {@code IS TRUE}, {@code IS NOT TRUE} and {@code IS FALSE} run on the legacy engine only.
     * {@code NOT x = true} is a {@code must_not} query, which, like {@code IS NOT TRUE}, selects a
     * document whose {@code x} is NULL or missing.
     */
    @Override
    public void writeBoolComparison(StringBuilder w, SqlWriter writeExpr, boolean value, boolean isNot)
            throws ConversionException {
        if (isNot) {
            w.append("NOT ");
        }
        writeExpr.write();
        w.append(value ? " = true" : " = false");
    }

    /**
     * Writes {@code 1 = 1} or {@code 1 = 0}. The plugin drops a boolean literal that is a
     * condition ({@code WHERE false} selects every row, {@code age > 40 AND FALSE} as many as
     * {@code age > 40}); a comparison of two constants is planned as any other.
     */
    @Override
    public void writeConstantCondition(StringBuilder w, boolean value) {
        w.append(value ? "1 = 1" : "1 = 0");
    }

    /**
     * Returns true: {@code NOT c} is a {@code must_not} query, which selects every document that
     * {@code c} does not match, one whose field is missing or null included.
     */
    @Override
    public boolean pushesNegationDown() {
        return true;
    }

    /**
     * Writes nothing: the OpenSearch SQL grammar has no {@code ESCAPE} clause. {@code LIKE}
     * patterns are translated to wildcard queries, which treat a backslash-prefixed {@code %} or
     * {@code _} literally.
     */
    @Override
    public void writeLikeEscape(StringBuilder w) {
    }

    /** A {@code CASE} script reads one value of a list field (SPEC.md, "Limits"). */
    @Override
    public boolean supportsConditionalListMembership() {
        return false;
    }

    /**
     * Writes {@code elem IN (v1, v2, ...)}.
     *
     * <p>OpenSearch has no array values, so the only list a membership test can be written
     * against is a literal one, which {@link #writeArrayLiteralOpen}/{@link #writeArrayLiteralClose}
     * render as a parenthesised value list. Anything else (a list variable, a nested field, a
     * concatenation of two literals) has no OpenSearch SQL equivalent, so the array operand is
     * checked after it is written and rejected when it is not a single parenthesised group.</p>
     */
    @Override
    public void writeArrayMembership(StringBuilder w, SqlWriter writeElem, SqlWriter writeArray) throws ConversionException {
        writeElem.write();
        w.append(" IN ");
        int start = w.length();
        writeArray.write();
        if (!isSingleParenGroup(w.substring(start))) {
            throw unsupported("membership test against a non-literal list");
        }
    }

    /**
     * Whether {@code s} is exactly one parenthesised group, ignoring parentheses inside
     * single-quoted string literals.
     */
    static boolean isSingleParenGroup(String s) {
        if (s.length() < 2 || s.charAt(0) != '(' || s.charAt(s.length() - 1) != ')') {
            return false;
        }
        int depth = 0;
        boolean inString = false;
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (inString) {
                if (c == '\'') {
                    // A doubled quote is an escaped quote inside the literal.
                    if (i + 1 < s.length() && s.charAt(i + 1) == '\'') {
                        i++;
                        continue;
                    }
                    inString = false;
                }
                continue;
            }
            switch (c) {
                case '\'' -> inString = true;
                case '(' -> depth++;
                case ')' -> {
                    depth--;
                    if (depth == 0 && i != s.length() - 1) {
                        // The opening group closed before the end: "(1) || (2, 3)".
                        return false;
                    }
                }
                default -> { }
            }
        }
        return depth == 0 && !inString;
    }

    // --- Type Casting ---

    /**
     * Writes nothing. The converter only requests this cast when comparing a value extracted
     * from a JSON document; OpenSearch object sub-fields are typed by the index mapping, so no
     * coercion is needed.
     */
    @Override
    public void writeCastToNumeric(StringBuilder w) {
    }

    @Override
    public void writeTypeName(StringBuilder w, String celTypeName) {
        switch (celTypeName) {
            case "bool" -> w.append("BOOLEAN");
            case "double" -> w.append("DOUBLE");
            case "int", "uint" -> w.append("LONG");
            case "string" -> w.append("STRING");
            default -> w.append(celTypeName.toUpperCase(java.util.Locale.ROOT));
        }
    }

    /** Writes {@code CAST(UNIX_TIMESTAMP(expr) AS LONG)}; the plugin's unix_timestamp returns a double. */
    @Override
    public void writeEpochExtract(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        w.append("CAST(UNIX_TIMESTAMP(");
        writeExpr.write();
        w.append(") AS LONG)");
    }

    @Override
    public void writeTimestampCast(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        w.append("CAST(");
        writeExpr.write();
        w.append(" AS TIMESTAMP)");
    }

    /**
     * {@code %}, which has the sign of the dividend, where {@code MOD(-10, 7)} is 4 (SPEC.md,
     * "Integer division").
     */
    @Override
    public String moduloOperator() {
        return "%";
    }

    /** {@link #writeJSONNumber}: a {@code map<string,int>} value is a {@code long} already (SPEC.md, "JSON numbers"). */
    @Override
    public void writeJSONInt(StringBuilder w, SqlWriter writeValue, String celTypeName) throws ConversionException {
        writeJSONNumber(w, writeValue);
    }

    /** False: {@link #writeJSONInt} keeps the parentheses of {@code (x.k)}, {@code ((x.k)) / 2}. */
    @Override
    public boolean jsonIntIsOneTerm() {
        return false;
    }

    /** {@code FROM_UNIXTIME(n)}: {@code timestamp(n)} of an int (cel2sql-conformance SPEC.md, "Timestamps from numbers"). */
    @Override
    public void writeTimestampFromUnixSeconds(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        w.append("FROM_UNIXTIME(");
        writeExpr.write();
        w.append(')');
    }

    // --- Arrays ---

    /** Opens a parenthesised value list, the only list form OpenSearch SQL has (the right-hand side of IN). */
    @Override
    public void writeArrayLiteralOpen(StringBuilder w) {
        w.append('(');
    }

    @Override
    public void writeArrayLiteralClose(StringBuilder w) {
        w.append(')');
    }

    /** Throws: OpenSearch SQL has no array length function. */
    @Override
    public void writeArrayLength(StringBuilder w, int dimension, SqlWriter writeExpr) throws ConversionException {
        throw unsupported("array length");
    }

    /** Throws: OpenSearch SQL has no array indexing. */
    @Override
    public void writeListIndex(StringBuilder w, SqlWriter writeArray, SqlWriter writeIndex) throws ConversionException {
        throw unsupported("list indexing");
    }

    /** Throws: OpenSearch SQL has no array indexing. */
    @Override
    public void writeListIndexConst(StringBuilder w, SqlWriter writeArray, long index) throws ConversionException {
        throw unsupported("list indexing");
    }

    /** Writes {@code (NULL)}: {@code x IN (NULL)} is never true, which matches membership in an empty list. */
    @Override
    public void writeEmptyTypedArray(StringBuilder w, String typeName) {
        w.append("(NULL)");
    }

    // --- JSON ---

    /**
     * Writes {@code base.field}: object and flat_object sub-fields are addressed by dot path in
     * OpenSearch SQL, whether or not the access is the final step of the path.
     */
    @Override
    public void writeJSONFieldAccess(StringBuilder w, SqlWriter writeBase, String fieldName, boolean isFinal)
            throws ConversionException {
        validateJSONKey(fieldName);
        writeBase.write();
        w.append('.').append(fieldName);
    }

    /**
     * Returns false: OpenSearch does not index a JSON null, so a key whose value is null cannot be
     * told from a missing key, where CEL's {@code has()} is true of it.
     */
    @Override
    public boolean supportsJSONKeyPresence() {
        return false;
    }

    /** Throws; see {@link #supportsJSONKeyPresence}. */
    @Override
    public void writeJSONExistence(StringBuilder w, boolean isJSONB, String fieldName, SqlWriter writeBase)
            throws ConversionException {
        throw unsupported("has() on a field of a JSON or map value");
    }

    /**
     * Writes the nested field itself: the comprehension source for a nested field is
     * {@code parent.field AS alias}, the PartiQL form the plugin rewrites to a nested query.
     */
    @Override
    public void writeJSONArrayElements(StringBuilder w, boolean isJSONB, boolean asText, SqlWriter writeExpr)
            throws ConversionException {
        writeExpr.write();
    }

    /** Throws: OpenSearch SQL has no array length function. */
    @Override
    public void writeJSONArrayLength(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        throw unsupported("array length");
    }

    /** Throws; see {@link #supportsJSONKeyPresence}. */
    @Override
    public void writeJSONExtractPath(StringBuilder w, List<String> pathSegments, SqlWriter writeRoot)
            throws ConversionException {
        throw unsupported("has() on a field of a JSON or map value");
    }

    /**
     * Throws. A multi-valued OpenSearch field is not an array to the SQL plugin: expressions over
     * it only see the first value, so {@code elem IN field} cannot be expressed faithfully.
     */
    @Override
    public void writeJSONArrayMembership(StringBuilder w, String jsonFunc, SqlWriter writeElem, SqlWriter writeArray)
            throws ConversionException {
        throw unsupported("membership test on a multi-value field");
    }

    /** Throws, for the same reason as {@link #writeJSONArrayMembership}. */
    @Override
    public void writeNestedJSONArrayMembership(StringBuilder w, SqlWriter writeElem, SqlWriter writeArray)
            throws ConversionException {
        throw unsupported("membership test on a multi-value field");
    }

    // --- Timestamps ---

    /**
     * Writes {@code INTERVAL n UNIT}. OpenSearch has no MILLISECOND unit, so millisecond
     * durations are written in microseconds.
     */
    @Override
    public void writeDuration(StringBuilder w, long value, String unit) {
        if ("MILLISECOND".equals(unit)) {
            value *= 1000;
            unit = "MICROSECOND";
        }
        w.append("INTERVAL ").append(value).append(' ').append(unit);
    }

    @Override
    public void writeInterval(StringBuilder w, SqlWriter writeValue, String unit) throws ConversionException {
        w.append("INTERVAL ");
        writeValue.write();
        w.append(' ').append(unit);
    }

    /** {@code DAYOFWEEK(x) - 1} has an operator at its top level; every other form is one term. */
    @Override
    public boolean isCompoundExtract(String part) {
        return "DOW".equals(part);
    }

    /**
     * Writes a date-part extraction.
     *
     * <p>DOW: OpenSearch's {@code DAYOFWEEK} is MySQL's (1 = Sunday ... 7 = Saturday), so
     * {@code DAYOFWEEK(x) - 1}. DOY and MILLISECOND have no {@code EXTRACT} part and use
     * functions instead. A time zone is rejected: the grammar has no {@code AT TIME ZONE}.</p>
     */
    @Override
    public void writeExtract(StringBuilder w, String part, SqlWriter writeExpr, SqlWriter writeTZ)
            throws ConversionException {
        if (writeTZ != null) {
            throw unsupported("time zone conversion in date extraction");
        }
        switch (part) {
            case "DOW" -> {
                w.append("DAYOFWEEK(");
                writeExpr.write();
                w.append(") - 1");
            }
            case "DOY" -> {
                w.append("DAYOFYEAR(");
                writeExpr.write();
                w.append(')');
            }
            case "MILLISECOND" -> {
                w.append("FLOOR(MICROSECOND(");
                writeExpr.write();
                w.append(") / 1000)");
            }
            default -> {
                w.append("EXTRACT(").append(part).append(" FROM ");
                writeExpr.write();
                w.append(')');
            }
        }
    }

    /** Writes {@code DATE_ADD(ts, interval)} or {@code DATE_SUB(ts, interval)}. */
    @Override
    public void writeTimestampArithmetic(StringBuilder w, String op, SqlWriter writeTS, SqlWriter writeDur)
            throws ConversionException {
        switch (op) {
            case "+" -> w.append("DATE_ADD(");
            case "-" -> w.append("DATE_SUB(");
            default -> throw unsupported("timestamp arithmetic operator " + op);
        }
        writeTS.write();
        w.append(", ");
        writeDur.write();
        w.append(')');
    }

    /** A CEL timestamp moved by an interval: {@code DATE_ADD(x, i)} and {@code DATE_SUB(x, i)}, as for a duration (cel2sql-conformance SPEC.md, "Intervals"). */
    @Override
    public void writeTimestampIntervalArithmetic(StringBuilder w, String op, SqlWriter writeTS,
                                                 SqlWriter writeInterval) throws ConversionException {
        writeTimestampArithmetic(w, op, writeTS, writeInterval);
    }

    // --- String Functions ---

    /** Writes {@code LOCATE(needle, haystack) > 0}. */
    @Override
    public void writeContains(StringBuilder w, SqlWriter writeHaystack, SqlWriter writeNeedle) throws ConversionException {
        writeLocate(w, writeNeedle, writeHaystack, ") > 0");
    }

    /**
     * Writes {@code LOCATE(needle, haystack) <= 0}, the inverse comparison: {@code LOCATE} of a
     * missing field is NULL, which no comparison selects.
     */
    @Override
    public void writeNegatedContains(StringBuilder w, SqlWriter writeHaystack, SqlWriter writeNeedle)
            throws ConversionException {
        writeLocate(w, writeNeedle, writeHaystack, ") <= 0");
    }

    /** Returns false: {@code LIKE} ignores case, on a {@code keyword} too. */
    @Override
    public boolean affixMatchUsesLike() {
        return false;
    }

    /**
     * Writes {@code LOCATE(prefix, target) = 1} ({@code != 1} negated). {@code LOCATE} compares
     * exactly and takes its argument as it is, so {@code %}, {@code _} and {@code \} need only
     * the escaping of a string literal.
     */
    @Override
    public void writeStartsWith(StringBuilder w, SqlWriter writeTarget, SqlWriter writePrefix, boolean negated)
            throws ConversionException {
        writeLocate(w, writePrefix, writeTarget, negated ? ") != 1" : ") = 1");
    }

    /**
     * Writes {@code LOCATE(REVERSE(suffix), REVERSE(target)) = 1} ({@code != 1} negated): the
     * suffix is a prefix of the reversed string. {@code REVERSE} counts characters.
     */
    @Override
    public void writeEndsWith(StringBuilder w, SqlWriter writeTarget, SqlWriter writeSuffix, boolean negated)
            throws ConversionException {
        writeLocate(w, () -> writeReverse(w, writeSuffix), () -> writeReverse(w, writeTarget),
                negated ? ") != 1" : ") = 1");
    }

    private static void writeLocate(StringBuilder w, SqlWriter writeNeedle, SqlWriter writeHaystack, String rest)
            throws ConversionException {
        w.append("LOCATE(");
        writeNeedle.write();
        w.append(", ");
        writeHaystack.write();
        w.append(rest);
    }

    /**
     * Throws: {@code LENGTH} counts bytes, and there is no {@code CHAR_LENGTH} or
     * {@code CHARACTER_LENGTH} ("unsupported method: CHAR_LENGTH"). So {@code size()} of a
     * string fails, and so does {@code lastIndexOf()}, which needs the length of the string.
     */
    @Override
    public void writeStringLength(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        throw unsupported("the length of a string (LENGTH counts bytes)");
    }

    /**
     * Writes an integer literal as it is and anything else as {@code CAST(x AS INT)}:
     * {@code SUBSTRING} takes {@code INTEGER} positions, and a CEL int is a {@code LONG}
     * ("substring function expected {[STRING,INTEGER],[STRING,INTEGER,INTEGER]}, but got
     * [STRING,LONG]").
     */
    @Override
    public void writeSubstringIntArg(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        int start = w.length();
        writeExpr.write();
        String value = w.substring(start);
        if (INTEGER_LITERAL.matcher(value).matches()) {
            return;
        }
        w.setLength(start);
        w.append("CAST(").append(value).append(" AS INT)");
    }

    private static final java.util.regex.Pattern INTEGER_LITERAL = java.util.regex.Pattern.compile("-?\\d+");

    /** {@link #writeSubstringIntArg} alone: {@code CAST(x AS INT)} keeps the start in one piece. */
    @Override
    public void writeSubstringIntSubtrahend(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        writeSubstringIntArg(w, writeExpr);
    }

    /**
     * Returns true: the branches of a {@code CASE} must have one type ("All result types of CASE
     * clause must be the same, but found [LONG, INTEGER]").
     */
    @Override
    public boolean castsIndexOfOffsetSum() {
        return true;
    }

    /**
     * Writes {@code 0 - x}: a unary minus of anything but a number literal does not parse ("err
     * find condition class com.alibaba.druid.sql.ast.expr.SQLUnaryExpr").
     */
    @Override
    public void writeUnaryMinus(StringBuilder w, SqlWriter writeOperand) throws ConversionException {
        w.append("0 - ");
        writeOperand.write();
    }

    /** Returns true: {@code 0 - x} is two terms. */
    @Override
    public boolean isCompoundUnaryMinus() {
        return true;
    }

    /** Throws: OpenSearch SQL has no array values to split into. */
    @Override
    public void writeSplit(StringBuilder w, SqlWriter writeStr, SqlWriter writeDelim) throws ConversionException {
        throw unsupported("string split");
    }

    /** Throws: OpenSearch SQL has no array values to split into. */
    @Override
    public void writeSplitWithLimit(StringBuilder w, SqlWriter writeStr, SqlWriter writeDelim, long limit)
            throws ConversionException {
        throw unsupported("string split");
    }

    /** Throws: OpenSearch SQL has no array values to join. */
    @Override
    public void writeJoin(StringBuilder w, SqlWriter writeArray, SqlWriter writeDelim) throws ConversionException {
        throw unsupported("array join");
    }

    /** Throws: OpenSearch SQL has no printf-style formatting function. */
    @Override
    public void writeFormat(StringBuilder w, String formatSpec, List<SqlWriter> writeArgs) throws ConversionException {
        throw unsupported("format()");
    }

    // --- Comprehensions ---

    /**
     * Returns true: {@code EXISTS (SELECT * FROM parent.field AS x WHERE ...)} runs on the legacy
     * engine only, which rejects it over a multi-valued field, and the plugin has no {@code FROM}
     * over a literal list. A comparison of a multi-valued field with a constant matches a
     * document if any value matches, which is what {@code exists()} means.
     */
    @Override
    public boolean existsAsFieldPredicate() {
        return true;
    }

    /**
     * Writes {@code nested(list.field, list)}. The second argument names the nested field;
     * without it the plugin takes the parent of the field to be the nested field, which fails for
     * a field more than one step down.
     */
    @Override
    public void writeNestedField(StringBuilder w, SqlWriter writeField, SqlWriter writeList) throws ConversionException {
        w.append("nested(");
        writeField.write();
        w.append(", ");
        writeList.write();
        w.append(')');
    }

    /** Unreachable: {@link #existsAsFieldPredicate} is true. */
    @Override
    public void writeComprehensionExists(StringBuilder w, SqlWriter writeBody) throws ConversionException {
        throw unsupported("a comprehension as a subquery");
    }

    /** Unreachable: {@link #existsAsFieldPredicate} is true. */
    @Override
    public void writeComprehensionNotExists(StringBuilder w, SqlWriter writeBody) throws ConversionException {
        throw unsupported("a comprehension as a subquery");
    }

    /** Unreachable: {@link #existsAsFieldPredicate} is true. */
    @Override
    public void writeUnnest(StringBuilder w, SqlWriter writeSource) throws ConversionException {
        throw unsupported("a comprehension as a subquery");
    }

    /** Unreachable: {@link #supportsSubqueryExpressions} is false. */
    @Override
    public void writeArraySubqueryOpen(StringBuilder w) {
        w.append("(SELECT ");
    }

    /** Unreachable; see {@link #writeArraySubqueryOpen}. */
    @Override
    public void writeArraySubqueryExprClose(StringBuilder w) {
    }

    // --- Struct ---

    /** OpenSearch SQL has no struct constructor; only reached by unreachable map/filter output. */
    @Override
    public void writeStructOpen(StringBuilder w) {
        w.append('(');
    }

    @Override
    public void writeStructClose(StringBuilder w) {
        w.append(')');
    }

    // --- Validation ---

    /**
     * Returns 50,000: {@code index.mapping.field_name_length.limit}, the longest name of a field
     * of a mapping (cel2sql-conformance SPEC.md, "Limits", "Column names").
     */
    @Override
    public int maxIdentifierLength() {
        return OpenSearchValidation.MAX_IDENTIFIER_LENGTH;
    }

    @Override
    public void validateFieldName(String name) throws ConversionException {
        OpenSearchValidation.validateFieldName(name);
    }

    /**
     * {@inheritDoc} A loop variable is never written in OpenSearch's SQL, and meets no length
     * limit: the rules of a field name without the 50,000 of a field of a mapping.
     */
    @Override
    public void validateLoopVariableName(String name) throws ConversionException {
        OpenSearchValidation.validateFieldName(name, 0);
    }

    /**
     * {@inheritDoc} OpenSearch writes a key bare, as a segment of a dotted path, which its
     * grammar reads as an identifier, so a key meets the rules of a field name, its reserved
     * words and the 50,000 characters of {@code index.mapping.field_name_length.limit}, counted
     * for each segment.
     */
    @Override
    public void validateJSONKey(String key) throws ConversionException {
        OpenSearchValidation.validateFieldName(key);
    }

    @Override
    public Set<String> reservedKeywords() {
        return OpenSearchValidation.getReservedKeywords();
    }

    // --- Regex ---

    @Override
    public RegexResult convertRegex(String re2Pattern) throws ConversionException {
        return OpenSearchRegex.convertRE2ToOpenSearch(re2Pattern);
    }

    /** Returns true: OpenSearch SQL has a {@code REGEXP} operator. */
    @Override
    public boolean supportsRegex() {
        return true;
    }

    // --- Capabilities ---

    /** Returns false: OpenSearch has multi-valued fields, not arrays. */
    /** {@code (e) = true}, {@code (e) != false}: as on the other dialects, the literal in lower case. */
    @Override
    public void writeConditionBoolComparison(StringBuilder w, SqlWriter writeExpr, boolean value, boolean isNot)
            throws ConversionException {
        w.append('(');
        writeExpr.write();
        w.append(isNot ? ") != " : ") = ").append(value ? "true" : "false");
    }

    /**
     * {@code NOT x = v}: a {@code must_not} query, which selects a document with no value, as
     * CEL's {@code null != v} is true; {@code x != v} does not select one (SPEC.md, "NULL columns").
     */
    @Override
    public void writeNullSafeNotEquals(StringBuilder w, SqlWriter writeLHS, SqlWriter writeRHS)
            throws ConversionException {
        w.append("NOT ");
        writeLHS.write();
        w.append(" = ");
        writeRHS.write();
    }

    /**
     * {@code x IS NOT NULL AND x = v}, in the condition of a conditional only
     * ({@link #nullSafeEqualsInConditionalOnly}): the {@code CASE} runs as a script, in which
     * {@code x = v} is NULL for a missing field.
     */
    @Override
    public void writeNullSafeEquals(StringBuilder w, SqlWriter writeLHS, SqlWriter writeRHS)
            throws ConversionException {
        writeLHS.write();
        w.append(" IS NOT NULL AND ");
        writeLHS.write();
        w.append(" = ");
        writeRHS.write();
    }

    /** Under a pushed-down negation {@code x = v} and {@code NOT x = v} are each other's negation. */
    @Override
    public boolean nullSafeEqualsInConditionalOnly() {
        return true;
    }

    /** Two fields compared cannot tell a missing field from a value. */
    @Override
    public boolean supportsTwoColumnEquality() {
        return false;
    }

    /** {@code x IN (a, b)} is a terms query, and its negation {@code NOT x = a AND NOT x = b}. */
    @Override
    public boolean literalListMembershipIsNullSafe() {
        return true;
    }

    /**
     * {@code CAST(n AS LONG)}: "All result types of CASE clause must be the same, but found [LONG,
     * INTEGER]"; an int column is a {@code LONG}, an integer literal an {@code INTEGER}.
     */
    @Override
    public void writeConditionalIntLiteral(StringBuilder w, SqlWriter writeLiteral) throws ConversionException {
        w.append("CAST(");
        writeLiteral.write();
        w.append(" AS LONG)");
    }

    @Override
    public boolean supportsNativeArrays() {
        return false;
    }

    @Override
    public boolean supportsJSONB() {
        return false;
    }

    /** Returns false: OpenSearch indexes every mapped field itself and has no user-managed SQL indexes. */
    @Override
    public boolean supportsIndexAnalysis() {
        return false;
    }

    /**
     * Returns false: the plugin only allows a subquery inside an {@code EXISTS} or {@code IN}
     * predicate, never as a value, so {@code exists_one()}, {@code map()} and {@code filter()}
     * are rejected.
     */
    @Override
    public boolean supportsSubqueryExpressions() {
        return false;
    }

    // --- Index Advisor ---

    /** Always returns {@code null}: OpenSearch indexes every mapped field itself. */
    @Override
    public IndexRecommendation recommendIndex(IndexPattern pattern) {
        return null;
    }

    @Override
    public List<PatternType> supportedPatterns() {
        return List.of();
    }

    // --- SQL date and time types ---

    /**
     * {@code TIMESTAMP(date, time)} for {@code datetime(date, time)}; there is no
     * {@code AT TIME ZONE}, so {@code current_datetime(tz)} and {@code timestamp(dt, tz)} throw.
     */
    @Override
    public void writeSqlTypeFunction(StringBuilder w, String function, List<SqlWriter> args)
            throws ConversionException {
        switch (function) {
            case "datetime" -> {
                if (args.size() == 2) {
                    SqlEmitters.writeCall(w, "TIMESTAMP", args);
                } else {
                    Dialect.super.writeSqlTypeFunction(w, function, args);
                }
            }
            case "current_datetime", "timestamp" -> throw unsupported(function + "() with a time zone");
            default -> Dialect.super.writeSqlTypeFunction(w, function, args);
        }
    }

    /** A chain after a list index (SPEC.md, "JSON key chains"): OpenSearch has no list index. */
    @Override
    public void writeJSONListIndexStep(StringBuilder w, SqlWriter writeBase, long index, boolean isFinal)
            throws ConversionException {
        throw unsupported("list index");
    }

    /** False: OpenSearch has no list index. */
    @Override
    public boolean supportsJSONListIndex() {
        return false;
    }

    /** OpenSearch has no list index. */
    @Override
    public void writeJSONComputedIndexStep(StringBuilder w, SqlWriter writeBase, SqlWriter writeIndex,
                                           boolean isFinal) throws ConversionException {
        throw unsupported("list index");
    }

    /** OpenSearch has no list index. */
    @Override
    public void writeJSONListIndex(StringBuilder w, SqlWriter writeBase, List<String> path, long index)
            throws ConversionException {
        throw unsupported("list index");
    }

    /** Refused: the SQL plugin cannot resolve an {@code unsigned_long} field. */
    @Override
    public void writeJSONUint(StringBuilder w, SqlWriter writeValue) throws ConversionException {
        throw unsupported("JSON uint");
    }
}
