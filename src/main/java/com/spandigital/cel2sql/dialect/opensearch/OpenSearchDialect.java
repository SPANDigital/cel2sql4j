package com.spandigital.cel2sql.dialect.opensearch;

import com.spandigital.cel2sql.dialect.Dialect;
import com.spandigital.cel2sql.dialect.DialectName;
import com.spandigital.cel2sql.dialect.IndexAdvisor;
import com.spandigital.cel2sql.dialect.IndexPattern;
import com.spandigital.cel2sql.dialect.IndexRecommendation;
import com.spandigital.cel2sql.dialect.PatternType;
import com.spandigital.cel2sql.dialect.RegexResult;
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
 * ({@code a.b.c}) and nested fields are queried PartiQL-style, with
 * {@code EXISTS (SELECT * FROM parent.nested AS n WHERE ...)}.</p>
 *
 * <p>Features OpenSearch SQL cannot express (bytes literals, {@code split()}/{@code join()},
 * list indexing and length, {@code all()}, {@code exists_one()}, {@code map()},
 * {@code filter()}, membership in a multi-valued field, time zones) throw a
 * {@link ConversionException} whose user message is {@value #UNSUPPORTED}.</p>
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

    /** Writes {@code MOD(lhs, rhs)}, the form the conformance suite expects (as Go writes it). */
    @Override
    public void writeModulo(StringBuilder w, SqlWriter writeLHS, SqlWriter writeRHS) throws ConversionException {
        w.append("MOD(");
        writeLHS.write();
        w.append(", ");
        writeRHS.write();
        w.append(')');
    }

    /** Throws: OpenSearch has no array values to concatenate. */
    @Override
    public void writeListConcat(StringBuilder w, SqlWriter writeLHS, SqlWriter writeRHS) throws ConversionException {
        throw unsupported("list concatenation");
    }

    /**
     * Writes {@code (target REGEXP 'pattern') = 1}. The plugin's {@code REGEXP} returns an
     * integer, not a boolean, so a bare {@code REGEXP} in {@code WHERE} fails with "wrong result
     * type instead of boolean"; the comparison makes it a predicate. The pattern keeps any inline
     * {@code (?i)} flag, which the Java regex engine honours, so {@code caseInsensitive} is
     * ignored.
     */
    @Override
    public void writeRegexMatch(StringBuilder w, SqlWriter writeTarget, String pattern, boolean caseInsensitive)
            throws ConversionException {
        w.append('(');
        writeTarget.write();
        w.append(" REGEXP ");
        writeStringLiteral(w, pattern);
        w.append(") = 1");
    }

    /** Writes {@code (target REGEXP pattern) = 1} for a pattern that is not a literal. */
    @Override
    public void writeRegexMatchExpression(StringBuilder w, SqlWriter writeTarget, SqlWriter writePattern)
            throws ConversionException {
        w.append('(');
        writeTarget.write();
        w.append(" REGEXP ");
        writePattern.write();
        w.append(") = 1");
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
     * Writes nothing: the OpenSearch SQL grammar has no {@code ESCAPE} clause. {@code LIKE}
     * patterns are translated to wildcard queries, which treat a backslash-prefixed {@code %} or
     * {@code _} literally.
     */
    @Override
    public void writeLikeEscape(StringBuilder w) {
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
            default -> w.append(celTypeName.toUpperCase());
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
        validateFieldName(fieldName);
        writeBase.write();
        w.append('.').append(fieldName);
    }

    /**
     * Writes {@code base.field IS NOT NULL}. OpenSearch does not distinguish a missing field from
     * one explicitly set to null.
     */
    @Override
    public void writeJSONExistence(StringBuilder w, boolean isJSONB, String fieldName, SqlWriter writeBase)
            throws ConversionException {
        validateFieldName(fieldName);
        writeBase.write();
        w.append('.').append(fieldName).append(" IS NOT NULL");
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

    /** Writes {@code root.seg1.seg2 IS NOT NULL}. */
    @Override
    public void writeJSONExtractPath(StringBuilder w, List<String> pathSegments, SqlWriter writeRoot)
            throws ConversionException {
        for (String segment : pathSegments) {
            validateFieldName(segment);
        }
        writeRoot.write();
        for (String segment : pathSegments) {
            w.append('.').append(segment);
        }
        w.append(" IS NOT NULL");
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

    // --- String Functions ---

    /** Writes {@code LOCATE(needle, haystack) > 0}. */
    @Override
    public void writeContains(StringBuilder w, SqlWriter writeHaystack, SqlWriter writeNeedle) throws ConversionException {
        w.append("LOCATE(");
        writeNeedle.write();
        w.append(", ");
        writeHaystack.write();
        w.append(") > 0");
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
     * Writes {@code EXISTS (SELECT * FROM <body>)}, the form the plugin documents for nested
     * fields and rewrites to a nested query.
     */
    @Override
    public void writeComprehensionExists(StringBuilder w, SqlWriter writeBody) throws ConversionException {
        w.append("EXISTS (SELECT * FROM ");
        writeBody.write();
        w.append(')');
    }

    /**
     * Throws. {@code NOT EXISTS} itself is accepted, but the body of an {@code all()}
     * comprehension is {@code WHERE NOT (<predicate>)} and the plugin's nested-query handler
     * rejects {@code NOT} inside the subquery, so the form can never run.
     */
    @Override
    public void writeComprehensionNotExists(StringBuilder w, SqlWriter writeBody) throws ConversionException {
        throw unsupported("all() comprehension (NOT inside a nested subquery)");
    }

    /** Writes the source bare: a nested field is iterated as {@code parent.field AS alias}, with no table function. */
    @Override
    public void writeUnnest(StringBuilder w, SqlWriter writeSource) throws ConversionException {
        writeSource.write();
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

    /** Returns 0: OpenSearch documents no identifier length limit. */
    @Override
    public int maxIdentifierLength() {
        return OpenSearchValidation.MAX_IDENTIFIER_LENGTH;
    }

    @Override
    public void validateFieldName(String name) throws ConversionException {
        OpenSearchValidation.validateFieldName(name);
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
}
