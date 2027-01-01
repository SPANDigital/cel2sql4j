package com.spandigital.cel2sql.dialect.postgres;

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

import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * PostgreSQL dialect implementation.
 * Implements the {@link Dialect} interface for PostgreSQL-specific SQL generation.
 *
 * <p>Ported from the Go {@code dialect/postgres/postgres.go} implementation.</p>
 */
public final class PostgresDialect implements Dialect, IndexAdvisor {

    /** An optionally signed run of digits, as the converter writes an integer constant. */
    private static final Pattern INTEGER_LITERAL = Pattern.compile("-?[0-9]+");

    public PostgresDialect() {
    }

    @Override
    public DialectName name() {
        return DialectName.POSTGRESQL;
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
     * {@code '\x...'::bytea}. An untyped {@code '\x...'} is text unless something, such as a
     * comparison with a bytea, gives it a type, and {@code LENGTH} of it counts characters.
     */
    @Override
    public void writeTypedBytesLiteral(StringBuilder w, byte[] value) {
        writeBytesLiteral(w, value);
        w.append("::bytea");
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
        SqlEmitters.writeInfixRegex(w, writeTarget, caseInsensitive ? " ~* " : " ~ ", pattern, this::writeStringLiteral);
    }

    @Override
    public void writeLikeEscape(StringBuilder w) {
        w.append(" ESCAPE E'\\\\'");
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
        w.append("::numeric");
    }

    /** False: {@code EXTRACT} is {@code numeric} from PostgreSQL 14 (SPEC.md, "Integer division"). */
    /** False: {@code TRUNC(EXTRACT(EPOCH FROM d))} is numeric. */
    @Override
    public boolean durationTotalIsInteger() {
        return false;
    }

    @Override
    public boolean accessorsAreIntegers() {
        return false;
    }

    @Override
    public void writeTypeName(StringBuilder w, String celTypeName) {
        switch (celTypeName) {
            case "bool" -> w.append("BOOLEAN");
            case "bytes" -> w.append("BYTEA");
            case "double" -> w.append("DOUBLE PRECISION");
            case "int" -> w.append("BIGINT");
            case "string" -> w.append("TEXT");
            case "uint" -> w.append("BIGINT");
            default -> w.append(celTypeName.toUpperCase(java.util.Locale.ROOT));
        }
    }

    /**
     * PostgreSQL casts boolean to integer but not to bigint ("cannot cast type boolean to
     * bigint"), so {@code int(bool)} is {@code CAST(expr AS INTEGER)}. The result is 0 or 1,
     * and compares and combines with bigint values as usual.
     */
    @Override
    public void writeBoolToIntCast(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        w.append("CAST(");
        writeExpr.write();
        w.append(" AS INTEGER)");
    }

    @Override
    public void writeEpochExtract(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        w.append("EXTRACT(EPOCH FROM ");
        writeExpr.write();
        w.append(")::bigint");
    }

    @Override
    public void writeTimestampCast(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        w.append("CAST(");
        writeExpr.write();
        w.append(" AS TIMESTAMP WITH TIME ZONE)");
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
        w.append("ARRAY[");
    }

    @Override
    public void writeArrayLiteralClose(StringBuilder w) {
        w.append(']');
    }

    @Override
    public void writeArrayLength(StringBuilder w, int dimension, SqlWriter writeExpr) throws ConversionException {
        w.append("COALESCE(ARRAY_LENGTH(");
        writeExpr.write();
        w.append(", ").append(dimension).append("), 0)");
    }

    /**
     * {@code COALESCE(ARRAY_LENGTH(x, 1), CARDINALITY(x))}: the first dimension, where
     * {@code CARDINALITY} counts every scalar of a multidimensional array; 0 for an empty
     * array, whose {@code ARRAY_LENGTH} is NULL; NULL for a NULL array.
     */
    @Override
    public void writeNestedListLength(StringBuilder w, SqlWriter writeList) throws ConversionException {
        w.append("COALESCE(ARRAY_LENGTH(");
        writeList.write();
        w.append(", 1), CARDINALITY(");
        writeList.write();
        w.append("))");
    }

    /** {@code CARDINALITY(x)}: 0 for an empty array, where {@code ARRAY_LENGTH(x, 1)} is NULL; no {@code COALESCE}. */
    @Override
    public void writeSplitLength(StringBuilder w, SqlWriter writeSplit) throws ConversionException {
        w.append("CARDINALITY(");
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

    /** {@code ARRAY[1, 2, 3][1]} does not parse: anything but a column is parenthesized. */
    @Override
    public boolean parenthesizesListIndexOperand() {
        return true;
    }

    /** {@code '{}'}: an untyped literal that takes the array type of the other branches. */
    @Override
    public void writeEmptyBranchArray(StringBuilder w) {
        w.append("'{}'");
    }

    @Override
    public void writeEmptyTypedArray(StringBuilder w, String typeName) {
        w.append("ARRAY[]::").append(typeName).append("[]");
    }

    // --- JSON ---

    @Override
    public void writeJSONFieldAccess(StringBuilder w, SqlWriter writeBase, String fieldName, boolean isFinal) throws ConversionException {
        SqlEmitters.writeArrowJsonAccess(w, writeBase, fieldName, isFinal, PostgresDialect::escapeJSONFieldName);
    }

    /**
     * The arrow chain, a list index that is the last step of the path, or that another index
     * follows, read only where the list it indexes is an array, on {@code jsonb}:
     * {@code CASE WHEN jsonb_typeof(doc->'labels') = 'array' THEN doc->'labels'->>0 END}.
     * {@code ->} and {@code ->>} of {@code jsonb} with an integer read a scalar as a list of one
     * ({@code '"x"'::jsonb->>0} is {@code x}), where CEL fails; a key after the index finds
     * nothing in a scalar, and {@code ->} of {@code json} gives NULL for a scalar, so neither
     * takes a test (cel2sql-conformance SPEC.md, "JSON key chains", "An index reads only a list").
     */
    @Override
    public void writeJSONPathAccess(StringBuilder w, SqlWriter writeBase, List<String> path, boolean isFinal)
            throws ConversionException {
        if (!Dialect.isJSONBPath(path) || !writeArrayTests(w, writeBase, path, true)) {
            Dialect.super.writeJSONPathAccess(w, writeBase, path, isFinal);
            return;
        }
        w.append("CASE WHEN ");
        writeArrayTests(w, writeBase, path, false);
        w.append(" THEN ");
        Dialect.super.writeJSONPathAccess(w, writeBase, path, isFinal);
        w.append(" END");
    }

    /**
     * Writes {@code jsonb_typeof(<list>) = 'array'}, joined by {@code AND}, for each list index of
     * {@code path} that is its last step or that another index follows, and answers whether there
     * was one; {@code dryRun} writes nothing.
     */
    private boolean writeArrayTests(StringBuilder w, SqlWriter writeBase, List<String> path, boolean dryRun)
            throws ConversionException {
        boolean any = false;
        for (int i = 0; i < path.size(); i++) {
            if (!Dialect.isJSONListIndexStep(path, i)
                    || (i < path.size() - 1 && !Dialect.isJSONListIndexStep(path, i + 1))) {
                continue;
            }
            if (!dryRun) {
                if (any) {
                    w.append(" AND ");
                }
                w.append("jsonb_typeof(");
                if (i == 0) {
                    writeBase.write();
                } else {
                    Dialect.super.writeJSONPathAccess(w, writeBase, JSONPath.of(path).subList(0, i), false);
                }
                w.append(") = 'array'");
            }
            any = true;
        }
        return any;
    }

    /**
     * {@code ->>} and {@code ||} have the same precedence and associate to the left, so a JSON
     * access that is the right operand of {@code ||} is parenthesized:
     * {@code 'x' || (page->>'title')}, not {@code ('x' || page)->>'title'}.
     */
    @Override
    public void writeJSONConcatOperand(StringBuilder w, SqlWriter writeBase, List<String> path, boolean isFinal,
                                       boolean leftOperand) throws ConversionException {
        if (leftOperand) {
            writeJSONPathAccess(w, writeBase, path, isFinal);
            return;
        }
        w.append('(');
        writeJSONPathAccess(w, writeBase, path, isFinal);
        w.append(')');
    }

    @Override
    public void writeJSONListIndexConcatOperand(StringBuilder w, SqlWriter writeElement, boolean leftOperand)
            throws ConversionException {
        if (leftOperand) {
            writeElement.write();
            return;
        }
        w.append('(');
        writeElement.write();
        w.append(')');
    }

    @Override
    public void writeJSONExistence(StringBuilder w, boolean isJSONB, String fieldName, SqlWriter writeBase) throws ConversionException {
        writeBase.write();
        String escapedField = escapeJSONFieldName(fieldName);
        if (isJSONB) {
            w.append(" ? '").append(escapedField).append('\'');
        } else {
            w.append("->'").append(escapedField).append("' IS NOT NULL");
        }
    }

    /**
     * {@code x->'k' IS NOT NULL} on {@code jsonb} as on {@code json}: {@code ->} gives NULL where
     * {@code x} is not an object and the JSON value null for a key whose value is null, where
     * {@code x ? 'k'} is true of a list holding the string {@code k} and of that string
     * (cel2sql-conformance SPEC.md, "JSON key chains", "has() where CEL fails").
     */
    @Override
    public void writeJSONKeyPresence(StringBuilder w, boolean isJSONB, String fieldName, SqlWriter writeBase)
            throws ConversionException {
        writeBase.write();
        w.append("->'").append(escapeJSONFieldName(fieldName)).append("' IS NOT NULL");
    }

    @Override
    public void writeJSONArrayElements(StringBuilder w, boolean isJSONB, boolean asText, SqlWriter writeExpr) throws ConversionException {
        if (isJSONB) {
            w.append(asText ? "jsonb_array_elements_text(" : "jsonb_array_elements(");
        } else {
            w.append(asText ? "json_array_elements_text(" : "json_array_elements(");
        }
        writeExpr.write();
        w.append(')');
    }

    /** The length of an empty JSON array is 0; a missing list stays NULL. */
    @Override
    public void writeJSONArrayLength(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        w.append("jsonb_array_length(");
        writeExpr.write();
        w.append(')');
    }

    /** {@code jsonb_array_length}, or {@code json_array_length} for a {@code json} value. */
    @Override
    public void writeJSONArrayLength(StringBuilder w, boolean isJSONB, SqlWriter writeExpr)
            throws ConversionException {
        w.append(isJSONB ? "jsonb_array_length(" : "json_array_length(");
        writeExpr.write();
        w.append(')');
    }

    /** {@code jsonb_typeof(x->'k') = 'null'}, {@code json_typeof} for a {@code json} value. */
    @Override
    public void writeJSONNullTest(StringBuilder w, SqlWriter writeBase, List<String> path, boolean isJSONB)
            throws ConversionException {
        w.append(isJSONB ? "jsonb_typeof(" : "json_typeof(");
        writeJSONPathAccess(w, writeBase, Dialect.jsonPathOf(path, isJSONB), false);
        w.append(") = 'null'");
    }

    /**
     * {@code jsonb_typeof(x->'a') = 'object'}, {@code json_typeof} for a {@code json} value. The
     * parent is read unguarded, {@code jsonb_typeof(tree->'rows'->0)}: a scalar read as a list of
     * one is no object.
     */
    @Override
    public void writeJSONObjectTest(StringBuilder w, SqlWriter writeBase, List<String> parentPath, boolean isJSONB)
            throws ConversionException {
        w.append(isJSONB ? "jsonb_typeof(" : "json_typeof(");
        if (parentPath.isEmpty()) {
            writeBase.write();
        } else {
            Dialect.super.writeJSONPathAccess(w, writeBase, parentPath, false);
        }
        w.append(") = 'object'");
    }

    /**
     * {@code CASE jsonb_typeof(X) WHEN 'array' THEN 'q' = ANY(ARRAY(SELECT jsonb_array_elements_text(X)))
     * WHEN 'object' THEN X->'q' IS NOT NULL END}, the {@code json_} functions for a {@code json}
     * column: the key is a value, {@code X->'a.b'}, never a path.
     */
    @Override
    public void writeDynJSONMembership(StringBuilder w, SqlWriter writeElem, SqlWriter writeRoot, List<String> path,
                                       boolean coalesce, boolean objectOnly) throws ConversionException {
        boolean jsonb = Dialect.isJSONBPath(path);
        SqlWriter x = () -> writeJSONValueAt(w, writeRoot, path);
        Dialect.writeJSONTypeMembershipCase(w, () -> {
            w.append(jsonb ? "jsonb_typeof(" : "json_typeof(");
            x.write();
            w.append(')');
        }, "array", "object", () -> {
            writeElem.write();
            w.append(" = ANY(ARRAY(SELECT ").append(jsonb ? "jsonb_array_elements_text(" : "json_array_elements_text(");
            x.write();
            w.append(")))");
        }, () -> {
            x.write();
            w.append("->");
            writeKeyOperand(w, writeElem);
            w.append(" IS NOT NULL");
        }, coalesce, objectOnly);
    }

    /** A literal, a bound parameter or a name: an operand of {@code ->} as it is. */
    private static final java.util.regex.Pattern SIMPLE_KEY = java.util.regex.Pattern.compile(
            "'(?:[^']|'')*'|\\$\\d+|[A-Za-z_][A-Za-z0-9_]*(?:\\.[A-Za-z_][A-Za-z0-9_]*)*");

    /**
     * Writes the key of {@code X->key}: in parentheses unless it is a literal, a bound parameter
     * or a name, as {@code ->} binds more tightly than {@code ||}: {@code page->(name || 'x')}, where
     * {@code page->name || 'x'} would be {@code (page->name) || 'x'}.
     */
    private static void writeKeyOperand(StringBuilder w, SqlWriter writeElem) throws ConversionException {
        int start = w.length();
        writeElem.write();
        if (!SIMPLE_KEY.matcher(w.subSequence(start, w.length())).matches()) {
            w.insert(start, '(').append(')');
        }
    }

    /** {@code jsonb_typeof(NULL) = 'null'}, {@code json_typeof} for a {@code json} value. */
    @Override
    public void writeJSONNullTestOf(StringBuilder w, SqlWriter writeJSON, boolean isJSONB)
            throws ConversionException {
        w.append(isJSONB ? "jsonb_typeof(" : "json_typeof(");
        writeJSON.write();
        w.append(") = 'null'");
    }

    /** {@code CAST(i AS INTEGER)}: {@code ->} of {@code jsonb} takes an int4, and has no {@code jsonb -> bigint}. */
    @Override
    public void writeComputedIntIndexValue(StringBuilder w, SqlWriter writeValue) throws ConversionException {
        w.append("CAST(");
        writeValue.write();
        w.append(" AS INTEGER)");
    }

    /** {@code jsonb_typeof(tree->'n') = 'number'}, {@code json_typeof} for a {@code json} value. */
    @Override
    public void writeJSONIndexNumberTest(StringBuilder w, SqlWriter writeBase, List<String> path)
            throws ConversionException {
        w.append(Dialect.isJSONBPath(path) ? "jsonb_typeof(" : "json_typeof(");
        writeJSONPathAccess(w, writeBase, path, false);
        w.append(") = 'number'");
    }

    @Override
    public void writeJSONExtractPath(StringBuilder w, List<String> pathSegments, SqlWriter writeRoot) throws ConversionException {
        // Not jsonb_extract_path_text: it gives SQL NULL for a key whose value is JSON null,
        // and such a key is present. jsonb_extract_path gives the JSON value null.
        w.append("jsonb_extract_path(");
        writeRoot.write();
        for (String segment : pathSegments) {
            w.append(", '").append(escapeJSONFieldName(segment)).append('\'');
        }
        w.append(") IS NOT NULL");
    }

    /**
     * On {@code jsonb}, {@link #writeJSONExtractPath(StringBuilder, List, SqlWriter)}. {@code json}
     * has no {@code jsonb_extract_path} ("function jsonb_extract_path(json, ...) does not exist"),
     * so on it the path is a chain of {@code ->}, {@code x->'a'->'b' IS NOT NULL}: {@code ->} gives
     * the JSON value null for a key whose value is null, which is present.
     */
    @Override
    public void writeJSONExtractPath(StringBuilder w, boolean isJSONB, List<String> pathSegments,
                                     SqlWriter writeRoot) throws ConversionException {
        // jsonb_extract_path reads a list index '0' as a key of an object too, so a path with
        // one is the chain of ->, whose integer step reads only an array (SPEC.md, "JSON key
        // chains", "A chain after a list index").
        if (isJSONB && !Dialect.hasJSONListIndexStep(pathSegments)) {
            writeJSONExtractPath(w, pathSegments, writeRoot);
            return;
        }
        writeRoot.write();
        for (int i = 0; i < pathSegments.size(); i++) {
            SqlWriter computed = Dialect.computedJSONListIndex(pathSegments, i);
            if (computed != null) {
                w.append("->(");
                computed.write();
                w.append(')');
            } else if (Dialect.isJSONListIndexStep(pathSegments, i)) {
                w.append("->").append(pathSegments.get(i));
            } else {
                w.append("->'").append(escapeJSONFieldName(pathSegments.get(i))).append('\'');
            }
        }
        w.append(" IS NOT NULL");
    }

    @Override
    public void writeJSONArrayMembership(StringBuilder w, String jsonFunc, SqlWriter writeElem, SqlWriter writeArray) throws ConversionException {
        writeElem.write();
        w.append(" = ANY(ARRAY(SELECT ").append(jsonFunc).append('(');
        writeArray.write();
        w.append(")))");
    }

    @Override
    public void writeNestedJSONArrayMembership(StringBuilder w, SqlWriter writeElem, SqlWriter writeArray) throws ConversionException {
        writeElem.write();
        w.append(" = ANY(ARRAY(SELECT jsonb_array_elements_text(");
        writeArray.write();
        w.append(")))");
    }

    // --- Timestamps ---

    @Override
    public void writeDuration(StringBuilder w, long value, String unit) {
        // PostgreSQL requires the quantity and unit to be quoted. The unquoted
        // form INTERVAL 1 HOUR, which MySQL and others accept, is a syntax error.
        w.append("INTERVAL '").append(value).append(' ').append(unit).append('\'');
    }

    /**
     * Writes a PostgreSQL interval from a quantity and a unit.
     *
     * <p>PostgreSQL has no {@code INTERVAL expr UNIT} form. A whole-number
     * quantity is written as {@code INTERVAL 'n UNIT'}; any other expression is
     * multiplied by a one-unit interval, {@code (expr) * INTERVAL '1 UNIT'}.</p>
     */
    @Override
    public void writeInterval(StringBuilder w, SqlWriter writeValue, String unit) throws ConversionException {
        int start = w.length();
        writeValue.write();
        String quantity = w.substring(start);
        w.setLength(start);
        if (INTEGER_LITERAL.matcher(quantity).matches()) {
            w.append("INTERVAL '").append(quantity).append(' ').append(unit).append('\'');
        } else {
            w.append('(').append(quantity).append(") * INTERVAL '1 ").append(unit).append('\'');
        }
    }

    /** Only {@code FLOOR(EXTRACT(MILLISECONDS FROM x)) % 1000} has an operator at its top level. */
    @Override
    public boolean isCompoundExtract(String part) {
        return "MILLISECOND".equals(part);
    }

    @Override
    public void writeExtract(StringBuilder w, String part, SqlWriter writeExpr, SqlWriter writeTZ) throws ConversionException {
        switch (part) {
            // EXTRACT(SECOND ...) keeps the fraction of a second: 7.123.
            case "SECOND" -> {
                w.append("FLOOR(");
                SqlEmitters.writeStandardExtract(w, "SECOND", writeExpr, writeTZ);
                w.append(')');
            }
            // EXTRACT(MILLISECONDS ...) is the seconds and their fraction, in milliseconds: 7123.
            case "MILLISECOND" -> {
                w.append("FLOOR(");
                SqlEmitters.writeStandardExtract(w, "MILLISECONDS", writeExpr, writeTZ);
                w.append(") % 1000");
            }
            // EXTRACT(DOW ...) is 0 for Sunday, as in CEL.
            default -> SqlEmitters.writeStandardExtract(w, part, writeExpr, writeTZ);
        }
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
        w.append("POSITION(");
        writeNeedle.write();
        w.append(" IN ");
        writeHaystack.write();
        w.append(") > 0");
    }

    /**
     * Writes a start or a length of {@code SUBSTRING}, which PostgreSQL declares only for
     * {@code integer}: {@code SUBSTRING(text, bigint)} does not exist, and bigint does not
     * convert to integer implicitly. An integer literal is written as it is; anything else (a
     * bound parameter, which JDBC's {@code setLong} sends as bigint, a BIGINT column, an
     * expression over either) is cast, {@code CAST(x AS INTEGER)}. A value beyond the integer
     * range fails with "integer out of range", where CEL would fail on an index beyond the string.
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
        w.append("CAST(").append(value).append(" AS INTEGER)");
    }

    /** {@link #writeSubstringIntArg} alone: {@code CAST(x AS INTEGER)} keeps the start in one piece. */
    @Override
    public void writeSubstringIntSubtrahend(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        writeSubstringIntArg(w, writeExpr);
    }

    /**
     * {@code regexp_split_to_array(s, '***=' || d)} (cel2sql-conformance SPEC.md, "Splitting a
     * string"): the director {@code ***=} makes the rest of the pattern a literal string, and the
     * split then agrees with CEL where {@code STRING_TO_ARRAY} does not ({@code ""} splits to
     * {@code {""}}, an empty delimiter into characters). The delimiter is concatenated, not
     * folded into the pattern, so that it is written and bound as it is elsewhere.
     */
    @Override
    public void writeSplit(StringBuilder w, SqlWriter writeStr, SqlWriter writeDelim) throws ConversionException {
        w.append("regexp_split_to_array(");
        writeStr.write();
        w.append(", '***=' || ");
        writeDelim.write();
        w.append(')');
    }

    /**
     * {@code CASE WHEN CARDINALITY(A) > n THEN (A)[1:n-1] || ARRAY_TO_STRING((A)[n:], d) ELSE A END}:
     * where the split has more than {@code n} pieces, the first {@code n - 1} and the rest joined
     * back together with the delimiter ({@code text[] || text} appends an element).
     */
    @Override
    public void writeSplitWithLimit(StringBuilder w, SqlWriter writeStr, SqlWriter writeDelim, long limit) throws ConversionException {
        w.append("CASE WHEN CARDINALITY(");
        writeSplit(w, writeStr, writeDelim);
        w.append(") > ").append(limit).append(" THEN (");
        writeSplit(w, writeStr, writeDelim);
        w.append(")[1:").append(limit - 1).append("] || ARRAY_TO_STRING((");
        writeSplit(w, writeStr, writeDelim);
        w.append(")[").append(limit).append(":], ");
        writeDelim.write();
        w.append(") ELSE ");
        writeSplit(w, writeStr, writeDelim);
        w.append(" END");
    }

    @Override
    public void writeJoin(StringBuilder w, SqlWriter writeArray, SqlWriter writeDelim) throws ConversionException {
        SqlEmitters.writeArrayJoin(w, "ARRAY_TO_STRING", writeArray, writeDelim, true);
    }

    @Override
    public void writeFormat(StringBuilder w, String formatSpec, java.util.List<com.spandigital.cel2sql.dialect.SqlWriter> writeArgs) throws ConversionException {
        // PostgreSQL's FORMAT() supports only %s (and %I/%L for identifiers/literals).
        // Coerce CEL's %d/%f to %s so numeric args print correctly via implicit casting.
        String pgSpec = formatSpec.replaceAll("%[df]", "%s");
        w.append("FORMAT(");
        writeStringLiteral(w, pgSpec);
        for (com.spandigital.cel2sql.dialect.SqlWriter arg : writeArgs) {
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
        // No-op for PostgreSQL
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

    /** {@inheritDoc} NAMEDATALEN - 1, in bytes; a CEL identifier is ASCII. */
    @Override
    public int maxGeneratedNameLength() {
        return 63;
    }

    @Override
    public int maxIdentifierLength() {
        return PostgresValidation.MAX_IDENTIFIER_LENGTH;
    }

    @Override
    public void validateFieldName(String name) throws ConversionException {
        PostgresValidation.validateFieldName(name);
    }

    @Override
    public Set<String> reservedKeywords() {
        return PostgresValidation.getReservedKeywords();
    }

    // --- Regex ---

    @Override
    public RegexResult convertRegex(String re2Pattern) throws ConversionException {
        return PostgresRegex.convertRE2ToPOSIX(re2Pattern);
    }

    @Override
    public boolean supportsRegex() {
        return true;
    }

    // --- Capabilities ---

    /** {@code x = ANY(...)} is NULL for a list that holds a NULL and not {@code x} (SPEC.md, "NULL columns"). */
    @Override
    public boolean jsonArrayMembershipNeedsCoalesce() {
        return true;
    }

    @Override
    public boolean supportsNativeArrays() {
        return true;
    }

    @Override
    public boolean supportsJSONB() {
        return true;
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
                    String.format("CREATE INDEX idx_%s_btree ON %s (%s);", safeName, table, col),
                    String.format("Comparison operations on '%s' benefit from B-tree index for efficient range queries and equality checks", col));
            case JSON_ACCESS -> new IndexRecommendation(col, "GIN",
                    String.format("CREATE INDEX idx_%s_gin ON %s USING GIN (%s);", safeName, table, col),
                    String.format("JSON path operations on '%s' benefit from GIN index for efficient nested field access", col));
            case REGEX_MATCH -> new IndexRecommendation(col, "GIN",
                    String.format("CREATE INDEX idx_%s_gin_trgm ON %s USING GIN (%s gin_trgm_ops);", safeName, table, col),
                    String.format("Regex matching on '%s' benefits from GIN index with pg_trgm extension for pattern matching", col));
            case ARRAY_MEMBERSHIP -> new IndexRecommendation(col, "GIN",
                    String.format("CREATE INDEX idx_%s_gin ON %s USING GIN (%s);", safeName, table, col),
                    String.format("Array membership tests on '%s' benefit from GIN index for efficient element lookups", col));
            case ARRAY_COMPREHENSION -> new IndexRecommendation(col, "GIN",
                    String.format("CREATE INDEX idx_%s_gin ON %s USING GIN (%s);", safeName, table, col),
                    String.format("Array comprehension on '%s' benefits from GIN index for efficient array operations", col));
            case JSON_ARRAY_COMPREHENSION -> new IndexRecommendation(col, "GIN",
                    String.format("CREATE INDEX idx_%s_gin ON %s USING GIN (%s);", safeName, table, col),
                    String.format("JSONB array comprehension on '%s' benefits from GIN index for efficient array element access", col));
        };
    }

    @Override
    public List<PatternType> supportedPatterns() {
        return List.of(
                PatternType.COMPARISON, PatternType.JSON_ACCESS, PatternType.REGEX_MATCH,
                PatternType.ARRAY_MEMBERSHIP, PatternType.ARRAY_COMPREHENSION, PatternType.JSON_ARRAY_COMPREHENSION
        );
    }

    // --- Internal helpers ---

    private static String escapeJSONFieldName(String fieldName) {
        return fieldName.replace("'", "''");
    }

    private static String sanitizeIndexName(String column) {
        String sanitized = column.replace(".", "_").replace(" ", "_").replace("-", "_");
        return sanitized.length() > 50 ? sanitized.substring(0, 50) : sanitized;
    }

    /** Null: {@code DIV(a, b)} of two {@code NUMERIC}s truncates toward zero (16 and 17). */
    @Override
    public String jsonUintDivisionOperator() {
        return null;
    }

    /** True: {@code ||} takes a NULL array as an empty one. */
    @Override
    public boolean concatenationTakesNullAsEmpty() {
        return true;
    }

    /** {@code ARRAY(SELECT jsonb_array_elements_text(x))}: PostgreSQL has no {@code jsonb || text[]}. */
    @Override
    public void writeJSONArrayInConcat(StringBuilder w, SqlWriter writeArray, boolean isJSONB)
            throws ConversionException {
        w.append("ARRAY(SELECT ");
        writeJSONArrayElements(w, isJSONB, true, writeArray);
        w.append(')');
    }

    /** {@code CAST(ARRAY(SELECT jsonb_array_elements_text(x)) AS BIGINT[])}, {@code DOUBLE PRECISION[]}. */
    @Override
    public void writeTypedJSONArray(StringBuilder w, SqlWriter writeArray, boolean isJSONB, String elemType)
            throws ConversionException {
        w.append("CAST(");
        writeJSONArrayInConcat(w, writeArray, isJSONB);
        w.append(" AS ").append("DOUBLE".equals(elemType) ? "DOUBLE PRECISION" : elemType).append("[])");
    }

    /** True: a JSON list of numbers is a native array of its type (SPEC.md, "JSON lists"). */
    @Override
    public boolean supportsTypedJSONArrays() {
        return true;
    }

    /** True: {@code jsonb_array_elements_text(x) AS page(page)} (SPEC.md, "JSON lists"). */
    @Override
    public boolean namesJSONElementColumn() {
        return true;
    }
}
