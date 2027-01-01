package com.spandigital.cel2sql.dialect.spark;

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
 * Apache Spark SQL dialect implementation.
 *
 * <p>Ported from the Go {@code dialect/spark/dialect.go} implementation. Spark
 * runs on the JVM and uses {@code java.util.regex.Pattern}, so the regex
 * translator is mostly a passthrough. Spark has no separate JSONB type — JSON
 * fields are accessed via {@code get_json_object}; arrays use the native
 * {@code ARRAY<T>} type with {@code array_contains} / {@code size}, and comprehensions are
 * the higher-order functions {@code exists} / {@code forall} / {@code filter} / {@code transform}.</p>
 *
 * <p>Spark implements {@link IndexAdvisor} but always returns {@code null}: indexing
 * on Spark is storage-layer-specific (Delta Z-order vs Iceberg sort vs plain Parquet)
 * and not portable as a single set of SQL recommendations. Implementing the interface
 * (rather than omitting it) prevents {@link com.spandigital.cel2sql.Cel2Sql#analyzeQuery}
 * from silently falling back to Postgres recommendations.</p>
 */
public final class SparkDialect implements Dialect, IndexAdvisor {

    public SparkDialect() {
    }

    @Override
    public DialectName name() {
        return DialectName.SPARK;
    }

    // --- Literals ---

    @Override
    public void writeStringLiteral(StringBuilder w, String value) {
        w.append('\'').append(escapeStringLiteral(value)).append('\'');
    }

    /**
     * Escapes a value for use inside a single-quoted Spark SQL string literal.
     *
     * <p>Spark SQL treats a backslash inside a quoted string as an escape
     * character unless {@code spark.sql.parser.escapedStringLiterals} is set,
     * which it is not by default. The quote is written with a backslash and not
     * by doubling it, because before Spark 4.1 two adjacent quotes end one
     * literal and begin another. A value ending in a backslash would otherwise
     * swallow the quote that follows it and let the rest of the value run on as
     * SQL, so backslashes are doubled before the quote itself is escaped.</p>
     */
    static String escapeStringLiteral(String value) {
        return value.replace("\\", "\\\\").replace("'", "\\'");
    }

    @Override
    public void writeBytesLiteral(StringBuilder w, byte[] value) {
        w.append("X'");
        w.append(HexFormat.of().withUpperCase().formatHex(value));
        w.append('\'');
    }

    /**
     * Writes a positional placeholder ({@code ?}). Spark JDBC uses positional
     * parameters, so the index argument is unused (the converter relies on
     * parameter list order to correlate values).
     */
    @Override
    public void writeParamPlaceholder(StringBuilder w, int paramIndex) {
        w.append('?');
    }

    // --- Operators ---

    @Override
    public void writeStringConcat(StringBuilder w, SqlWriter writeLHS, SqlWriter writeRHS) throws ConversionException {
        // concat() works in all Spark versions; the || operator was added in 3.0+.
        w.append("concat(");
        writeLHS.write();
        w.append(", ");
        writeRHS.write();
        w.append(')');
    }

    @Override
    public void writeRegexMatch(StringBuilder w, SqlWriter writeTarget, String pattern, boolean caseInsensitive) throws ConversionException {
        // Spark regex uses Java pattern syntax; (?i) inline flag is honoured by the
        // engine, so caseInsensitive is folded into the pattern by SparkRegex.
        SqlEmitters.writeInfixRegex(w, writeTarget, " RLIKE ", pattern, this::writeStringLiteral);
    }

    @Override
    public void writeRegexMatchExpression(StringBuilder w, SqlWriter writeTarget, SqlWriter writePattern)
            throws ConversionException {
        writeTarget.write();
        w.append(" RLIKE ");
        writePattern.write();
    }

    @Override
    public void writeLikeEscape(StringBuilder w) {
        w.append(" ESCAPE '\\\\'");
    }

    @Override
    public void writeArrayMembership(StringBuilder w, SqlWriter writeElem, SqlWriter writeArray) throws ConversionException {
        w.append("array_contains(");
        writeArray.write();
        w.append(", ");
        writeElem.write();
        w.append(')');
    }

    // --- Type Casting ---

    @Override
    public void writeCastToNumeric(StringBuilder w) {
        // Spark has no postfix `::TYPE` cast; arithmetic coercion `+ 0` works
        // (same trick MySQL/SQLite use), forcing string→number coercion.
        w.append(" + 0");
    }

    @Override
    public void writeTypeName(StringBuilder w, String celTypeName) {
        switch (celTypeName) {
            case "bool" -> w.append("BOOLEAN");
            case "bytes" -> w.append("BINARY");
            case "double" -> w.append("DOUBLE");
            case "int" -> w.append("BIGINT");
            case "string" -> w.append("STRING");
            case "uint" -> w.append("BIGINT");
            default -> w.append(celTypeName.toUpperCase(java.util.Locale.ROOT));
        }
    }

    @Override
    public void writeEpochExtract(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        w.append("UNIX_TIMESTAMP(");
        writeExpr.write();
        w.append(')');
    }

    /** {@code div}, which truncates with and without ANSI mode; {@code /} gives a {@code DOUBLE} (SPEC.md, "Integer division"). */
    @Override
    public String intDivisionOperator() {
        return "div";
    }

    @Override
    public void writeTimestampCast(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        w.append("CAST(");
        writeExpr.write();
        w.append(" AS TIMESTAMP)");
    }

    // --- Arrays ---

    @Override
    public void writeArrayLiteralOpen(StringBuilder w) {
        w.append("array(");
    }

    @Override
    public void writeArrayLiteralClose(StringBuilder w) {
        w.append(')');
    }

    @Override
    public void writeArrayLength(StringBuilder w, int dimension, SqlWriter writeExpr) throws ConversionException {
        if (dimension > 1) {
            throw ConversionException.of("Unsupported feature",
                    "Spark dialect does not support multi-dimensional array length (dimension=" + dimension + ")");
        }
        // array_size(NULL) is NULL whatever the settings (size(NULL) is -1 without ANSI mode),
        // as CEL fails on size(null): no COALESCE, as on the other Spark length paths. The
        // list here is computed (a conditional, a literal), and may be NULL.
        w.append("array_size(");
        writeExpr.write();
        w.append(')');
    }

    /**
     * {@code array_size(x)}, without the {@code COALESCE} of a stored array's length: the split of
     * a NULL string is NULL. Every list length on Spark is {@code array_size()} (Spark 3.3 or
     * later), NULL for a NULL array whatever the settings, where {@code size()} is -1 without ANSI
     * mode (cel2sql-conformance SPEC.md, "NULL list columns").
     */
    @Override
    public void writeSplitLength(StringBuilder w, SqlWriter writeSplit) throws ConversionException {
        w.append("array_size(");
        writeSplit.write();
        w.append(')');
    }

    /**
     * {@code get(L, i)}, from Spark 3.4: it counts from 0 and is NULL past the end with and
     * without ANSI mode, where {@code L[i]} fails the whole query under ANSI mode
     * (cel2sql-conformance SPEC.md, "Computed list indexes").
     */
    @Override
    public void writeListIndex(StringBuilder w, SqlWriter writeArray, SqlWriter writeIndex) throws ConversionException {
        w.append("get(");
        writeArray.write();
        w.append(", ");
        writeIndex.write();
        w.append(')');
    }

    /** {@code get(L, i)}, as {@link #writeListIndex}. */
    @Override
    public void writeListIndexConst(StringBuilder w, SqlWriter writeArray, long index) throws ConversionException {
        w.append("get(");
        writeArray.write();
        w.append(", ").append(index).append(')');
    }

    @Override
    public void writeEmptyTypedArray(StringBuilder w, String typeName) {
        w.append("CAST(array() AS ARRAY<").append(sparkTypeName(typeName)).append(">)");
    }

    // --- JSON ---

    @Override
    public void writeJSONFieldAccess(StringBuilder w, SqlWriter writeBase, String fieldName, boolean isFinal) throws ConversionException {
        validateJSONKey(fieldName); // a step of a $ path has room only for a plain name
        // Spark's get_json_object always returns a string; the same function is used
        // for both intermediate and final access (Spark has no JSON_QUERY equivalent).
        w.append("get_json_object(");
        writeBase.write();
        w.append(", '$.").append(escapeJSONFieldName(fieldName)).append("')");
    }

    /**
     * A path of several keys is one path, {@code get_json_object(x, '$.a.b')} (cel2sql-conformance
     * SPEC.md, "JSON lists"): nested, the outer call reads the inner one's JSON string as JSON, so
     * a field under a string would be found where CEL fails.
     */
    @Override
    public void writeJSONPathAccess(StringBuilder w, SqlWriter writeBase, List<String> path, boolean isFinal)
            throws ConversionException {
        if (path.isEmpty()) {
            throw new IllegalArgumentException("a JSON path needs at least one key");
        }
        w.append("get_json_object(");
        writeBase.write();
        w.append(", ");
        writePathString(w, path);
        w.append(')');
    }

    /**
     * {@code array_contains(json_object_keys(x), 'k')}: {@code json_object_keys} lists the keys of
     * the outermost object, a key whose value is JSON null among them, so the test tells such a key
     * from a missing one, where {@code get_json_object(x, '$.k') IS NOT NULL} is false for both
     * (cel2sql-conformance SPEC.md, "has() on BigQuery and Spark").
     */
    @Override
    public void writeJSONExistence(StringBuilder w, boolean isJSONB, String fieldName, SqlWriter writeBase) throws ConversionException {
        w.append("array_contains(json_object_keys(");
        writeBase.write();
        w.append("), '").append(escapeJSONFieldName(fieldName)).append("')");
    }

    @Override
    public void writeJSONArrayElements(StringBuilder w, boolean isJSONB, boolean asText, SqlWriter writeExpr) throws ConversionException {
        // Element type is fixed to STRING; numeric comparisons coerce via writeCastToNumeric.
        w.append("EXPLODE(");
        writeJSONArrayValue(w, writeExpr);
        w.append(')');
    }

    /** {@code from_json(x, 'ARRAY<STRING>')}: the elements as text, NULL for a NULL or missing list. */
    @Override
    public void writeJSONArrayValue(StringBuilder w, SqlWriter writeArray) throws ConversionException {
        w.append("from_json(");
        writeArray.write();
        w.append(", 'ARRAY<STRING>')");
    }

    @Override
    public void writeJSONArrayLength(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        // array_size(NULL) is NULL, so a missing list is not 0 (size(NULL) is -1 without ANSI mode).
        w.append("array_size(from_json(");
        writeExpr.write();
        w.append(", 'ARRAY<STRING>'))");
    }

    /**
     * {@code is_variant_null(variant_get(parse_json(x), '$.k'))} (Spark 4.0 or later): true for a
     * JSON null and false for a missing key, where the {@code CASE} takes its {@code ELSE}, which
     * is NULL there.
     */
    @Override
    public void writeJSONNullTest(StringBuilder w, SqlWriter writeBase, List<String> path, boolean isJSONB)
            throws ConversionException {
        w.append("is_variant_null(variant_get(parse_json(");
        writeBase.write();
        w.append("), ");
        writePathString(w, path);
        w.append("))");
    }

    /**
     * {@code schema_of_variant(variant_get(parse_json(x), '$.k')) = 'VOID'} (Spark 4.0 or later):
     * {@code VOID} for a JSON null and NULL for a missing key, where {@code is_variant_null()} is
     * false (SPEC.md, "Two values that can be null").
     */
    @Override
    public void writeJSONNullValueTest(StringBuilder w, SqlWriter writeBase, List<String> path, boolean isJSONB)
            throws ConversionException {
        w.append("schema_of_variant(variant_get(parse_json(");
        writeBase.write();
        w.append("), ");
        writePathString(w, path);
        w.append(")) = 'VOID'");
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

    /**
     * {@code array_contains} is NULL when the array or the value is NULL, and also for an array
     * that holds a NULL and not the value, where CEL gives false: below the top it is guarded and
     * written {@code COALESCE(array_contains(...), FALSE)} (SPEC.md, "NULL columns").
     */
    @Override
    public boolean jsonArrayMembershipNeedsCoalesce() {
        return true;
    }

    /**
     * {@code map_contains_key(from_json(x, 'STRUCT<`a`: MAP<STRING, STRING>>').`a`, 'b')}: the
     * parent, the object the keys before the last reach, is read with {@code from_json} from the
     * value at the root of the path, each key before it a struct field and the parent a map of
     * strings, which takes any JSON value as its text (cel2sql-conformance SPEC.md, "has() on
     * BigQuery and Spark"). A parent that is not an object, a missing one, one under a key that is
     * not an object and a NULL column make the field, and so the test, NULL, with and without ANSI
     * mode, so the form takes no guard ({@link #guardsJSONPresence}). Before v0.33.0 the
     * parent was read with {@code get_json_object}, which strips the quotes of a string, so a
     * string holding {@code {"b":null}} was read as an object.
     */
    @Override
    public void writeJSONExtractPath(StringBuilder w, List<String> pathSegments, SqlWriter writeRoot) throws ConversionException {
        List<String> parent = pathSegments.subList(0, pathSegments.size() - 1);
        String key = pathSegments.get(pathSegments.size() - 1);
        int lastIndex = -1;
        for (int i = 0; i < parent.size(); i++) {
            if (Dialect.isJSONListIndexStep(parent, i)) {
                lastIndex = i;
            }
        }
        if (lastIndex < 0) {
            writeMapContainsKey(w, writeRoot, parent, key);
            return;
        }
        // After a list index the root is the element, read by get_json_object with the path up to
        // the index and parsed by itself, so that another element that is not an object does not
        // hide it; get_json_object of the parent's path is NULL where a list is not a list, the
        // element is not an object (a string holding one included), or the parent is missing
        // (SPEC.md, "has() on BigQuery and Spark"). The test needs a key between the index and
        // the last one; the suite gives no form for the element as the parent.
        List<String> element = parent.subList(0, lastIndex + 1);
        List<String> keys = parent.subList(lastIndex + 1, parent.size());
        if (keys.isEmpty()) {
            throw ConversionException.of("Unsupported dialect feature",
                    "has() of a key of a JSON list element is not supported by the Spark dialect");
        }
        w.append("CASE WHEN ");
        SqlEmitters.writeJsonPathProbe(w, "get_json_object", writeRoot, parent, " IS NOT NULL",
                SparkDialect::escapeJSONFieldName, SqlEmitters.PathConcat.LOWER_CONCAT);
        w.append(" THEN ");
        writeMapContainsKey(w, () -> SqlEmitters.writeJsonPathProbe(w, "get_json_object", writeRoot, element, "",
                SparkDialect::escapeJSONFieldName, SqlEmitters.PathConcat.LOWER_CONCAT), keys, key);
        w.append(" END");
    }

    /**
     * {@code map_contains_key(from_json(x, 'STRUCT<`a`: MAP<STRING, STRING>>').`a`, 'b')}: each of
     * {@code keys} a struct field, the last of them the parent, a map.
     */
    private void writeMapContainsKey(StringBuilder w, SqlWriter writeRoot, List<String> keys, String key)
            throws ConversionException {
        // The keys stand bare in backquotes inside the schema's string literal and the accessor,
        // so each must be a plain name, as the converter checks every key already.
        for (String k : keys) {
            validateJSONKey(k);
        }
        validateJSONKey(key);
        String schema = "MAP<STRING, STRING>";
        for (int i = keys.size() - 1; i >= 0; i--) {
            schema = "STRUCT<`" + keys.get(i) + "`: " + schema + ">";
        }
        w.append("map_contains_key(from_json(");
        writeRoot.write();
        w.append(", '").append(schema).append('\'');
        writeCorruptRecordOption(w, keys);
        w.append(')');
        for (String k : keys) {
            w.append(".`").append(k).append('`');
        }
        w.append(", '").append(escapeJSONFieldName(key)).append("')");
    }

    /**
     * {@code , map('columnNameOfCorruptRecord', '-')} where the outermost field of a struct schema
     * of {@code from_json} is {@code _corrupt_record}: {@code from_json} takes a field of that name
     * for the column of corrupt records and refuses the schema unless it is a nullable string
     * (cel2sql-conformance SPEC.md, "has() on BigQuery and Spark", "_corrupt_record"). {@code -} is
     * no plain name and so no key. A field of that name deeper in the schema takes no option.
     */
    static void writeCorruptRecordOption(StringBuilder w, List<String> structFields) {
        if (!structFields.isEmpty() && "_corrupt_record".equals(structFields.get(0))) {
            w.append(", map('columnNameOfCorruptRecord', '-')");
        }
    }

    /** The SQL string of the path {@code $} and {@code path}, a computed index joined by {@code concat(...)}. */
    private static void writePathString(StringBuilder w, List<String> path) throws ConversionException {
        SqlEmitters.writeJsonPathString(w, path, SparkDialect::escapeJSONFieldName, SqlEmitters.PathConcat.LOWER_CONCAT);
    }

    /**
     * {@code CASE WHEN A IS NOT NULL THEN array_contains(A, 'q') ELSE map_contains_key(M, 'q') END}, {@code A}
     * and {@code M} the value read with {@code from_json} from the root of the path as
     * {@code ARRAY<STRING>} and as {@code MAP<STRING, STRING>}, each NULL for any other value
     * (cel2sql-conformance SPEC.md, "Membership in a {@code dyn} value"). After a list index the root
     * is the element, read with {@code get_json_object} under the test that the key after the index
     * is not NULL, as for {@code has()}; the test needs a key between the index and the value, so
     * that a string element holding JSON text is not parsed, and is refused without one.
     */
    @Override
    public void writeDynJSONMembership(StringBuilder w, SqlWriter writeElem, SqlWriter writeRoot, List<String> path,
                                       boolean coalesce, boolean objectOnly) throws ConversionException {
        writeDynJSONMembership(w, writeElem, true, writeRoot, path, coalesce, objectOnly);
    }

    /**
     * As {@link #writeDynJSONMembership(StringBuilder, SqlWriter, SqlWriter, List, boolean, boolean)};
     * away from the top a value sought that is not a literal may be a NULL column, for which
     * {@code map_contains_key} is NULL where CEL gives false: {@code COALESCE(map_contains_key(M, v),
     * CASE WHEN M IS NOT NULL THEN FALSE END)}, NULL still for a missing map.
     */
    @Override
    public void writeDynJSONMembership(StringBuilder w, SqlWriter writeElem, boolean elemIsLiteral,
                                       SqlWriter writeRoot, List<String> path, boolean coalesce,
                                       boolean objectOnly) throws ConversionException {
        boolean coalesceKey = coalesce && !elemIsLiteral;
        int lastIndex = -1;
        for (int i = 0; i < path.size(); i++) {
            if (Dialect.isJSONListIndexStep(path, i)) {
                lastIndex = i;
            }
        }
        if (lastIndex < 0) {
            writeFromJSONMembership(w, writeElem, writeRoot, path, coalesce, coalesceKey, objectOnly);
            return;
        }
        List<String> keys = path.subList(lastIndex + 1, path.size());
        if (keys.size() < 2) {
            throw ConversionException.of("Unsupported dialect feature",
                    "membership in an element of a JSON list, or in a key of one, is not supported by the Spark dialect");
        }
        List<String> element = path.subList(0, lastIndex + 1);
        w.append("CASE WHEN ");
        SqlEmitters.writeJsonPathProbe(w, "get_json_object", writeRoot, path.subList(0, path.size() - 1),
                " IS NOT NULL", SparkDialect::escapeJSONFieldName, SqlEmitters.PathConcat.LOWER_CONCAT);
        w.append(" THEN ");
        writeFromJSONMembership(w, writeElem, () -> SqlEmitters.writeJsonPathProbe(w, "get_json_object", writeRoot,
                element, "", SparkDialect::escapeJSONFieldName, SqlEmitters.PathConcat.LOWER_CONCAT),
                keys, coalesce, coalesceKey, objectOnly);
        w.append(" END");
    }

    /**
     * False: the elements of a comprehension over a JSON list are {@code ARRAY<STRING>}, and a
     * string that holds JSON text cannot be told from an object.
     */
    @Override
    public boolean supportsJSONPresenceOnComprehensionElement() {
        return false;
    }

    /** True: {@code map_contains_key(from_json(page, 'MAP<STRING, STRING>'), 'title')}. */
    @Override
    public boolean writesJSONObjectMembershipAsCall() {
        return true;
    }

    /** Refused: the element of a comprehension is read as {@code ARRAY<STRING>}, a string. */
    @Override
    public void writeDynJSONElementMembership(StringBuilder w, SqlWriter writeElem, boolean elemIsLiteral,
                                              String iterVar, SqlWriter writeRoot, boolean coalesce)
            throws ConversionException {
        throw ConversionException.of("Unsupported dialect feature",
                "membership in the element of a comprehension over a JSON list is not supported by the Spark dialect");
    }

    /** {@link #writeDynJSONMembership} of the keys {@code keys} (possibly none) of {@code writeRoot}. */
    private void writeFromJSONMembership(StringBuilder w, SqlWriter writeElem, SqlWriter writeRoot, List<String> keys,
                                         boolean coalesce, boolean coalesceKey, boolean objectOnly)
            throws ConversionException {
        SqlWriter map = () -> writeFromJSON(w, writeRoot, keys, "MAP<STRING, STRING>");
        SqlWriter hasKey = () -> {
            if (coalesceKey) {
                w.append("COALESCE(");
            }
            w.append("map_contains_key(");
            map.write();
            w.append(", ");
            writeElem.write();
            w.append(')');
            if (coalesceKey) {
                w.append(", CASE WHEN ");
                map.write();
                w.append(" IS NOT NULL THEN FALSE END)");
            }
        };
        if (objectOnly) {
            hasKey.write();
            return;
        }
        SqlWriter array = () -> writeFromJSON(w, writeRoot, keys, "ARRAY<STRING>");
        w.append("CASE WHEN ");
        array.write();
        w.append(" IS NOT NULL THEN ");
        w.append(coalesce ? "COALESCE(array_contains(" : "array_contains(");
        array.write();
        w.append(", ");
        writeElem.write();
        w.append(coalesce ? "), FALSE)" : ")");
        w.append(" ELSE ");
        hasKey.write();
        w.append(" END");
    }

    /**
     * {@code from_json(x, 'STRUCT<`a`: STRUCT<`b`: T>>').`a`.`b`}, or {@code from_json(x, 'T')} for no
     * keys, with the option of {@link #writeCorruptRecordOption}.
     */
    private void writeFromJSON(StringBuilder w, SqlWriter writeRoot, List<String> keys, String type)
            throws ConversionException {
        for (String k : keys) {
            validateJSONKey(k);
        }
        String schema = type;
        for (int i = keys.size() - 1; i >= 0; i--) {
            schema = "STRUCT<`" + keys.get(i) + "`: " + schema + ">";
        }
        w.append("from_json(");
        writeRoot.write();
        w.append(", '").append(schema).append('\'');
        writeCorruptRecordOption(w, keys);
        w.append(')');
        for (String k : keys) {
            w.append(".`").append(k).append('`');
        }
    }

    /** {@code is_variant_null(NULL)}. */
    @Override
    public void writeJSONNullTestOf(StringBuilder w, SqlWriter writeJSON, boolean isJSONB)
            throws ConversionException {
        w.append("is_variant_null(");
        writeJSON.write();
        w.append(')');
    }

    /** {@code INT}. */
    @Override
    public String computedIndexIntType() {
        return "INT";
    }

    /** False: {@link #writeJSONIndexValue} is NULL for a string, null or a missing key already. */
    @Override
    public boolean jsonIndexNeedsNumberTest() {
        return false;
    }

    /**
     * {@code from_json(tree, 'STRUCT<`n`: DOUBLE>').`n`}: the number at the keys of {@code path},
     * NULL for a string, JSON null or a missing key, where {@code get_json_object} read the string
     * {@code "0"} as 0 (cel2sql-conformance SPEC.md, "An index into a JSON list"). A path with a list
     * index has no struct schema, and is refused.
     */
    @Override
    public void writeJSONIndexValue(StringBuilder w, SqlWriter writeBase, List<String> path)
            throws ConversionException {
        if (Dialect.hasJSONListIndexStep(path)) {
            throw ConversionException.of("Unsupported dialect feature",
                    "a list index read through another list index is not supported by the Spark dialect");
        }
        for (String k : path) {
            validateJSONKey(k);
        }
        String schema = "DOUBLE";
        for (int i = path.size() - 1; i >= 0; i--) {
            schema = "STRUCT<`" + path.get(i) + "`: " + schema + ">";
        }
        w.append("from_json(");
        writeBase.write();
        w.append(", '").append(schema).append('\'');
        writeCorruptRecordOption(w, path);
        w.append(')');
        for (String k : path) {
            w.append(".`").append(k).append('`');
        }
    }

    /** False: {@link #writeJSONExtractPath} is NULL wherever the parent is not an object. */
    @Override
    public boolean guardsJSONPresence() {
        return false;
    }

    /**
     * JSON array membership ({@code elem in jsonArrayField}) is not supported on Spark.
     *
     * <p>The converter emits {@code lhs = <subquery>} for this construct, and a
     * scalar subquery built from {@code EXPLODE(from_json(...))} can return
     * multiple rows — Spark rejects that at runtime with a strict scalar-subquery
     * error. The dialect contract here does not provide the candidate element,
     * so we cannot rewrite to a boolean predicate (e.g.
     * {@code array_contains(from_json(...), elem)}). Throwing at conversion time
     * is preferable to emitting SQL that fails at execution.</p>
     *
     * <p>Workaround: when the column is typed as a native {@code ARRAY<T>}
     * (rather than a JSON string parsed via {@code from_json}), the standard
     * array-membership path ({@link #writeArrayMembership}) is used and emits
     * {@code array_contains(arr, elem)}, which works correctly.</p>
     */
    @Override
    public void writeJSONArrayMembership(StringBuilder w, String jsonFunc, SqlWriter writeElem, SqlWriter writeArray) throws ConversionException {
        w.append("array_contains(from_json(");
        writeArray.write();
        w.append(", 'ARRAY<STRING>'), ");
        writeElem.write();
        w.append(')');
    }

    @Override
    public void writeNestedJSONArrayMembership(StringBuilder w, SqlWriter writeElem, SqlWriter writeArray) throws ConversionException {
        w.append("array_contains(from_json(");
        writeArray.write();
        w.append(", 'ARRAY<STRING>'), ");
        writeElem.write();
        w.append(')');
    }

    // --- Timestamps ---

    @Override
    public void writeDuration(StringBuilder w, long value, String unit) {
        w.append("INTERVAL ").append(value).append(' ').append(unit);
    }

    /**
     * A Spark interval literal takes a number, signed or not, and nothing else (Spark SQL
     * reference, literals): an integer literal is {@code INTERVAL n UNIT}, and any other quantity,
     * a parameter included, multiplies an interval of one unit, {@code (expr) * INTERVAL 1 UNIT},
     * which ANSI intervals allow (Spark 3.2 and later).
     */
    @Override
    public void writeInterval(StringBuilder w, SqlWriter writeValue, String unit) throws ConversionException {
        int start = w.length();
        writeValue.write();
        String quantity = w.substring(start);
        w.setLength(start);
        if (INTEGER_LITERAL.matcher(quantity).matches()) {
            w.append("INTERVAL ").append(quantity).append(' ').append(unit);
        } else {
            w.append('(').append(quantity).append(") * INTERVAL 1 ").append(unit);
        }
    }

    private static final java.util.regex.Pattern INTEGER_LITERAL = java.util.regex.Pattern.compile("-?[0-9]+");

    /** Every form is one term; {@code (dayofweek(x) - 1)} is in parentheses already. */
    @Override
    public boolean isCompoundExtract(String part) {
        return false;
    }

    /**
     * Spark has no {@code AT TIME ZONE}: an accessor with a zone reads
     * {@code from_utc_timestamp(x, tz)}, the wall-clock time in the zone, which needs a session
     * in UTC (cel2sql-conformance SPEC.md, "Timestamp accessors").
     */
    @Override
    public void writeExtract(StringBuilder w, String part, SqlWriter writeTS, SqlWriter writeZone) throws ConversionException {
        SqlWriter writeExpr = writeZone == null ? writeTS : () -> {
            w.append("from_utc_timestamp(");
            writeTS.write();
            w.append(", ");
            writeZone.write();
            w.append(')');
        };
        SqlWriter writeTZ = null;
        // Spark dayofweek() returns 1=Sunday..7=Saturday; CEL convention is 0=Sunday..6=Saturday.
        boolean isDOW = "DOW".equals(part);
        if (isDOW) {
            w.append("(dayofweek(");
            writeExpr.write();
            if (writeTZ != null) {
                w.append(" AT TIME ZONE ");
                writeTZ.write();
            }
            w.append(") - 1)");
            return;
        }
        if ("MILLISECOND".equals(part)) {
            // Spark's EXTRACT has no millisecond field: its documented fields end at SECOND.
            throw ConversionException.of("Unsupported operation",
                    "getMilliseconds() is not supported in Spark");
        }
        if ("SECOND".equals(part)) {
            // Spark's EXTRACT(SECOND ...) keeps the fraction of a second (a DECIMAL(8, 6));
            // second() is the whole second, which is what CEL's getSeconds() returns.
            w.append("second(");
            writeExpr.write();
            if (writeTZ != null) {
                w.append(" AT TIME ZONE ");
                writeTZ.write();
            }
            w.append(')');
            return;
        }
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
        // LOCATE(substr, str) returns 1-based position or 0 when not found.
        w.append("LOCATE(");
        writeNeedle.write();
        w.append(", ");
        writeHaystack.write();
        w.append(") > 0");
    }

    @Override
    public void writeSplit(StringBuilder w, SqlWriter writeStr, SqlWriter writeDelim) throws ConversionException {
        SqlEmitters.writeBinaryCall(w, "split", writeStr, writeDelim);
    }

    /** Spark's {@code split} takes a Java regular expression: {@code split(s, '.')} splits at every character. */
    @Override
    public boolean splitDelimiterIsRegex() {
        return true;
    }

    @Override
    public void writeSplitWithLimit(StringBuilder w, SqlWriter writeStr, SqlWriter writeDelim, long limit) throws ConversionException {
        // Spark 3.x+ supports the 3-arg split.
        w.append("split(");
        writeStr.write();
        w.append(", ");
        writeDelim.write();
        w.append(", ").append(limit).append(')');
    }

    @Override
    public void writeJoin(StringBuilder w, SqlWriter writeArray, SqlWriter writeDelim) throws ConversionException {
        SqlEmitters.writeArrayJoin(w, "array_join", writeArray, writeDelim, false);
    }

    @Override
    public void writeFormat(StringBuilder w, String formatSpec, java.util.List<SqlWriter> writeArgs) throws ConversionException {
        // Spark's format_string() is its printf-equivalent (supports %s/%d/%f directly).
        w.append("format_string(");
        writeStringLiteral(w, formatSpec);
        for (SqlWriter arg : writeArgs) {
            w.append(", ");
            arg.write();
        }
        w.append(')');
    }

    // --- Comprehensions ---

    /**
     * True: a comprehension is {@code exists()}, {@code forall()}, {@code filter()} or
     * {@code transform()} of the list (cel2sql-conformance SPEC.md, "Comprehensions on Spark").
     * A subquery over {@code EXPLODE(L) AS x} does not run: {@code x} names the table, whose
     * column is {@code col}, and {@code L} may not be a column of the outer row.
     */
    @Override
    public boolean writesComprehensionsAsHigherOrderFunctions() {
        return true;
    }

    /** {@code function(L, x -> body)}; the lambda sees the outer row and the lambdas around it. */
    @Override
    public void writeHigherOrderFunction(StringBuilder w, String function, SqlWriter writeList, String iterVar,
                                         SqlWriter writeBody) throws ConversionException {
        w.append(function).append('(');
        writeList.write();
        w.append(", ").append(iterVar).append(" -> ");
        writeBody.write();
        w.append(')');
    }

    /**
     * {@code aggregate(L, CAST(array() AS ARRAY<T>), (__result__, x) -> CASE p WHEN TRUE THEN
     * concat(__result__, array(x)) WHEN FALSE THEN __result__ END)}: a NULL predicate on any
     * element makes the accumulator NULL, and then every later step, so the result is NULL; so
     * is the aggregate of a NULL list. The accumulator is named after CEL's own, or the first
     * free name after it, as the converter chooses.
     */
    @Override
    public void writeFilterAggregate(StringBuilder w, SqlWriter writeList, SqlWriter emptyArray, String accumulator,
                                     String iterVar, SqlWriter writePredicate) throws ConversionException {
        w.append("aggregate(");
        writeList.write();
        w.append(", ");
        emptyArray.write();
        w.append(", (").append(accumulator).append(", ").append(iterVar).append(") -> CASE ");
        writePredicate.write();
        w.append(" WHEN TRUE THEN concat(").append(accumulator).append(", array(").append(iterVar)
            .append(")) WHEN FALSE THEN ").append(accumulator).append(" END)");
    }

    /** {@code slice(L, 1, 0)}: no element of {@code L} from the first, NULL for a NULL {@code L}. */
    @Override
    public void writeEmptyArrayLike(StringBuilder w, SqlWriter writeList) throws ConversionException {
        w.append("slice(");
        writeList.write();
        w.append(", 1, 0)");
    }

    @Override
    public void writeUnnest(StringBuilder w, SqlWriter writeSource) throws ConversionException {
        // The converter wraps this in subquery scaffolding. Spark uses EXPLODE for the
        // SELECT FROM UNNEST() pattern; the surrounding (SELECT collect_list(...)) wrapper
        // (see writeArraySubqueryOpen) re-collects the rows into an array.
        w.append("EXPLODE(");
        writeSource.write();
        w.append(')');
    }

    @Override
    public void writeArraySubqueryOpen(StringBuilder w) {
        // Spark has no ARRAY(SELECT ...) constructor; collect_list() is the closest equivalent.
        w.append("(SELECT collect_list(");
    }

    @Override
    public void writeArraySubqueryExprClose(StringBuilder w) {
        w.append(')');
    }

    // --- Struct ---

    @Override
    public void writeStructOpen(StringBuilder w) {
        w.append("struct(");
    }

    @Override
    public void writeStructClose(StringBuilder w) {
        w.append(')');
    }

    // --- Validation ---

    @Override
    public int maxIdentifierLength() {
        return SparkValidation.MAX_IDENTIFIER_LENGTH;
    }

    @Override
    public void validateFieldName(String name) throws ConversionException {
        SparkValidation.validateFieldName(name);
    }

    /** {@inheritDoc} A lambda variable has no length limit, as a column name has none. */
    @Override
    public void validateLoopVariableName(String name) throws ConversionException {
        SparkValidation.validateFieldName(name, maxGeneratedNameLength());
    }

    @Override
    public Set<String> reservedKeywords() {
        return SparkValidation.getReservedKeywords();
    }

    // --- Regex ---

    @Override
    public RegexResult convertRegex(String re2Pattern) throws ConversionException {
        return SparkRegex.convertRE2ToSpark(re2Pattern);
    }

    @Override
    public boolean supportsRegex() {
        return true;
    }

    // --- Capabilities ---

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
        // Spark indexing is storage-layer-specific (Delta Z-order vs Iceberg sort vs
        // plain Parquet) and not portable as a single set of SQL recommendations.
        return false;
    }

    // --- Index Advisor ---

    /**
     * Always returns {@code null}: Spark indexing is storage-layer-specific
     * (Delta, Iceberg, Parquet) and cel2sql cannot emit a single portable
     * recommendation. Callers using {@link com.spandigital.cel2sql.Cel2Sql#analyzeQuery}
     * with the Spark dialect will receive an empty recommendation list.
     */
    @Override
    public IndexRecommendation recommendIndex(IndexPattern pattern) {
        return null;
    }

    @Override
    public List<PatternType> supportedPatterns() {
        return List.of();
    }

    // --- Internal helpers ---

    private static String escapeJSONFieldName(String fieldName) {
        return escapeStringLiteral(fieldName);
    }

    private static String sparkTypeName(String typeName) {
        return switch (typeName.toLowerCase(java.util.Locale.ROOT)) {
            case "text", "string", "varchar", "char" -> "STRING";
            case "int", "integer", "bigint", "int64", "long" -> "BIGINT";
            case "double", "float", "real", "float64" -> "DOUBLE";
            case "boolean", "bool" -> "BOOLEAN";
            case "bytes", "bytea", "blob", "binary" -> "BINARY";
            default -> typeName.toUpperCase(java.util.Locale.ROOT);
        };
    }

    // --- SQL date and time types ---

    /**
     * A datetime is a {@code TIMESTAMP_NTZ}: {@code CAST(s AS TIMESTAMP_NTZ)},
     * {@code CAST(concat(date, ' ', time) AS TIMESTAMP_NTZ)},
     * {@code convert_timezone(tz, current_timestamp())}; {@code timestamp(dt, tz)} is
     * {@code to_utc_timestamp(dt, tz)}.
     */
    @Override
    public void writeSqlTypeFunction(StringBuilder w, String function, List<SqlWriter> args)
            throws ConversionException {
        switch (function) {
            case "datetime" -> {
                if (args.size() == 2) {
                    w.append("CAST(concat(");
                    args.get(0).write();
                    w.append(", ' ', ");
                    args.get(1).write();
                    w.append(") AS TIMESTAMP_NTZ)");
                } else {
                    SqlEmitters.writeCast(w, args.get(0), "TIMESTAMP_NTZ");
                }
            }
            case "current_datetime" -> {
                w.append("convert_timezone(");
                args.get(0).write();
                w.append(", current_timestamp())");
            }
            case "timestamp" -> SqlEmitters.writeCall(w, "to_utc_timestamp", args);
            default -> Dialect.super.writeSqlTypeFunction(w, function, args);
        }
    }

    /**
     * {@code unix_micros(timestamp_micros(0) + d) div n}, {@code n} the microseconds in the unit:
     * Spark has no length of a day-time interval, and the epoch moved by {@code d} gives it in any
     * session time zone (cel2sql-conformance SPEC.md, "Duration accessors").
     */
    @Override
    public void writeDurationTotal(StringBuilder w, String part, SqlWriter writeDuration, boolean compound)
            throws ConversionException {
        w.append("unix_micros(timestamp_micros(0) + ");
        if (compound) {
            w.append('(');
        }
        writeDuration.write();
        if (compound) {
            w.append(')');
        }
        w.append(") div ").append(Dialect.durationPartMicros(part));
    }

    /** True: {@code ... div n}. */
    @Override
    public boolean isCompoundDurationTotal() {
        return true;
    }

    /** {@code CAST(get_json_object(x, '$.k') AS DECIMAL(20, 0))}, exact for every uint. */
    @Override
    public void writeJSONUint(StringBuilder w, SqlWriter writeValue) throws ConversionException {
        w.append("CAST(");
        writeValue.write();
        w.append(" AS DECIMAL(20, 0))");
    }

    /**
     * False: {@code div} of a {@code DECIMAL} is a {@code BIGINT}, which wraps around above
     * 2^63 - 1 ({@code div 1} of 2^64 - 1 is -1), with and without ANSI mode.
     */
    @Override
    public boolean supportsJSONUintDivision() {
        return false;
    }

    /** False: {@code array_contains} of a NULL list is NULL. */
    @Override
    public boolean jsonColumnMembershipNeedsGuard() {
        return false;
    }

    /** {@code from_json(x, 'ARRAY<STRING>')}, as {@link #writeJSONArrayValue}. */
    @Override
    public void writeJSONArrayInConcat(StringBuilder w, SqlWriter writeArray, boolean isJSONB)
            throws ConversionException {
        writeJSONArrayValue(w, writeArray);
    }

    /** {@code from_json(x, 'ARRAY<BIGINT>')}, {@code 'ARRAY<DOUBLE>'}. */
    @Override
    public void writeTypedJSONArray(StringBuilder w, SqlWriter writeArray, boolean isJSONB, String elemType)
            throws ConversionException {
        w.append("from_json(");
        writeArray.write();
        w.append(", 'ARRAY<").append(elemType).append(">')");
    }

    /** True: a JSON list of numbers is a native array of its type (SPEC.md, "JSON lists"). */
    @Override
    public boolean supportsTypedJSONArrays() {
        return true;
    }
}
