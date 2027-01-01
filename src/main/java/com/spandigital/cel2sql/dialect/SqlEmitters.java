package com.spandigital.cel2sql.dialect;

import com.spandigital.cel2sql.error.ConversionException;

import java.util.List;
import java.util.function.BiConsumer;
import java.util.function.UnaryOperator;

/**
 * Shared SQL-emission helpers for the recurring fragment shapes that several
 * dialects render identically.
 *
 * <p>Each dialect still declares its own {@code Dialect} override (so the
 * per-dialect behaviour stays explicit and greppable), but the dialects that
 * happen to share a shape delegate the actual {@link StringBuilder} writing
 * here instead of copy-pasting the body. Dialects whose output genuinely
 * differs keep their own inline implementation.</p>
 */
public final class SqlEmitters {

    private SqlEmitters() {
    }

    private static final java.util.regex.Pattern SECOND_FRACTION =
            java.util.regex.Pattern.compile("\\d{2}:\\d{2}:\\d{2}\\.(\\d+)");

    /**
     * The number of digits of the fraction of a second in a timestamp literal, trailing zeros not
     * counted: 0 for {@code 2024-01-01T10:00:00Z} and {@code ...00.000Z}, 1 for {@code ...07.500Z},
     * 3 for {@code ...07.123Z} (cel2sql-conformance SPEC.md, "Timestamp literals").
     */
    public static int timestampFractionDigits(String literal) {
        java.util.regex.Matcher m = SECOND_FRACTION.matcher(literal);
        if (!m.find()) {
            return 0;
        }
        String digits = m.group(1);
        int end = digits.length();
        while (end > 0 && digits.charAt(end - 1) == '0') {
            end--;
        }
        return end;
    }

    /** Writes {@code CAST(expr AS type)}. */
    public static void writeCast(StringBuilder w, SqlWriter writeExpr, String type) throws ConversionException {
        w.append("CAST(");
        writeExpr.write();
        w.append(" AS ").append(type).append(')');
    }

    /**
     * Writes a function call: {@code func(a, b, ...)}, or {@code func()} with no arguments.
     */
    public static void writeCall(StringBuilder w, String func, List<SqlWriter> args) throws ConversionException {
        w.append(func).append('(');
        for (int i = 0; i < args.size(); i++) {
            if (i > 0) {
                w.append(", ");
            }
            args.get(i).write();
        }
        w.append(')');
    }

    /**
     * Writes a two-argument function call: {@code func(a, b)}.
     */
    public static void writeBinaryCall(StringBuilder w, String func, SqlWriter writeA, SqlWriter writeB)
            throws ConversionException {
        w.append(func).append('(');
        writeA.write();
        w.append(", ");
        writeB.write();
        w.append(')');
    }

    /**
     * Writes an array-to-string join: {@code func(array, delim)} where a null
     * delimiter falls back to the empty string, optionally followed by a
     * trailing empty-string argument (PostgreSQL's {@code ARRAY_TO_STRING}
     * null-replacement parameter).
     */
    public static void writeArrayJoin(StringBuilder w, String func, SqlWriter writeArray,
                                      SqlWriter writeDelim, boolean trailingEmptyArg)
            throws ConversionException {
        w.append(func).append('(');
        writeArray.write();
        w.append(", ");
        if (writeDelim != null) {
            writeDelim.write();
        } else {
            w.append("''");
        }
        if (trailingEmptyArg) {
            w.append(", ''");
        }
        w.append(')');
    }

    /**
     * Writes the {@code json_each} membership idiom shared by SQLite and DuckDB:
     * {@code EXISTS (SELECT 1 FROM json_each(array) WHERE value = elem)}.
     */
    public static void writeJsonEachMembership(StringBuilder w, SqlWriter writeArray, SqlWriter writeElem)
            throws ConversionException {
        w.append("EXISTS (SELECT 1 FROM json_each(");
        writeArray.write();
        w.append(") WHERE value = ");
        writeElem.write();
        w.append(')');
    }

    /**
     * Writes a JSON path-existence probe: {@code func(root, '$.seg.seg...')}
     * followed by {@code suffix} (e.g. {@code " IS NOT NULL"}). Each path
     * segment is escaped via {@code escape}.
     */
    public static void writeJsonPathProbe(StringBuilder w, String func, SqlWriter writeRoot,
                                          List<String> pathSegments, String suffix, UnaryOperator<String> escape)
            throws ConversionException {
        writeJsonPathProbe(w, func, writeRoot, pathSegments, suffix, escape, PathConcat.CONCAT);
    }

    /**
     * {@link #writeJsonPathProbe(StringBuilder, String, SqlWriter, List, String, UnaryOperator)},
     * a computed list index joined into the path by {@code concat}.
     */
    public static void writeJsonPathProbe(StringBuilder w, String func, SqlWriter writeRoot,
                                          List<String> pathSegments, String suffix, UnaryOperator<String> escape,
                                          PathConcat concat) throws ConversionException {
        w.append(func).append('(');
        writeRoot.write();
        w.append(", ");
        writeJsonPathString(w, pathSegments, escape, concat);
        w.append(')').append(suffix);
    }

    /** How a path with a computed list index in it is joined: {@code CONCAT(...)}, {@code concat(...)} or {@code ||}. */
    public enum PathConcat {
        /** {@code CONCAT('$.rows[', K, '].a')}: MySQL. */
        CONCAT,
        /** {@code concat('$.rows[', K, '].a')}: Spark. */
        LOWER_CONCAT,
        /** {@code '$.rows[' || (K) || '].a'}: SQLite and DuckDB, whose {@code ||} binds tightly. */
        PIPES
    }

    /**
     * Writes the SQL string of the JSON path {@code $} followed by {@code path}: the literal
     * {@code '$.a[0].b'}, or, where a step is a list index computed at run time
     * ({@link Dialect#computedJSONListIndex}), the text around it joined to its int {@code K} by
     * {@code concat}: {@code CONCAT('$.rows[', K, '].a')} (cel2sql-conformance SPEC.md, "Computed
     * list indexes", "An index into a JSON list"). A NULL {@code K} makes the path NULL. Each key is
     * escaped by {@code escape} for the string literal.
     */
    public static void writeJsonPathString(StringBuilder w, List<String> path, UnaryOperator<String> escape,
                                           PathConcat concat) throws ConversionException {
        if (!Dialect.hasComputedJSONListIndex(path)) {
            w.append("'$");
            for (int i = 0; i < path.size(); i++) {
                w.append(Dialect.jsonPathStep(path, i, escape.apply(path.get(i))));
            }
            w.append('\'');
            return;
        }
        String sep = concat == PathConcat.PIPES ? " || " : ", ";
        if (concat != PathConcat.PIPES) {
            w.append(concat == PathConcat.CONCAT ? "CONCAT(" : "concat(");
        }
        StringBuilder text = new StringBuilder("$");
        boolean first = true;
        for (int i = 0; i < path.size(); i++) {
            SqlWriter index = Dialect.computedJSONListIndex(path, i);
            if (index == null) {
                text.append(Dialect.jsonPathStep(path, i, escape.apply(path.get(i))));
                continue;
            }
            text.append('[');
            if (!first) {
                w.append(sep);
            }
            w.append('\'').append(text).append('\'').append(sep);
            if (concat == PathConcat.PIPES) {
                w.append('(');
                index.write();
                w.append(')');
            } else {
                index.write();
            }
            first = false;
            text.setLength(0);
            text.append(']');
        }
        w.append(sep).append('\'').append(text).append('\'');
        if (concat != PathConcat.PIPES) {
            w.append(')');
        }
    }

    /**
     * Writes an infix regex match: {@code target <op> 'pattern'}. Used by
     * dialects whose regex operator is a binary infix token ({@code ~}/{@code ~*},
     * {@code REGEXP}, {@code RLIKE}).
     *
     * <p>The pattern is always inlined, in parameterized mode too, so it is
     * written through {@code writeLiteral}, the dialect's own
     * {@link Dialect#writeStringLiteral string-literal writer}. The rules for
     * quotes and backslashes inside a literal differ between databases, and a
     * regex pattern is full of backslashes.</p>
     */
    public static void writeInfixRegex(StringBuilder w, SqlWriter writeTarget, String op, String pattern,
                                       BiConsumer<StringBuilder, String> writeLiteral)
            throws ConversionException {
        writeTarget.write();
        w.append(op);
        writeLiteral.accept(w, pattern);
    }

    /**
     * Writes a standard SQL {@code EXTRACT(part FROM expr [AT TIME ZONE tz])}
     * clause. The day-of-week conversion wrapping that some dialects apply is
     * left to the caller.
     */
    public static void writeStandardExtract(StringBuilder w, String part, SqlWriter writeExpr, SqlWriter writeTZ)
            throws ConversionException {
        w.append("EXTRACT(").append(part).append(" FROM ");
        writeExpr.write();
        if (writeTZ != null) {
            w.append(" AT TIME ZONE ");
            writeTZ.write();
        }
        w.append(')');
    }

    /**
     * Writes a boolean as its CEL name, for dialects with no boolean type, where casting a
     * boolean to a string gives {@code '1'} or {@code '0'}.
     *
     * <p>The general form is
     * {@code CASE WHEN expr THEN 'true' WHEN NOT expr THEN 'false' END}, which is NULL for a
     * NULL boolean, as the cast is on a dialect that has a boolean type. When
     * {@code writeNotExpr} is null the expression is a boolean literal, which cannot be NULL,
     * and the shorter {@code CASE WHEN expr THEN 'true' ELSE 'false' END} is written.</p>
     */
    public static void writeBoolNameCase(StringBuilder w, SqlWriter writeExpr, SqlWriter writeNotExpr)
            throws ConversionException {
        w.append("CASE WHEN ");
        writeExpr.write();
        if (writeNotExpr == null) {
            w.append(" THEN 'true' ELSE 'false' END");
            return;
        }
        w.append(" THEN 'true' WHEN ");
        writeNotExpr.write();
        w.append(" THEN 'false' END");
    }


    /**
     * Writes PostgreSQL/DuckDB arrow-operator JSON field access:
     * {@code base->>'field'} (final/text extraction) or {@code base->'field'}
     * (intermediate/json extraction). The field name is escaped via
     * {@code escape}.
     */
    public static void writeArrowJsonAccess(StringBuilder w, SqlWriter writeBase, String fieldName,
                                            boolean isFinal, UnaryOperator<String> escape)
            throws ConversionException {
        writeBase.write();
        w.append(isFinal ? "->>'" : "->'");
        w.append(escape.apply(fieldName)).append('\'');
    }
}
