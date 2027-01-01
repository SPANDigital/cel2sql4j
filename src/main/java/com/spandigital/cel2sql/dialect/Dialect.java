package com.spandigital.cel2sql.dialect;

import com.spandigital.cel2sql.error.ConversionException;

import java.util.List;
import java.util.Set;

/**
 * Defines the interface for SQL dialect-specific code generation.
 * The converter calls these methods at every point where SQL syntax diverges
 * between databases. Methods receive a StringBuilder that shares the
 * converter's output buffer, and callback functions for writing sub-expressions.
 *
 * <p>This is the Java equivalent of the Go {@code dialect.Dialect} interface.</p>
 */
public interface Dialect {

    /** Returns the dialect name. */
    DialectName name();

    // --- Literals ---

    /** Writes a string literal in the dialect's syntax. */
    void writeStringLiteral(StringBuilder w, String value);

    /**
     * Writes a byte array literal in the dialect's syntax. The literal may be binary only where
     * something else gives it a type, such as a comparison with a bytes value: on PostgreSQL and
     * DuckDB an untyped {@code '\x...'} is text. See {@link #writeTypedBytesLiteral}.
     */
    void writeBytesLiteral(StringBuilder w, byte[] value) throws ConversionException;

    /**
     * Writes a byte array literal that is a binary value by itself, for a place where nothing
     * else gives the literal its type. The converter uses it for the operand of {@code size()}
     * only; everywhere else it writes {@link #writeBytesLiteral}.
     *
     * <p>The default is {@link #writeBytesLiteral}, which is right for a dialect whose bytes
     * literal is binary by itself ({@code X'...'}, {@code b"..."}). PostgreSQL writes
     * {@code '\x...'::bytea} and DuckDB {@code '\xHH\xHH'::BLOB}.</p>
     */
    default void writeTypedBytesLiteral(StringBuilder w, byte[] value) throws ConversionException {
        writeBytesLiteral(w, value);
    }

    /**
     * Writes a parameter placeholder.
     * For PostgreSQL: $1, $2. For MySQL: ?, ?. For BigQuery: @p1, @p2.
     */
    void writeParamPlaceholder(StringBuilder w, int paramIndex);

    // --- Operators ---

    /** Writes a string concatenation expression. */
    void writeStringConcat(StringBuilder w, SqlWriter writeLHS, SqlWriter writeRHS) throws ConversionException;

    /**
     * Writes CEL's {@code lhs % rhs}, the remainder of an integer division whose sign follows
     * the dividend. The default is {@code MOD(lhs, rhs)}, which every built-in dialect has and
     * the conformance suite expects (BigQuery has no {@code %} operator at all). An operand
     * keeps the parentheses it would have beside {@code %}: redundant inside the call, but valid.
     */
    default void writeModulo(StringBuilder w, SqlWriter writeLHS, SqlWriter writeRHS) throws ConversionException {
        w.append("MOD(");
        writeLHS.write();
        w.append(", ");
        writeRHS.write();
        w.append(')');
    }

    /**
     * The infix operator of CEL's {@code %}, or null to write it with {@link #writeModulo}. The
     * default is null: {@code MOD()} has the sign of the dividend on every built-in dialect but
     * OpenSearch, whose {@code MOD(-10, 7)} is 4 and which answers {@code "%"}; SQLite answers
     * {@code "%"} too, as its {@code MOD()} is a {@code REAL}, wrong above 2^53
     * (cel2sql-conformance SPEC.md, "Integer division"). The operator binds as tightly as
     * {@code *}, and its operands are parenthesized as for {@code /}; the operands of
     * {@link #writeModulo} are written as arguments, without parentheses of their own.
     */
    default String moduloOperator() {
        return null;
    }

    /**
     * The infix operator of CEL's {@code /} between two ints, which truncates toward zero, or
     * null to write it with {@link #writeIntDivision} (cel2sql-conformance SPEC.md, "Integer
     * division"). The default is {@code "/"}, which truncates two integers on PostgreSQL, SQLite
     * and OpenSearch; MySQL answers {@code "DIV"}, DuckDB {@code "//"} and Spark {@code "div"},
     * each binding as tightly as {@code *}. BigQuery answers null. A division of doubles is
     * always {@code /}.
     */
    default String intDivisionOperator() {
        return "/";
    }

    /**
     * Writes CEL's {@code /} between two ints as a function, where {@link #intDivisionOperator}
     * is null: {@code DIV(lhs, rhs)} (BigQuery). The operands are written as arguments, without
     * parentheses of their own.
     */
    default void writeIntDivision(StringBuilder w, SqlWriter writeLHS, SqlWriter writeRHS) throws ConversionException {
        w.append("DIV(");
        writeLHS.write();
        w.append(", ");
        writeRHS.write();
        w.append(')');
    }

    /**
     * Writes CEL's list concatenation {@code lhs + rhs}. The default is the infix operator
     * {@code lhs || rhs}, which joins native arrays. A dialect that stores lists as JSON, or
     * where {@code ||} means something else, overrides it: on MySQL {@code ||} is logical OR,
     * so lists are joined with {@code JSON_MERGE_PRESERVE(lhs, rhs)}.
     */
    default void writeListConcat(StringBuilder w, SqlWriter writeLHS, SqlWriter writeRHS) throws ConversionException {
        writeLHS.write();
        w.append(" || ");
        writeRHS.write();
    }

    /**
     * Writes a regex match against a literal pattern, already converted by
     * {@link #convertRegex}. {@code caseInsensitive} is true when the CEL pattern began with
     * {@code (?i)}, which {@code convertRegex} removed from {@code pattern}: the dialect must
     * make the match ignore case, by an operator, a match option or by putting the flag back.
     */
    void writeRegexMatch(StringBuilder w, SqlWriter writeTarget, String pattern, boolean caseInsensitive) throws ConversionException;

    /**
     * Writes a regex match whose pattern is an expression, such as a column, not a literal.
     * The pattern cannot be checked or translated, so it is passed to the engine unchanged,
     * with the same operator or function the dialect uses for a literal pattern. The default
     * is PostgreSQL's {@code target ~ pattern}; every other dialect overrides it.
     */
    default void writeRegexMatchExpression(StringBuilder w, SqlWriter writeTarget, SqlWriter writePattern)
            throws ConversionException {
        writeTarget.write();
        w.append(" ~ ");
        writePattern.write();
    }

    /**
     * Writes a boolean column (an identifier or a field selection whose CEL type is
     * {@code bool}) that is used directly as a predicate: the whole condition, an operand of
     * {@code AND}/{@code OR}/{@code NOT}, the condition of a conditional, or a comprehension's
     * predicate. The default writes the column bare, which every engine but OpenSearch accepts.
     * OpenSearch ignores a bare boolean column and rejects {@code NOT column}, so it writes
     * {@code column = true}.
     */
    default void writeBooleanFieldPredicate(StringBuilder w, SqlWriter writeField) throws ConversionException {
        writeField.write();
    }

    /**
     * Writes the comparison of an expression with a boolean literal: CEL {@code x == true},
     * {@code x == false}, or with {@code isNot} {@code x != true}, {@code x != false}. The
     * default is {@code x IS [NOT] TRUE} or {@code x IS [NOT] FALSE}, which treat NULL as
     * neither. OpenSearch, whose current SQL engine has no {@code IS TRUE} or {@code IS FALSE},
     * writes {@code x = true}, {@code x = false}, {@code NOT x = true} and {@code NOT x = false}:
     * its {@code NOT} selects a document whose {@code x} is NULL or missing, as
     * {@code IS NOT TRUE} does (cel2sql-conformance SPEC.md, "OpenSearch", "Booleans").
     *
     * @param value the boolean literal
     * @param isNot true for {@code !=}
     */
    default void writeBoolComparison(StringBuilder w, SqlWriter writeExpr, boolean value, boolean isNot)
            throws ConversionException {
        writeExpr.write();
        w.append(isNot ? " IS NOT " : " IS ").append(value ? "TRUE" : "FALSE");
    }

    /**
     * Writes the comparison of a condition that is not a column (a comparison, a function, a
     * comprehension, a conditional) with a boolean literal: {@code e != true} and
     * {@code e != false} wherever they are, {@code e == true} and {@code e == false} below the
     * top of the condition (cel2sql-conformance SPEC.md, "Comparisons with true and false").
     * Such a condition is NULL only where CEL fails, and the comparison must be NULL there too,
     * which {@code IS [NOT] TRUE} is not. The default is {@code (e) = TRUE}, {@code (e) != FALSE}
     * and so on, in parentheses since PostgreSQL's comparisons do not associate. OpenSearch writes
     * the literal in lower case.
     *
     * @param value the boolean literal
     * @param isNot true for {@code !=}
     */
    default void writeConditionBoolComparison(StringBuilder w, SqlWriter writeExpr, boolean value, boolean isNot)
            throws ConversionException {
        w.append('(');
        writeExpr.write();
        w.append(isNot ? ") != " : ") = ").append(value ? "TRUE" : "FALSE");
    }

    /**
     * Writes {@code x != v} where {@code x} is a column or an element of a list of scalars, whose
     * NULL is CEL's {@code null}, and {@code null != v} is true (cel2sql-conformance SPEC.md,
     * "NULL columns"). The default is {@code x IS DISTINCT FROM v} (PostgreSQL, DuckDB,
     * BigQuery); MySQL and Spark write {@code NOT (x <=> v)}, SQLite {@code x IS NOT v} and
     * OpenSearch {@code NOT x = v}, a {@code must_not} query that selects a document with no value.
     */
    default void writeNullSafeNotEquals(StringBuilder w, SqlWriter writeLHS, SqlWriter writeRHS)
            throws ConversionException {
        writeLHS.write();
        w.append(" IS DISTINCT FROM ");
        writeRHS.write();
    }

    /**
     * Writes {@code x == v} below the top of the condition, for {@code x} as in
     * {@link #writeNullSafeNotEquals}: FALSE, not NULL, for a NULL {@code x}. The default is
     * {@code x IS NOT DISTINCT FROM v}; MySQL and Spark write {@code x <=> v}, SQLite
     * {@code x IS v}, and OpenSearch, which uses it only in the condition of a conditional
     * ({@link #nullSafeEqualsInConditionalOnly}), {@code x IS NOT NULL AND x = v}.
     */
    default void writeNullSafeEquals(StringBuilder w, SqlWriter writeLHS, SqlWriter writeRHS)
            throws ConversionException {
        writeLHS.write();
        w.append(" IS NOT DISTINCT FROM ");
        writeRHS.write();
    }

    /**
     * Whether {@link #writeNullSafeEquals} is used only for the condition of a conditional rather
     * than wherever {@code ==} is below the top. OpenSearch answers true: under its pushed-down
     * negation {@code x = v} and {@code NOT x = v} are each other's negation, and only the
     * condition of a {@code CASE}, which runs as a script, gives NULL for a missing field. The
     * default is false.
     */
    default boolean nullSafeEqualsInConditionalOnly() {
        return false;
    }

    /**
     * Whether {@code ==} and {@code !=} of two columns have a form (SPEC.md, "NULL columns"). The
     * default is true. OpenSearch answers false: {@code NOT name = mark} selects a document with
     * neither field, where CEL's {@code null != null} is false, and {@code name = mark} misses it,
     * where {@code null == null} is true.
     */
    default boolean supportsTwoColumnEquality() {
        return true;
    }

    /**
     * Whether membership of a NULL column in a literal list is already false, so that below the
     * top it needs no {@code CASE WHEN x IS NULL THEN FALSE ELSE ... END}
     * (cel2sql-conformance SPEC.md, "NULL columns"): MySQL's
     * {@code JSON_OVERLAPS(JSON_ARRAY(x), ...)}, and OpenSearch, whose negated membership is
     * {@code NOT x = a AND NOT x = b}. The default is false.
     */
    default boolean literalListMembershipIsNullSafe() {
        return false;
    }

    /**
     * Writes an integer literal that is a branch of a conditional whose other branch is not an
     * integer literal. The default writes it as it is. OpenSearch writes {@code CAST(n AS LONG)}:
     * the branches of a {@code CASE} must have one type there, and an int column is a
     * {@code LONG} where a literal is an {@code INTEGER} (cel2sql-conformance SPEC.md,
     * "Conditionals").
     */
    default void writeConditionalIntLiteral(StringBuilder w, SqlWriter writeLiteral) throws ConversionException {
        writeLiteral.write();
    }

    /**
     * Writes a condition that is constant whatever the row: a boolean literal that is the whole
     * condition, an operand of {@code AND}/{@code OR}/{@code NOT}, the condition of a conditional
     * or a comprehension's predicate, and membership in or {@code exists()}, {@code exists_one()}
     * or {@code all()} over an empty list literal (cel2sql-conformance SPEC.md, "Empty lists").
     * A negated constant condition is written as the other value. The default is {@code TRUE} or
     * {@code FALSE}. OpenSearch writes {@code 1 = 1} or {@code 1 = 0}: its SQL plugin drops a
     * boolean literal that is a condition, so {@code WHERE false} selects every row
     * (SPEC.md, "OpenSearch", "Constant conditions").
     */
    default void writeConstantCondition(StringBuilder w, boolean value) throws ConversionException {
        w.append(value ? "TRUE" : "FALSE");
    }

    /**
     * Whether CEL's {@code !} is written by pushing the negation down to the leaves of its
     * operand instead of as {@code NOT (...)}. The default is false.
     *
     * <p>Where true, {@code !(a && b)} is {@code NOT a OR NOT b} (in parentheses as an operand
     * of {@code AND}), {@code !(a || b)} is {@code NOT a AND NOT b}, {@code !!a} is {@code a}, a
     * comparison takes the inverse operator ({@code =} and {@code !=}, {@code <} and
     * {@code >=}, {@code >} and {@code <=}; {@code IS NULL} and {@code IS NOT NULL}; with a
     * boolean literal, {@link #writeBoolComparison} with the other {@code isNot}),
     * {@code x in [a, b]} is {@code x != a AND x != b}, a boolean column {@code b} is
     * {@code writeBoolComparison(b, false, false)}, {@code contains()}, {@code startsWith()},
     * {@code endsWith()} and {@code matches()} take their negated forms
     * ({@link #writeNegatedContains}, {@link #writeStartsWith} and {@link #writeEndsWith} with
     * {@code negated}, {@link #writeNegatedRegexMatch}, {@link #writeNegatedRegexMatchExpression}),
     * and an {@code exists()} that {@link #existsAsFieldPredicate} writes as a comparison on a
     * list of scalars keeps {@code NOT} before it. Any other operand of {@code !} fails with
     * "Unsupported dialect feature".</p>
     *
     * <p>OpenSearch answers true: its {@code NOT c} is a {@code must_not} query, which selects
     * every document that {@code c} does not match, one whose field is missing or null included,
     * where SQL's {@code NOT} selects nothing for a NULL operand (cel2sql-conformance SPEC.md,
     * "OpenSearch", "Negation").</p>
     */
    default boolean pushesNegationDown() {
        return false;
    }

    /**
     * Writes the negation of {@link #writeContains}, only where {@link #pushesNegationDown}. The
     * default is {@code NOT} before it.
     */
    default void writeNegatedContains(StringBuilder w, SqlWriter writeHaystack, SqlWriter writeNeedle)
            throws ConversionException {
        w.append("NOT ");
        writeContains(w, writeHaystack, writeNeedle);
    }

    /**
     * Writes the negation of {@link #writeRegexMatch}, only where {@link #pushesNegationDown}.
     * The default is {@code NOT} before it.
     */
    default void writeNegatedRegexMatch(StringBuilder w, SqlWriter writeTarget, String pattern, boolean caseInsensitive)
            throws ConversionException {
        w.append("NOT ");
        writeRegexMatch(w, writeTarget, pattern, caseInsensitive);
    }

    /**
     * Writes the negation of {@link #writeRegexMatchExpression}, only where
     * {@link #pushesNegationDown}. The default is {@code NOT} before it.
     */
    default void writeNegatedRegexMatchExpression(StringBuilder w, SqlWriter writeTarget, SqlWriter writePattern)
            throws ConversionException {
        w.append("NOT ");
        writeRegexMatchExpression(w, writeTarget, writePattern);
    }

    /**
     * Whether {@code startsWith()} and {@code endsWith()} are written with {@code LIKE}. The
     * default is true. Where false the converter calls {@link #writeStartsWith} and
     * {@link #writeEndsWith} instead; OpenSearch answers false, since its {@code LIKE} ignores
     * case (cel2sql-conformance SPEC.md, "OpenSearch", "Strings").
     */
    default boolean affixMatchUsesLike() {
        return true;
    }

    /**
     * Writes {@code target.startsWith(prefix)}, or its negation with {@code negated}, where
     * {@link #affixMatchUsesLike} is false. {@code writePrefix} writes any string expression; a
     * literal prefix is written by {@link #writeStringLiteral}, inline also in parameterized
     * mode, as a {@code LIKE} pattern is. The default throws. OpenSearch writes
     * {@code LOCATE(prefix, target) = 1} ({@code != 1} negated).
     */
    default void writeStartsWith(StringBuilder w, SqlWriter writeTarget, SqlWriter writePrefix, boolean negated)
            throws ConversionException {
        throw ConversionException.of("Unsupported dialect feature",
                "startsWith() without LIKE is not implemented by the " + name() + " dialect");
    }

    /**
     * Writes {@code target.endsWith(suffix)}, or its negation with {@code negated}, as
     * {@link #writeStartsWith} does. The default throws. OpenSearch writes
     * {@code LOCATE(REVERSE(suffix), REVERSE(target)) = 1}.
     */
    default void writeEndsWith(StringBuilder w, SqlWriter writeTarget, SqlWriter writeSuffix, boolean negated)
            throws ConversionException {
        throw ConversionException.of("Unsupported dialect feature",
                "endsWith() without LIKE is not implemented by the " + name() + " dialect");
    }

    /** Writes the LIKE escape clause. */
    void writeLikeEscape(StringBuilder w);

    /**
     * Writes CEL's {@code target.startsWith(prefix)} where the prefix is an expression, not a
     * literal: a {@code LIKE} whose pattern escapes the LIKE metacharacters of the prefix at run
     * time and appends {@code %}. The default is
     * {@code target LIKE REPLACE(REPLACE(REPLACE(prefix, '\', '\\'), '%', '\%'), '_', '\_') || '%'}
     * followed by {@link #writeLikeEscape}, with every literal written by
     * {@link #writeStringLiteral}. A dialect where {@code ||} does not join strings overrides it:
     * MySQL writes {@code CONCAT(<escaped prefix>, '%')}.
     */
    default void writeStartsWithExpression(StringBuilder w, SqlWriter writeTarget, SqlWriter writePrefix)
            throws ConversionException {
        writeTarget.write();
        w.append(" LIKE ");
        writeEscapedLikePrefix(w, writePrefix);
        w.append(" || ");
        writeStringLiteral(w, "%");
        writeLikeEscape(w);
    }

    /**
     * Writes {@code REPLACE(REPLACE(REPLACE(prefix, '\', '\\'), '%', '\%'), '_', '\_')}, the
     * prefix with the LIKE metacharacters escaped by a backslash, for
     * {@link #writeStartsWithExpression}.
     */
    default void writeEscapedLikePrefix(StringBuilder w, SqlWriter writePrefix) throws ConversionException {
        w.append("REPLACE(REPLACE(REPLACE(");
        writePrefix.write();
        w.append(", ");
        writeStringLiteral(w, "\\");
        w.append(", ");
        writeStringLiteral(w, "\\\\");
        w.append("), ");
        writeStringLiteral(w, "%");
        w.append(", ");
        writeStringLiteral(w, "\\%");
        w.append("), ");
        writeStringLiteral(w, "_");
        w.append(", ");
        writeStringLiteral(w, "\\_");
        w.append(')');
    }

    /**
     * Writes the 1-based position of {@code needle} in {@code haystack}, 0 when it is absent.
     * The default is {@code POSITION(needle IN haystack)}. SQLite has no {@code POSITION} and
     * writes {@code INSTR(haystack, needle)}; BigQuery writes {@code STRPOS(haystack, needle)}.
     */
    default void writeStringPosition(StringBuilder w, SqlWriter writeNeedle, SqlWriter writeHaystack)
            throws ConversionException {
        w.append("POSITION(");
        writeNeedle.write();
        w.append(" IN ");
        writeHaystack.write();
        w.append(')');
    }

    /**
     * Writes the reverse of a string: {@code REVERSE(x)}, the default. SQLite has no such
     * function and refuses it.
     */
    default void writeReverse(StringBuilder w, SqlWriter writeStr) throws ConversionException {
        w.append("REVERSE(");
        writeStr.write();
        w.append(')');
    }

    /**
     * Writes a CEL int that becomes a start or a length of {@code SUBSTRING}: the operand of
     * {@code charAt()}, the operands of {@code substring()} and the offsets of {@code indexOf()}
     * and {@code lastIndexOf()}. The default writes it as it is. PostgreSQL's {@code SUBSTRING}
     * takes {@code integer} and has no {@code bigint} overload, so it casts anything but an
     * integer literal: a bound {@code long} parameter, which JDBC sends as {@code int8}, a
     * {@code BIGINT} column, or an expression over either.
     */
    default void writeSubstringIntArg(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        writeExpr.write();
    }

    /**
     * Writes the start of {@code substring(start, end)} where it is subtracted in the length,
     * {@code end - start}, when the start is not a literal. It must be subtracted whole, so the
     * default writes {@link #writeSubstringIntArg} in parentheses:
     * {@code LENGTH(name) - (LENGTH(name) - 2)}. PostgreSQL overrides it with
     * {@link #writeSubstringIntArg} alone, whose {@code CAST(x AS INTEGER)} already keeps it in
     * one piece.
     */
    default void writeSubstringIntSubtrahend(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        w.append('(');
        writeSubstringIntArg(w, writeExpr);
        w.append(')');
    }

    /**
     * Whether the offset of {@code indexOf(s, offset)} that is not a literal is also written by
     * {@link #writeSubstringIntArg} where it is added back to the position, not only as the
     * {@code SUBSTRING} start. The default is false. OpenSearch answers true: the branches of a
     * {@code CASE} must have one type there, and its {@code SUBSTRING} position is an
     * {@code INTEGER} where a CEL int is a {@code LONG}.
     */
    default boolean castsIndexOfOffsetSum() {
        return false;
    }

    /**
     * Writes CEL's unary minus of an operand that is not a number literal (a negative number
     * literal is always written as it is). The default is {@code -x}. OpenSearch, whose SQL
     * plugin cannot parse a unary minus of anything but a number, writes {@code 0 - x}; see
     * {@link #isCompoundUnaryMinus}.
     */
    default void writeUnaryMinus(StringBuilder w, SqlWriter writeOperand) throws ConversionException {
        w.append('-');
        writeOperand.write();
    }

    /**
     * Whether the SQL of {@link #writeUnaryMinus} has an operator at its top level, as
     * {@code 0 - x} has: the converter then parenthesizes it as an operand of
     * {@code + - * / %} and of unary minus. The default is false.
     */
    default boolean isCompoundUnaryMinus() {
        return false;
    }

    /** Writes an array membership test. */
    void writeArrayMembership(StringBuilder w, SqlWriter writeElem, SqlWriter writeArray) throws ConversionException;

    /**
     * Writes the membership of a JSON value (a field of a JSON column or variable, read as a
     * comparison reads it) in a list that is not held in JSON. It must be NULL where the value is
     * (a missing key), so that its negation selects nothing either (cel2sql-conformance SPEC.md,
     * "A JSON value in a list"). The default is {@link #writeArrayMembership}. MySQL writes
     * {@code v MEMBER OF(list)}, because its {@code JSON_OVERLAPS(JSON_ARRAY(v), ...)} is false,
     * not NULL, for a NULL {@code v}.
     */
    default void writeJSONValueMembership(StringBuilder w, SqlWriter writeElem, SqlWriter writeArray)
            throws ConversionException {
        writeArrayMembership(w, writeElem, writeArray);
    }

    /**
     * Writes the membership of a JSON value, as in {@link #writeJSONValueMembership}, in a list
     * held in JSON. {@code jsonFunc} is null for a list reached by a nested JSON access, which the
     * default writes by {@link #writeNestedJSONArrayMembership}; otherwise the default is
     * {@link #writeJSONArrayMembership} with it. MySQL writes {@code v MEMBER OF(array)}.
     */
    default void writeJSONValueInJSONArray(StringBuilder w, String jsonFunc, SqlWriter writeElem,
                                           SqlWriter writeArray) throws ConversionException {
        if (jsonFunc == null) {
            writeNestedJSONArrayMembership(w, writeElem, writeArray);
        } else {
            writeJSONArrayMembership(w, jsonFunc, writeElem, writeArray);
        }
    }

    /**
     * {@link #writeJSONValueInJSONArray}, told whether the JSON value sought names a column that a
     * subquery over the list could capture ({@code exposesName}: {@code key}, {@code value},
     * {@code rowid}, ...); SQLite and DuckDB then read it outside the subquery. The default
     * ignores the flag.
     */
    default void writeJSONValueInJSONArray(StringBuilder w, String jsonFunc, SqlWriter writeElem,
                                           boolean exposesName, SqlWriter writeArray) throws ConversionException {
        writeJSONValueInJSONArray(w, jsonFunc, writeElem, writeArray);
    }

    // --- Type Casting ---

    /** Writes a cast to numeric type. */
    void writeCastToNumeric(StringBuilder w);

    /**
     * Writes a JSON value whose CEL type is a number as a number: the extracted text that
     * {@code writeValue} writes, converted wherever it appears (compared with a literal or an
     * expression, or an operand of arithmetic). The default is {@code (value)} followed by
     * {@link #writeCastToNumeric}: {@code (x->>'k')::numeric}, {@code (x->>'$.k') + 0}.
     * BigQuery, which has no {@code ::} cast, writes {@code CAST(value AS FLOAT64)}
     * (cel2sql-conformance SPEC.md, "JSON numbers").
     */
    default void writeJSONNumber(StringBuilder w, SqlWriter writeValue) throws ConversionException {
        w.append('(');
        writeValue.write();
        w.append(')');
        writeCastToNumeric(w);
    }

    /**
     * Writes a JSON value whose CEL type is {@code int}, such as a value of a
     * {@code map<string, int>} variable, as the dialect's integer type, where an integer is needed:
     * an operand of integer {@code /} or {@code %}, or in the argument of {@code timestamp()}, at
     * any depth of the arithmetic that forms it (cel2sql-conformance SPEC.md, "JSON numbers").
     * The default is {@code CAST(value AS <type>)} ({@link #writeTypeName} of {@code celTypeName},
     * {@code "int"} or {@code "uint"}, so that a uint above the largest int does not overflow a
     * signed type: MySQL {@code UNSIGNED}, DuckDB {@code UBIGINT}), one term. OpenSearch, whose
     * value is a {@code long} already, writes {@link #writeJSONNumber}.
     *
     * @see #jsonIntIsOneTerm()
     */
    default void writeJSONInt(StringBuilder w, SqlWriter writeValue, String celTypeName) throws ConversionException {
        w.append("CAST(");
        writeValue.write();
        w.append(" AS ");
        writeTypeName(w, celTypeName);
        w.append(')');
    }

    /**
     * Writes a JSON value whose CEL type is {@code uint}, a value of a {@code map<string,uint>}
     * variable, cast to an exact type wherever it is, compared or an operand of arithmetic: it may
     * be as large as 2^64 - 1, which a {@code DOUBLE} rounds and a signed {@code BIGINT} does not
     * hold (cel2sql-conformance SPEC.md, "JSON uints"). One term. The default is
     * {@code CAST(value AS NUMERIC)} (PostgreSQL, BigQuery); MySQL {@code UNSIGNED}, DuckDB
     * {@code UBIGINT}, Spark {@code DECIMAL(20, 0)}; SQLite and OpenSearch throw.
     */
    default void writeJSONUint(StringBuilder w, SqlWriter writeValue) throws ConversionException {
        w.append("CAST(");
        writeValue.write();
        w.append(" AS NUMERIC)");
    }

    /**
     * The infix operator of {@code /} with a JSON uint operand ({@link #writeJSONUint}), or null
     * to write it with {@link #writeIntDivision}. The default is {@link #intDivisionOperator};
     * PostgreSQL answers null, as its {@code /} of two {@code NUMERIC}s does not truncate and
     * {@code DIV(a, b)} does.
     */
    default String jsonUintDivisionOperator() {
        return intDivisionOperator();
    }

    /**
     * Whether {@code /} with a JSON uint operand has a form. The default is true; Spark answers
     * false, as its {@code div} of a {@code DECIMAL} is a {@code BIGINT}, which wraps around above
     * 2^63 - 1.
     */
    default boolean supportsJSONUintDivision() {
        return true;
    }

    /**
     * Writes a uint literal, given its decimal digits (up to 2^64 - 1). The default writes the
     * digits; BigQuery, whose {@code INT64} literal stops at 2^63 - 1, writes a larger one as
     * {@code NUMERIC '...'} (cel2sql-conformance SPEC.md, "JSON uints").
     */
    default void writeUintLiteral(StringBuilder w, String digits) {
        w.append(digits);
    }

    /**
     * Whether a timestamp accessor ({@link #writeExtract}, with the {@code - 1} of a zero-based
     * one) is of an integer type. The default is true. PostgreSQL answers false: from 14
     * {@code EXTRACT} is {@code numeric}, which {@code /} divides exactly, so as an operand of
     * integer division, at any depth of its arithmetic, the accessor is cast to the integer type,
     * {@code CAST(EXTRACT(YEAR FROM x) AS BIGINT) / 100} (cel2sql-conformance SPEC.md, "Integer
     * division").
     */
    default boolean accessorsAreIntegers() {
        return true;
    }

    /**
     * Whether {@link #writeJSONInt} writes one term, which takes no parentheses of its own as an
     * operand of {@code *}, {@code /} or {@code %}. The default is true, for a cast; OpenSearch
     * answers false and keeps the parentheses of {@link #writeJSONNumber}, {@code ((x.k)) / 2}.
     */
    default boolean jsonIntIsOneTerm() {
        return true;
    }

    /** Writes a type name for CAST expressions. */
    void writeTypeName(StringBuilder w, String celTypeName);

    /** Writes extraction of epoch from a timestamp. */
    void writeEpochExtract(StringBuilder w, SqlWriter writeExpr) throws ConversionException;

    /** Writes a cast to timestamp type. */
    void writeTimestampCast(StringBuilder w, SqlWriter writeExpr) throws ConversionException;

    /**
     * Writes {@code timestamp(n)} of an int {@code n}: the instant {@code n} seconds after the
     * Unix epoch (cel2sql-conformance SPEC.md, "Timestamps from numbers"). {@code writeExpr}
     * writes {@code n} as it stands, the argument of a function. The default is
     * {@link #writeTimestampCast}, which reads seconds on Spark only; every other dialect
     * overrides it: {@code to_timestamp(n)} on PostgreSQL and DuckDB,
     * {@code TIMESTAMP '1970-01-01 00:00:00' + INTERVAL n SECOND} on MySQL (an expression of
     * {@code +}, which a move by a duration follows from the left), {@code FROM_UNIXTIME(n)} on
     * OpenSearch, {@code TIMESTAMP_SECONDS(n)} on BigQuery and {@code datetime(n, 'unixepoch')}
     * on SQLite.
     */
    default void writeTimestampFromUnixSeconds(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        writeTimestampCast(w, writeExpr);
    }

    /**
     * Writes {@code timestamp(s)} of a string literal {@code s}, whose text is {@code literal};
     * {@code writeExpr} writes the literal (inline, or as a bound parameter). The default is
     * {@link #writeTimestampCast}, whatever the fraction of a second. MySQL and SQLite override
     * it (cel2sql-conformance SPEC.md, "Timestamp literals"), since their form for a string that is
     * not a literal drops or rounds a fraction: MySQL writes {@code CAST(s AS DATETIME(6))} for a
     * fraction that is not all zeros, and SQLite {@code strftime('%Y-%m-%d %H:%M:%f', s)} for one
     * of one to three digits and fails for a finer one.
     *
     * @see SqlEmitters#timestampFractionDigits(String)
     */
    default void writeTimestampLiteralCast(StringBuilder w, String literal, SqlWriter writeExpr)
            throws ConversionException {
        writeTimestampCast(w, writeExpr);
    }

    /**
     * One side of a comparison of two timestamps, as the converter hands it to
     * {@link #writeTimestampComparisonOperand}.
     *
     * @param write   writes the timestamp: for a literal, {@code timestamp(s)} of a string literal
     *                {@code s}, it writes {@code s} alone, inline or as a bound parameter; for
     *                {@code timestamp(x)} of a value that is not a timestamp, such as a string
     *                that is not a literal or a {@code dyn} JSON value, {@code x} alone; for any
     *                other timestamp, the expression as the dialect otherwise writes it, an
     *                identity cast {@code timestamp(ts)} stepped through
     * @param literal the text of {@code s} for a literal, null otherwise
     * @param moves   the durations the timestamp is moved by, in order ({@code x + d1 - d2} has
     *                two); empty for an operand that is not timestamp arithmetic
     * @param unixSeconds true when {@code write} writes an int {@code n}, the argument of
     *                {@code timestamp(n)}: the instant {@code n} seconds after the Unix epoch
     *                (cel2sql-conformance SPEC.md, "Timestamps from numbers")
     */
    record TimestampOperand(SqlWriter write, String literal, java.util.List<TimestampMove> moves,
                            boolean unixSeconds) {
        /** An operand that is not {@code timestamp(n)} of an int. */
        public TimestampOperand(SqlWriter write, String literal, java.util.List<TimestampMove> moves) {
            this(write, literal, moves, false);
        }
    }

    /**
     * A duration or an interval added to or subtracted from a timestamp in a
     * {@link TimestampOperand}.
     *
     * @param op       {@code "+"} or {@code "-"}
     * @param write    writes the duration, as {@link #writeDuration} does, or the interval, as
     *                 {@link #writeInterval} does
     * @param interval true for an interval from {@code interval(n, part)} of the
     *                 {@code sql-datetime} environment, false for a duration
     */
    record TimestampMove(String op, SqlWriter write, boolean interval) {
        /** A move by a duration. */
        public TimestampMove(String op, SqlWriter write) {
            this(op, write, false);
        }
    }

    /**
     * Whether a comparison of two timestamps ({@code ==}, {@code !=}, {@code <}, {@code <=},
     * {@code >}, {@code >=}, the null-safe forms included) writes each side through
     * {@link #writeTimestampComparisonOperand}, comparing a value computed from each side rather
     * than the sides as they are written. The default is false. SQLite answers true: it holds a
     * timestamp as text, which compares as time only when both sides have as many digits in
     * their fraction of a second (cel2sql-conformance SPEC.md, "Timestamp comparisons on
     * SQLite").
     */
    default boolean comparesTimestampsByValue() {
        return false;
    }

    /**
     * Writes one side of a comparison of two timestamps, where
     * {@link #comparesTimestampsByValue()}. The default writes it as it is written elsewhere:
     * {@link #writeTimestampLiteralCast} for a literal, then {@link #writeTimestampArithmetic}
     * for each move. SQLite writes {@code julianday(x, m1, m2, ...)}.
     *
     * @throws ConversionException for a literal the dialect cannot hold
     */
    default void writeTimestampComparisonOperand(StringBuilder w, TimestampOperand operand)
            throws ConversionException {
        SqlWriter timestamp = operand.literal() != null
                ? () -> writeTimestampLiteralCast(w, operand.literal(), operand.write())
                : operand.unixSeconds() ? () -> writeTimestampFromUnixSeconds(w, operand.write())
                : operand.write();
        for (TimestampMove move : operand.moves()) {
            SqlWriter base = timestamp;
            timestamp = move.interval()
                    ? () -> writeTimestampIntervalArithmetic(w, move.op(), base, move.write())
                    : () -> writeTimestampArithmetic(w, move.op(), base, move.write());
        }
        timestamp.write();
    }

    /**
     * Writes the conversion of a boolean expression to an integer: CEL {@code int(bool)}.
     * The default is {@code CAST(expr AS <int type>)}. A dialect overrides it when its
     * integer type cannot be cast from a boolean.
     */
    default void writeBoolToIntCast(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        w.append("CAST(");
        writeExpr.write();
        w.append(" AS ");
        writeTypeName(w, "int");
        w.append(')');
    }

    /**
     * Writes the conversion of a boolean expression to a string: CEL {@code string(bool)},
     * which is {@code "true"} or {@code "false"}, and NULL for a NULL boolean. The default is
     * {@code CAST(expr AS <string type>)}. A dialect whose booleans are the integers 1 and 0
     * overrides it, because the cast would give {@code '1'} or {@code '0'}; see
     * {@link SqlEmitters#writeBoolNameCase}.
     *
     * @param writeExpr    writes the boolean expression
     * @param writeNotExpr writes its negation, {@code NOT expr}, with parentheses where the
     *                     expression needs them; null when the expression is a boolean literal,
     *                     which cannot be NULL
     */
    default void writeBoolToStringCast(StringBuilder w, SqlWriter writeExpr, SqlWriter writeNotExpr)
            throws ConversionException {
        w.append("CAST(");
        writeExpr.write();
        w.append(" AS ");
        writeTypeName(w, "string");
        w.append(')');
    }

    // --- Arrays ---

    /** Writes the opening of an array literal. */
    void writeArrayLiteralOpen(StringBuilder w);

    /** Writes the closing of an array literal. */
    void writeArrayLiteralClose(StringBuilder w);

    /** Writes an array length expression. */
    void writeArrayLength(StringBuilder w, int dimension, SqlWriter writeExpr) throws ConversionException;

    /**
     * Writes the length of the array a {@code split()} gives, {@code size(s.split(d))} (with or
     * without a limit). The split of a NULL string is NULL, and so is its length, as CEL fails on
     * {@code null.split(d)}: no {@code COALESCE(..., 0)} goes around it (the conformance suite's
     * SPEC.md, "Splitting a string"). The default is {@link #writeArrayLength}; a dialect whose
     * array length takes a {@code COALESCE} overrides this: PostgreSQL {@code CARDINALITY(x)}
     * (0 for an empty array, where {@code ARRAY_LENGTH(x, 1)} is NULL), DuckDB
     * {@code array_length(x)}, Spark {@code array_size(x)}.
     *
     * <p>It is the dialect's NULL-preserving list length, and the converter uses it wherever a
     * list that may be NULL must keep its NULL: by default for a list column
     * ({@link #writeListColumnLength}), and where comprehensions are higher-order functions
     * ({@link #writesComprehensionsAsHigherOrderFunctions}) for {@code size()} of a
     * {@code map()} or {@code filter()} and for the count of {@code exists_one()},
     * {@code <length>(filter(L, x -> p)) = 1}.</p>
     */
    default void writeSplitLength(StringBuilder w, SqlWriter writeSplit) throws ConversionException {
        writeArrayLength(w, 1, writeSplit);
    }

    /**
     * Writes {@code size()} of a column of a native list type, NULL for a NULL list as CEL fails
     * on {@code size(null)}: no {@code COALESCE(..., 0)} (cel2sql-conformance SPEC.md, "NULL list
     * columns"). The default is {@link #writeSplitLength}, the bare length (PostgreSQL
     * {@code CARDINALITY(x)}, DuckDB {@code array_length(x)}, BigQuery {@code ARRAY_LENGTH(x)},
     * Spark {@code size(x)}); MySQL writes {@code JSON_LENGTH(x)} and SQLite
     * {@code json_array_length(x)}.
     */
    default void writeListColumnLength(StringBuilder w, SqlWriter writeList) throws ConversionException {
        writeSplitLength(w, writeList);
    }

    /**
     * Writes {@code size()} of a computed list of lists, such as a concatenation: the number of
     * its elements, its first dimension, NULL for a NULL list. The default is
     * {@link #writeListColumnLength}, which counts the top-level elements on every dialect but
     * PostgreSQL, whose {@code CARDINALITY} counts every scalar of a multidimensional array
     * (6 for {@code ARRAY[[1,2],[3,4]] || ARRAY[[5,6]]}); it writes
     * {@code COALESCE(ARRAY_LENGTH(x, 1), CARDINALITY(x))}, 0 for an empty array, with
     * {@code writeList} written twice.
     */
    default void writeNestedListLength(StringBuilder w, SqlWriter writeList) throws ConversionException {
        writeListColumnLength(w, writeList);
    }

    /**
     * Whether the aggregate that builds the result of {@code map()} or {@code filter()} is NULL
     * over no rows. The default is false; MySQL answers true, as {@code JSON_ARRAYAGG} of no rows
     * is NULL: an operand of list concatenation that is such a result is then written
     * {@code COALESCE(..., JSON_ARRAY())}, guarded so that a NULL source list stays NULL.
     */
    default boolean emptyListAggregateIsNull() {
        return false;
    }

    /**
     * Whether {@link #writeListConcat} takes a NULL list as an empty one, so that a concatenation
     * is written {@code CASE WHEN T(a) AND T(b) THEN a || b END}, {@code T} the NULL test of a
     * list (cel2sql-conformance SPEC.md, "NULL lists in a concatenation"). The default is false;
     * PostgreSQL answers true, {@code ARRAY['a'] || NULL::text[]} being {@code {a}}.
     */
    default boolean concatenationTakesNullAsEmpty() {
        return false;
    }

    /**
     * Whether a {@code map()} or {@code filter()} that is an operand of list concatenation, or a
     * branch of a conditional that is one, is guarded in place,
     * {@code CASE WHEN T(r) THEN <form> END}, {@code r} its source list: its subquery over a NULL
     * list gives an empty list, which the concatenation would join (cel2sql-conformance SPEC.md,
     * "NULL lists in a concatenation"). The default is false; MySQL and DuckDB answer true.
     */
    default boolean guardsConcatenationAggregates() {
        return false;
    }

    /**
     * Whether {@link #writeListConcat} is a function whose operands are arguments, written without
     * parentheses of their own. The default is false; MySQL ({@code JSON_MERGE_PRESERVE}) answers
     * true.
     */
    default boolean listConcatIsFunction() {
        return false;
    }


    /**
     * Whether a duration outside timestamp arithmetic is a value that compares by length: either
     * side of {@code duration("10s") > duration("9s")}, or the difference of two timestamps
     * (cel2sql-conformance SPEC.md, "Durations outside timestamp arithmetic"). The default is
     * true, an interval. MySQL, SQLite and OpenSearch answer false, and conversion of such a
     * duration fails there: MySQL has no interval value, a SQLite duration is a modifier string
     * that compares as text, and OpenSearch compares an interval of microseconds wrongly and has
     * no {@code -} of two timestamps.
     */
    default boolean supportsDurationValues() {
        return true;
    }

    /**
     * Whether membership in a repeated JSON field of a row-typed variable ({@code product.notes})
     * away from the top needs {@code CASE WHEN <field> IS NOT NULL THEN ... END}, because its form
     * is false, not NULL, for a NULL field (cel2sql-conformance SPEC.md, "NULL list columns").
     * The default is true (PostgreSQL's {@code = ANY(ARRAY(SELECT ...))}, SQLite's and DuckDB's
     * {@code EXISTS}, BigQuery's {@code IN UNNEST}); MySQL ({@code JSON_OVERLAPS}) and Spark
     * ({@code array_contains}) answer false.
     */
    default boolean jsonColumnMembershipNeedsGuard() {
        return true;
    }

    /**
     * Whether a list may hold lists ({@code list<list<string>>}, or {@code map()} with a list for
     * each element). The default is true; BigQuery answers false, as it has no array of arrays,
     * and conversion of such a list fails there (cel2sql-conformance SPEC.md, "Lists of lists").
     */
    default boolean supportsListsOfLists() {
        return true;
    }

    /**
     * Whether membership in a conditional of lists, {@code x in (c ? a : b)}, can be written. The
     * default is true; OpenSearch answers false, as it runs a {@code CASE} as a script that reads
     * only the first value of a list field (cel2sql-conformance SPEC.md, "Limits").
     */
    default boolean supportsConditionalListMembership() {
        return true;
    }

    /**
     * Writes an empty list literal that is a branch of a conditional, which takes its type from
     * the other branches (cel2sql-conformance SPEC.md, "NULL lists in a concatenation"). The
     * default is the empty array literal ({@code []}, {@code array()}, {@code JSON_ARRAY()});
     * PostgreSQL writes {@code '{}'}, since {@code ARRAY[]} has no type there.
     */
    default void writeEmptyBranchArray(StringBuilder w) {
        writeArrayLiteralOpen(w);
        writeArrayLiteralClose(w);
    }

    /**
     * Writes an accessor of a duration {@code d}: its whole number of hours ({@code part}
     * {@code HOUR}), minutes ({@code MINUTE}), seconds ({@code SECOND}) or milliseconds
     * ({@code MILLISECOND}), truncated toward zero, not a field of it (cel2sql-conformance
     * SPEC.md, "Duration accessors"). The default is PostgreSQL's
     * {@code TRUNC(EXTRACT(EPOCH FROM d) / 60)}, {@code TRUNC(EXTRACT(EPOCH FROM d))} for seconds
     * and {@code TRUNC(EXTRACT(EPOCH FROM d) * 1000)} for milliseconds. {@code compound} is true
     * where {@code d} is an operator expression ({@code updated_at - created_at}), which a form
     * that adds it to something must parenthesize. Called only where
     * {@link #supportsDurationValues} is true.
     */
    default void writeDurationTotal(StringBuilder w, String part, SqlWriter writeDuration, boolean compound)
            throws ConversionException {
        w.append("TRUNC(EXTRACT(EPOCH FROM ");
        writeDuration.write();
        w.append(')');
        switch (part) {
            case "HOUR" -> w.append(" / 3600");
            case "MINUTE" -> w.append(" / 60");
            case "MILLISECOND" -> w.append(" * 1000");
            default -> { }
        }
        w.append(')');
    }

    /**
     * Whether {@link #writeDurationTotal} is of an integer type. The default is true. PostgreSQL
     * ({@code numeric}, whose {@code /} divides exactly: 30 / 4 is 7.5) answers false: as an
     * operand of integer {@code /} or {@code %}, at any depth of its arithmetic, the total is
     * cast to the integer type.
     */
    default boolean durationTotalIsInteger() {
        return true;
    }

    /**
     * Whether {@link #writeDurationTotal} has an operator at its top level, so that as an operand
     * of arithmetic it is parenthesized. The default is false; Spark's {@code ... div n} and
     * DuckDB's {@code ... // n} are.
     */
    default boolean isCompoundDurationTotal() {
        return false;
    }

    /** The number of microseconds in a duration accessor's unit, for the forms that divide microseconds. */
    static long durationPartMicros(String part) {
        return switch (part) {
            case "HOUR" -> 3_600_000_000L;
            case "MINUTE" -> 60_000_000L;
            case "SECOND" -> 1_000_000L;
            default -> 1_000L;
        };
    }

    /**
     * Whether a column of a native list type can be NULL, so that {@code all()} over it, and
     * {@code exists()} and {@code exists_one()} away from the top, are guarded
     * {@code CASE WHEN x IS NOT NULL THEN ... END} (cel2sql-conformance SPEC.md, "NULL list
     * columns"). The default is true. BigQuery answers false: it stores no NULL array.
     */
    default boolean listColumnsCanBeNull() {
        return true;
    }

    /**
     * Whether membership in a column of a native list type away from the top is guarded
     * {@code CASE WHEN x IS NOT NULL THEN ... END}, because the dialect's form is false, not NULL,
     * for a NULL list: SQLite's {@code IN (SELECT value FROM json_each(NULL))} and DuckDB's
     * {@code = ANY(NULL)} (cel2sql-conformance SPEC.md, "NULL list columns"). The default is false.
     */
    default boolean listColumnMembershipNeedsGuard() {
        return false;
    }

    /**
     * Whether membership in a concatenation away from the top is guarded by the concatenation's
     * NULL test, as the dialect's form is false, not NULL, for a NULL list (cel2sql-conformance
     * SPEC.md, "NULL lists in a concatenation"). The default is
     * {@link #listColumnMembershipNeedsGuard}; BigQuery, whose {@code IN UNNEST(NULL)} is false,
     * answers true too.
     */
    default boolean concatenationMembershipNeedsGuard() {
        return listColumnMembershipNeedsGuard();
    }

    /** Writes a list index expression with dynamic index. */
    void writeListIndex(StringBuilder w, SqlWriter writeArray, SqlWriter writeIndex) throws ConversionException;

    /** Writes a constant list index (converts 0-indexed to dialect-appropriate). */
    void writeListIndexConst(StringBuilder w, SqlWriter writeArray, long index) throws ConversionException;

    /**
     * Writes an element of a list of strings, read as text (cel2sql-conformance SPEC.md, "Indexes
     * into lists of strings on MySQL"). {@code writeIndex} is null for the literal {@code index};
     * {@code column} is true where the list is a column or field. The default is
     * {@link #writeListIndex} or {@link #writeListIndexConst}. MySQL, whose {@code JSON_EXTRACT}
     * keeps a string's quotes, writes {@code l->>'$[0]'} for a column at a literal index and
     * {@code JSON_UNQUOTE(JSON_EXTRACT(l, p))} otherwise.
     */
    default void writeTextListIndex(StringBuilder w, SqlWriter writeArray, SqlWriter writeIndex, long index,
                                    boolean column) throws ConversionException {
        if (writeIndex == null) {
            writeListIndexConst(w, writeArray, index);
        } else {
            writeListIndex(w, writeArray, writeIndex);
        }
    }

    /**
     * Whether a list that is indexed is written in parentheses unless it is a variable or a
     * field. The converter always parenthesizes an operator expression ({@code (a + b)[1]});
     * a dialect that returns true also parenthesizes anything else, such as a list literal or a
     * function call: PostgreSQL rejects {@code ARRAY[1, 2, 3][1]} and accepts
     * {@code (ARRAY[1, 2, 3])[1]}, while {@code string_list[1]} needs none. Default false.
     */
    default boolean parenthesizesListIndexOperand() {
        return false;
    }

    /** Writes an empty typed array literal. */
    void writeEmptyTypedArray(StringBuilder w, String typeName);

    // --- JSON ---

    /** Writes JSON field access. */
    void writeJSONFieldAccess(StringBuilder w, SqlWriter writeBase, String fieldName, boolean isFinal) throws ConversionException;

    /**
     * Writes access to a value inside a JSON column or variable: {@code path} holds the keys
     * from the JSON value that {@code writeBase} writes down to the field, at least one.
     * {@code isFinal} asks for the last step as text; every earlier step must yield JSON.
     *
     * <p>The default chains {@link #writeJSONFieldAccess} once per key, with {@code isFinal}
     * false for all but the last. A dialect whose JSON operators cannot be chained, or whose
     * chain needs parentheses, overrides it.</p>
     */
    default void writeJSONPathAccess(StringBuilder w, SqlWriter writeBase, List<String> path, boolean isFinal)
            throws ConversionException {
        if (path.isEmpty()) {
            throw new IllegalArgumentException("a JSON path needs at least one key");
        }
        writeJSONPathStep(this, w, writeBase, path, path.size(), isFinal);
    }

    /**
     * Writes a JSON access, as {@link #writeJSONPathAccess} does, that is an operand of a
     * comparison ({@code =}, {@code !=}, {@code <}, {@code <=}, {@code >}, {@code >=},
     * {@code IS [NOT] NULL/TRUE/FALSE}, {@code IN}, {@code = ANY}) in a place where something
     * may precede it in the same expression. The converter calls
     * {@link #writeJSONPathAccess} instead in the two places where nothing can: the left
     * operand of a comparison that is the whole condition, or the whole of a parenthesized
     * group, as the operand of {@code NOT} is.
     *
     * <p>The default is {@link #writeJSONPathAccess}. DuckDB overrides it: before 2.0 its
     * {@code ->} and {@code ->>} bind more loosely than an operator to their left, so
     * {@code age > 30 AND page->>'title' = 'test'} and {@code 'test' = page->>'title'} are
     * misread there, and a single-step access is parenthesized (cel2sql-conformance SPEC.md,
     * "JSON access on DuckDB").</p>
     */
    default void writeJSONComparisonOperand(StringBuilder w, SqlWriter writeBase, List<String> path, boolean isFinal)
            throws ConversionException {
        writeJSONPathAccess(w, writeBase, path, isFinal);
    }

    /**
     * Writes element {@code index} (from 0) of the list at {@code path} (at least one key) inside
     * the JSON value {@code writeBase}, as text: the index is a step of the path
     * (cel2sql-conformance SPEC.md, "JSON lists"). The default is {@link #writeJSONPathAccess} of
     * the path with the index as its last step, read as text: PostgreSQL's
     * {@code doc->'labels'->>0}.
     */
    default void writeJSONListIndex(StringBuilder w, SqlWriter writeBase, List<String> path, long index)
            throws ConversionException {
        writeJSONPathAccess(w, writeBase, JSONPath.of(path).copy().addIndex(index), true);
    }

    /**
     * Writes a JSON access, as {@link #writeJSONPathAccess} does, that is an operand of string
     * concatenation. The default is {@link #writeJSONPathAccess}. PostgreSQL overrides it:
     * {@code ->>} and {@code ||} have the same precedence there and associate to the left, so
     * {@code 'x' || page->>'title'} is {@code ('x' || page)->>'title'}, and the right operand
     * is parenthesized. DuckDB writes {@link #writeJSONComparisonOperand}, because before 2.0
     * its {@code ->>} binds more loosely than an operator on either side.
     *
     * @param leftOperand true for the left operand of the concatenation
     */
    default void writeJSONConcatOperand(StringBuilder w, SqlWriter writeBase, List<String> path, boolean isFinal,
                                        boolean leftOperand) throws ConversionException {
        writeJSONPathAccess(w, writeBase, path, isFinal);
    }

    /**
     * Writes an element of a list held in JSON ({@link #writeJSONListIndex}, read as text) as an
     * operand of a comparison that something may precede, as {@link #writeJSONComparisonOperand}
     * writes a key. The default writes it as it is. DuckDB parenthesizes it, {@code (slots->>0)}.
     */
    default void writeJSONListIndexComparisonOperand(StringBuilder w, SqlWriter writeElement)
            throws ConversionException {
        writeElement.write();
    }

    /**
     * Writes an element of a list held in JSON ({@link #writeJSONListIndex}, read as text) as an
     * operand of string concatenation; {@code leftOperand} says which side it is on. The default
     * writes it as it is. PostgreSQL parenthesizes a right operand, as
     * {@link #writeJSONConcatOperand} does: {@code ||}, {@code ->} and {@code ->>} bind alike, from
     * the left, so {@code 'prefix' || doc->'labels'->>0} would concatenate {@code 'prefix'} with
     * the document.
     */
    default void writeJSONListIndexConcatOperand(StringBuilder w, SqlWriter writeElement, boolean leftOperand)
            throws ConversionException {
        writeElement.write();
    }

    /**
     * Whether step {@code i} of {@code path} is a list index rather than a key: only a
     * {@link JSONPath} holds indexes, and it records which steps they are by position, not by
     * their text (cel2sql-conformance SPEC.md, "JSON key chains", "A chain after a list index").
     * Every step of any other list is a key, so a key is never written as an index, whatever
     * text it holds.
     */
    static boolean isJSONListIndexStep(List<String> path, int i) {
        return path instanceof JSONPath p && p.isIndex(i);
    }

    /**
     * The writer of step {@code i} of {@code path} if it is a list index computed at run time
     * ({@link JSONPath#prependComputedIndex}), which writes the int {@code K}, otherwise null.
     */
    static SqlWriter computedJSONListIndex(List<String> path, int i) {
        return path instanceof JSONPath p ? p.computedIndex(i) : null;
    }

    /** Whether any step of {@code path} is a computed list index ({@link #computedJSONListIndex}). */
    static boolean hasComputedJSONListIndex(List<String> path) {
        return path instanceof JSONPath p && p.hasComputedIndex();
    }

    /**
     * Whether the JSON value {@code path} starts from is {@code jsonb} ({@link JSONPath#isJSONB});
     * true for a path of keys only.
     */
    static boolean isJSONBPath(List<String> path) {
        return !(path instanceof JSONPath p) || p.isJSONB();
    }

    /**
     * {@code path} as a {@link JSONPath} whose {@link JSONPath#isJSONB} is {@code isJSONB}, a copy
     * where it is a {@code JSONPath} already: for a helper given a plain list and the flag.
     */
    static JSONPath jsonPathOf(List<String> path, boolean isJSONB) {
        return JSONPath.of(path).copy().withJSONB(isJSONB);
    }

    /** Whether any step of {@code path} is a list index ({@link #isJSONListIndexStep(List, int)}). */
    static boolean hasJSONListIndexStep(List<String> path) {
        return path instanceof JSONPath p && p.hasIndex();
    }

    /**
     * The text of step {@code i} of {@code path} in the {@code $.a.b} syntax: {@code [0]} for a
     * list index ({@link #isJSONListIndexStep(List, int)}), otherwise {@code .} and
     * {@code escaped}, the key as the dialect escapes it for the SQL string the path stands in.
     * The syntax has no room for a key that is not a plain name ({@code a.b}, {@code [0]},
     * {@code a b}), so such a key fails with "Invalid field name" here too, whoever calls.
     */
    static String jsonPathStep(List<String> path, int i, String escaped) throws ConversionException {
        if (computedJSONListIndex(path, i) != null) {
            // A computed index has no text: the path is written by SqlEmitters.writeJsonPathString.
            throw new IllegalStateException("a computed list index of a JSON path written as text");
        }
        if (isJSONListIndexStep(path, i)) {
            return "[" + path.get(i) + "]";
        }
        String key = path.get(i);
        if (key == null || !PLAIN_NAME.matcher(key).matches()) {
            throw ConversionException.of("Invalid field name", String.format(
                    "JSON key \"%s\" must start with a letter or underscore and contain only "
                            + "alphanumeric characters and underscores", key));
        }
        return "." + escaped;
    }

    /**
     * Writes element {@code index} of the JSON list {@code writeBase} as a step of a path, JSON
     * where more steps follow and text where {@code isFinal}: the default is the arrow of
     * PostgreSQL and DuckDB, {@code ->0} and {@code ->>0}. It is the index step of the default
     * {@link #writeJSONPathAccess}, as {@link #writeJSONFieldAccess} is its key step. OpenSearch,
     * which has no list index, fails.
     */
    default void writeJSONListIndexStep(StringBuilder w, SqlWriter writeBase, long index, boolean isFinal)
            throws ConversionException {
        writeBase.write();
        w.append(isFinal ? "->>" : "->").append(index);
    }

    /**
     * Writes element {@code K} of the JSON list {@code writeBase}, {@code K} a computed index
     * ({@link #computedJSONListIndex}), as a step of a path: the default is the arrow of
     * PostgreSQL and DuckDB, {@code ->(K)} and {@code ->>(K)}, NULL for a NULL {@code K}.
     */
    default void writeJSONComputedIndexStep(StringBuilder w, SqlWriter writeBase, SqlWriter writeIndex,
                                            boolean isFinal) throws ConversionException {
        writeBase.write();
        w.append(isFinal ? "->>(" : "->(");
        writeIndex.write();
        w.append(')');
    }

    /**
     * Writes the int {@code K} of a list index computed at run time, NULL wherever CEL fails on the
     * index (cel2sql-conformance SPEC.md, "Computed list indexes", "An index into a JSON list").
     * With {@code integral}, {@code writeValue} is an int, and {@code K} is
     * {@code CASE WHEN i BETWEEN 0 AND 2147483647 THEN i END}; otherwise it is a number that may be
     * a fraction, {@code CASE WHEN v BETWEEN 0 AND 2147483647 AND v = FLOOR(v) THEN CAST(v AS int)
     * END}, inside {@code CASE WHEN <numberTest> THEN ... END} where {@code writeNumberTest} is not
     * null. The bound is PostgreSQL's int4, which its {@code ->} takes. The default names the int
     * {@link #computedIndexIntType()} and casts only a fraction.
     */
    default void writeComputedListIndex(StringBuilder w, SqlWriter writeNumberTest, SqlWriter writeValue,
                                        boolean integral) throws ConversionException {
        if (integral) {
            w.append("CASE WHEN ");
            writeValue.write();
            w.append(" BETWEEN 0 AND 2147483647 THEN ");
            writeComputedIntIndexValue(w, writeValue);
            w.append(" END");
            return;
        }
        if (writeNumberTest != null) {
            w.append("CASE WHEN ");
            writeNumberTest.write();
            w.append(" THEN ");
        }
        w.append("CASE WHEN ");
        writeValue.write();
        w.append(" BETWEEN 0 AND 2147483647 AND ");
        writeValue.write();
        w.append(" = FLOOR(");
        writeValue.write();
        w.append(") THEN CAST(");
        writeValue.write();
        w.append(" AS ").append(computedIndexIntType()).append(") END");
        if (writeNumberTest != null) {
            w.append(" END");
        }
    }

    /** The int an int index is, in the {@code THEN} of {@link #writeComputedListIndex}: the default is the value. */
    default void writeComputedIntIndexValue(StringBuilder w, SqlWriter writeValue) throws ConversionException {
        writeValue.write();
    }

    /** The integer type a computed index that may be a fraction is cast to. The default is {@code INTEGER}. */
    default String computedIndexIntType() {
        return "INTEGER";
    }

    /**
     * Whether an index read from JSON is tested for being a JSON number
     * ({@link #writeJSONIndexNumberTest}). The default is true. Spark answers false: its
     * {@link #writeJSONIndexValue} is NULL for any other type already.
     */
    default boolean jsonIndexNeedsNumberTest() {
        return true;
    }

    /**
     * Writes the test that the value at {@code path} inside {@code writeBase} is a JSON number, for
     * an index read from JSON ({@link #writeComputedListIndex}). The default fails.
     */
    default void writeJSONIndexNumberTest(StringBuilder w, SqlWriter writeBase, List<String> path)
            throws ConversionException {
        throw ConversionException.of("Unsupported dialect feature",
                "a list index read from JSON is not supported by the " + name() + " dialect");
    }

    /**
     * Writes the number at {@code path} inside {@code writeBase}, an index read from JSON, as
     * {@code v} of {@link #writeComputedListIndex}. The default is {@link #writeJSONNumber} of the
     * value read as text.
     */
    default void writeJSONIndexValue(StringBuilder w, SqlWriter writeBase, List<String> path)
            throws ConversionException {
        writeJSONNumber(w, () -> writeJSONPathAccess(w, writeBase, path, true));
    }

    /**
     * Writes the JSON null test of the JSON value {@code writeJSON}: {@code jsonb_typeof(X) = 'null'}
     * and its like, for a read that reads nothing ({@link JSONPath#readsNothing}), whose JSON is
     * {@code NULL}. {@code isJSONB} as for {@link #writeJSONNullTest}. The default fails.
     */
    default void writeJSONNullTestOf(StringBuilder w, SqlWriter writeJSON, boolean isJSONB)
            throws ConversionException {
        throw ConversionException.of("Unsupported dialect feature",
                "a JSON null test is not supported by the " + name() + " dialect");
    }

    private static void writeJSONPathStep(Dialect dialect, StringBuilder w, SqlWriter writeBase, List<String> path,
                                          int length, boolean isFinal) throws ConversionException {
        SqlWriter inner = length == 1 ? writeBase
                : () -> writeJSONPathStep(dialect, w, writeBase, path, length - 1, false);
        SqlWriter computed = computedJSONListIndex(path, length - 1);
        if (computed != null) {
            dialect.writeJSONComputedIndexStep(w, inner, computed, isFinal);
        } else if (isJSONListIndexStep(path, length - 1)) {
            dialect.writeJSONListIndexStep(w, inner, Long.parseLong(path.get(length - 1)), isFinal);
        } else {
            dialect.writeJSONFieldAccess(w, inner, path.get(length - 1), isFinal);
        }
    }

    /**
     * Writes {@code v in X} for a {@code dyn} JSON value {@code X}, the value at {@code path} (keys
     * and list indexes, possibly none) inside {@code writeRoot}: a {@code CASE} on its JSON type,
     * an array testing its elements, an object its keys, and NULL for any other value or a missing
     * one, as CEL fails there (cel2sql-conformance SPEC.md, "JSON lists", "Membership in a
     * {@code dyn} value"). {@code writeElem} writes the value sought, never into a path. With
     * {@code coalesce} the list branch is {@code COALESCE(<form>, FALSE)} (away from the top, where
     * {@link #jsonArrayMembershipNeedsCoalesce}). With {@code objectOnly}, for a value whose CEL type
     * is a map, only the object branch is written, under a test that the value is an object. The
     * default fails: OpenSearch has no membership in a JSON value.
     */
    default void writeDynJSONMembership(StringBuilder w, SqlWriter writeElem, SqlWriter writeRoot, List<String> path,
                                        boolean coalesce, boolean objectOnly) throws ConversionException {
        throw ConversionException.of("Unsupported dialect feature",
                "membership in a JSON value is not supported by the " + name() + " dialect");
    }

    /**
     * {@link #writeDynJSONMembership}, told whether the value sought is a literal or a bound
     * parameter ({@code elemIsLiteral}). A value that is not may name a column, such as
     * {@code key} or {@code value}, that a subquery over {@code json_each} would capture: SQLite
     * and DuckDB then write {@code e IN (SELECT key FROM json_each(X))}, the value outside the
     * subquery. The default ignores the flag.
     */
    default void writeDynJSONMembership(StringBuilder w, SqlWriter writeElem, boolean elemIsLiteral,
                                        SqlWriter writeRoot, List<String> path, boolean coalesce,
                                        boolean objectOnly) throws ConversionException {
        writeDynJSONMembership(w, writeElem, writeRoot, path, coalesce, objectOnly);
    }

    /**
     * {@link #writeJSONArrayMembership}, told whether the value sought is a literal or a bound
     * parameter, as {@link #writeDynJSONMembership(StringBuilder, SqlWriter, boolean, SqlWriter,
     * List, boolean, boolean)} is. The default ignores the flag.
     */
    default void writeJSONArrayMembership(StringBuilder w, String jsonFunc, SqlWriter writeElem,
                                          boolean elemIsLiteral, SqlWriter writeArray) throws ConversionException {
        writeJSONArrayMembership(w, jsonFunc, writeElem, writeArray);
    }

    /**
     * {@link #writeNestedJSONArrayMembership}, told whether the value sought is a literal or a
     * bound parameter. The default ignores the flag.
     */
    default void writeNestedJSONArrayMembership(StringBuilder w, SqlWriter writeElem, boolean elemIsLiteral,
                                                SqlWriter writeArray) throws ConversionException {
        writeNestedJSONArrayMembership(w, writeElem, writeArray);
    }

    /**
     * Writes {@code v in r} for {@code r} the element {@code iterVar} of a comprehension over a JSON
     * list, written by {@code writeRoot}: {@link #writeDynJSONMembership} of the element itself. The
     * default is that. SQLite tests the element's {@code type} column, as {@code json_type(r.value)}
     * fails on a string element; Spark refuses, as it cannot tell a string holding JSON text from
     * a list or an object (cel2sql-conformance SPEC.md, "has() on a loop element").
     */
    default void writeDynJSONElementMembership(StringBuilder w, SqlWriter writeElem, boolean elemIsLiteral,
                                               String iterVar, SqlWriter writeRoot, boolean coalesce)
            throws ConversionException {
        writeDynJSONMembership(w, writeElem, elemIsLiteral, writeRoot, List.of(), coalesce, false);
    }

    /**
     * Whether {@link #writeDynJSONMembership} with {@code objectOnly}, on a path without a list
     * index, writes one function call, which {@code NOT} takes without parentheses. The default is
     * false; Spark's {@code map_contains_key(...)} answers true.
     */
    default boolean writesJSONObjectMembershipAsCall() {
        return false;
    }

    /**
     * Writes {@code CASE <typeOf> WHEN <array> THEN <arrayForm> WHEN <object> THEN <objectForm> END},
     * the list branch in {@code COALESCE(..., FALSE)} where {@code coalesce}, or, with
     * {@code objectOnly}, {@code CASE WHEN <typeOf> = <object> THEN <objectForm> END}: the shape of
     * {@link #writeDynJSONMembership} on the dialects that test the JSON type by name.
     */
    static void writeJSONTypeMembershipCase(StringBuilder w, SqlWriter typeOf, String array, String object,
                                            SqlWriter arrayForm, SqlWriter objectForm, boolean coalesce,
                                            boolean objectOnly) throws ConversionException {
        if (objectOnly) {
            w.append("CASE WHEN ");
            typeOf.write();
            w.append(" = '").append(object).append("' THEN ");
            objectForm.write();
            w.append(" END");
            return;
        }
        w.append("CASE ");
        typeOf.write();
        w.append(" WHEN '").append(array).append("' THEN ");
        if (coalesce) {
            w.append("COALESCE(");
        }
        arrayForm.write();
        if (coalesce) {
            w.append(", FALSE)");
        }
        w.append(" WHEN '").append(object).append("' THEN ");
        objectForm.write();
        w.append(" END");
    }

    /**
     * Whether a list held in JSON can be indexed. The default is true. OpenSearch answers false,
     * and the converter fails with "Unsupported dialect feature" (cel2sql-conformance SPEC.md,
     * "JSON key chains", "A chain after a list index").
     */
    default boolean supportsJSONListIndex() {
        return true;
    }

    /**
     * Whether {@code has()} can test a key of a JSON value or a map (an operand whose CEL type
     * is a map or {@code dyn}), and {@code "k" in map} the key of a map. The default is true.
     * OpenSearch answers false: it does not index a JSON null, so a key whose value is null
     * cannot be told from a missing key, where CEL's {@code has()} is true of it
     * (cel2sql-conformance SPEC.md, "OpenSearch", "has()"). The converter then fails with
     * "Unsupported dialect feature".
     */
    default boolean supportsJSONKeyPresence() {
        return true;
    }

    /**
     * Whether {@code has()} of a JSON key away from the top of the condition is guarded by a test
     * that its parent is an object, {@code CASE WHEN <test> THEN <has() form> END}
     * ({@link #writeJSONObjectTest}): {@code has(e.f)} is an error where {@code e} is not an
     * object, and there the condition must be NULL (cel2sql-conformance SPEC.md, "JSON key
     * chains", "has() where CEL fails"). The default is true. Spark, whose form is NULL there
     * already, answers false.
     */
    default boolean guardsJSONPresence() {
        return true;
    }

    /**
     * Writes the test that the value at {@code parentPath} (keys and list indexes, possibly none)
     * inside the JSON value {@code writeBase} is an object: TRUE where it is, and FALSE or NULL
     * where it is another JSON type, missing, or the column is NULL. For no steps the value is the
     * column or variable itself. The default fails, as a dialect that guards must say how.
     *
     * @param isJSONB whether the value is {@code jsonb} rather than {@code json}, where the
     *                dialect tells them apart
     */
    default void writeJSONObjectTest(StringBuilder w, SqlWriter writeBase, List<String> parentPath, boolean isJSONB)
            throws ConversionException {
        throw ConversionException.of("Unsupported dialect feature",
                "has() of a JSON key away from the top is not supported by the " + name() + " dialect");
    }

    /**
     * Writes the value at {@code path} inside {@code writeBase} as JSON, for
     * {@link #writeJSONObjectTest}: the value itself for no steps, otherwise
     * {@link #writeJSONPathAccess} with every step as JSON.
     */
    default void writeJSONValueAt(StringBuilder w, SqlWriter writeBase, List<String> path)
            throws ConversionException {
        if (path.isEmpty()) {
            writeBase.write();
        } else {
            writeJSONPathAccess(w, writeBase, path, false);
        }
    }

    /**
     * Writes {@code has()} of the JSON key {@code fieldName} of the value {@code writeBase}, one
     * key. The default is {@link #writeJSONExistence}. PostgreSQL overrides it with
     * {@code x->'k' IS NOT NULL} on {@code jsonb} as on {@code json}: {@code x ? 'k'} is true of a
     * list that holds the string {@code k} and of that string itself, where CEL fails
     * (cel2sql-conformance SPEC.md, "JSON key chains", "has() where CEL fails").
     */
    default void writeJSONKeyPresence(StringBuilder w, boolean isJSONB, String fieldName, SqlWriter writeBase)
            throws ConversionException {
        writeJSONExistence(w, isJSONB, fieldName, writeBase);
    }

    /**
     * Writes {@code has()} of {@code path} (at least one key) inside {@code writeRoot} away from the
     * top, where it must be NULL wherever the parent is not an object:
     * {@code CASE WHEN <writeJSONObjectTest of the parent> THEN <form> END}, the form
     * {@link #writeJSONKeyPresence} for one key and {@link #writeJSONExtractPath} for more. Only
     * called where {@link #guardsJSONPresence}. MySQL joins its list tests to the object test.
     */
    default void writeGuardedJSONPresence(StringBuilder w, boolean isJSONB, List<String> path, SqlWriter writeRoot)
            throws ConversionException {
        w.append("CASE WHEN ");
        writeJSONObjectTest(w, writeRoot, path.subList(0, path.size() - 1), isJSONB);
        w.append(" THEN ");
        if (path.size() == 1) {
            writeJSONKeyPresence(w, isJSONB, path.get(0), writeRoot);
        } else {
            writeJSONExtractPath(w, isJSONB, path, writeRoot);
        }
        w.append(" END");
    }

    /**
     * Whether {@code has()} of a key of the element of a comprehension over a JSON list can be
     * written. The default is true; Spark answers false: it reads the elements as
     * {@code ARRAY<STRING>}, and cannot tell a string that holds JSON text from an object
     * (cel2sql-conformance SPEC.md, "has() on a loop element").
     */
    default boolean supportsJSONPresenceOnComprehensionElement() {
        return true;
    }

    /**
     * Writes the test that the element {@code iterVar} of a comprehension over a JSON list is an
     * object, and answers whether it did, for a dialect whose JSON path reads the element only
     * where it is JSON: SQLite's {@code r.type = 'object'}, as {@code json_type(r.value, '$.a')}
     * fails on a string element. The default writes nothing and answers false.
     */
    default boolean writeComprehensionElementObjectTest(StringBuilder w, String iterVar) {
        return false;
    }

    /** Writes a JSON key existence check. */
    void writeJSONExistence(StringBuilder w, boolean isJSONB, String fieldName, SqlWriter writeBase) throws ConversionException;

    /** Writes a call to extract JSON array elements. */
    void writeJSONArrayElements(StringBuilder w, boolean isJSONB, boolean asText, SqlWriter writeExpr) throws ConversionException;

    /**
     * Writes the length of a list held in JSON. It must be NULL for a NULL list (a missing key),
     * not 0: the length of an empty JSON array is 0 already, and {@code COALESCE(..., 0)} would
     * make {@code size(doc.labels) == 0} select every row without labels (cel2sql-conformance
     * SPEC.md, "Missing keys and JSON null").
     */
    void writeJSONArrayLength(StringBuilder w, SqlWriter writeExpr) throws ConversionException;

    /**
     * Writes the length of a list held in JSON, knowing whether the value is {@code jsonb}. The
     * default ignores {@code isJSONB} and calls {@link #writeJSONArrayLength(StringBuilder, SqlWriter)}.
     * PostgreSQL overrides it: {@code jsonb_array_length} does not take {@code json}, so a
     * {@code json} value takes {@code json_array_length}.
     *
     * @param isJSONB whether the value is {@code jsonb} rather than {@code json}, where the
     *                dialect tells them apart
     */
    default void writeJSONArrayLength(StringBuilder w, boolean isJSONB, SqlWriter writeExpr)
            throws ConversionException {
        writeJSONArrayLength(w, writeExpr);
    }

    /**
     * Writes a condition that is true where the value at {@code path} (at least one key) inside
     * the JSON value {@code writeBase} writes is JSON null, false where it is another value, and
     * NULL where the key is missing: PostgreSQL {@code jsonb_typeof(x->'k') = 'null'}
     * ({@code json_typeof} where not {@code isJSONB}). The converter writes
     * {@code CASE WHEN <test> THEN FALSE ELSE <comparison> END} around {@code ==} and {@code in}
     * of a JSON value whose CEL type is {@code dyn} away from the top of the condition, and
     * {@code THEN TRUE} around its {@code !=} everywhere, since SQL gives NULL for a JSON null
     * where CEL compares {@code null} (cel2sql-conformance SPEC.md, "Missing keys and JSON null").
     *
     * <p>The default throws "Unsupported dialect feature": OpenSearch does not index a JSON
     * null, so it cannot tell one from a missing key.</p>
     *
     * @param isJSONB whether the value is {@code jsonb} rather than {@code json}, where the
     *                dialect tells them apart
     */
    default void writeJSONNullTest(StringBuilder w, SqlWriter writeBase, List<String> path, boolean isJSONB)
            throws ConversionException {
        throw ConversionException.of("Unsupported dialect feature",
                "comparing a JSON value that may be JSON null is not supported by the " + name() + " dialect");
    }

    /**
     * Writes the test that element {@code index} (from 0) of the list at {@code path} (keys,
     * possibly none) inside the JSON value {@code writeBase} is JSON null: the index is a step of
     * the path, as for {@link #writeJSONListIndex}, and the test is that of
     * {@link #writeJSONNullTest} (cel2sql-conformance SPEC.md, "Missing keys and JSON null"). An
     * index past the end, or a missing list, gives a NULL type and so a NULL test. The default is
     * {@link #writeJSONNullTest} of the path with the index as its last step.
     */
    default void writeJSONListElementNullTest(StringBuilder w, SqlWriter writeBase, List<String> path, long index,
                                              boolean isJSONB) throws ConversionException {
        writeJSONNullTest(w, writeBase, JSONPath.of(path).copy().addIndex(index).withJSONB(isJSONB), isJSONB);
    }

    /**
     * Writes the <em>null test</em> of the JSON value at {@code path} inside {@code writeBase}
     * beside another value that can be null (cel2sql-conformance SPEC.md, "Missing keys and JSON
     * null", "Two values that can be null"): TRUE where it is JSON null, FALSE where it is another
     * value and NULL where the key is missing. The default is {@link #writeJSONNullTest}, which is
     * NULL for a missing key already on every dialect but Spark.
     */
    default void writeJSONNullValueTest(StringBuilder w, SqlWriter writeBase, List<String> path, boolean isJSONB)
            throws ConversionException {
        writeJSONNullTest(w, writeBase, path, isJSONB);
    }

    /**
     * The null test of an element of a JSON list at an index, as {@link #writeJSONNullValueTest}
     * is of a key. The default is {@link #writeJSONNullValueTest} of the path with the index as its
     * last step.
     */
    default void writeJSONListElementNullValueTest(StringBuilder w, SqlWriter writeBase, List<String> path,
                                                   long index, boolean isJSONB) throws ConversionException {
        writeJSONNullValueTest(w, writeBase, JSONPath.of(path).copy().addIndex(index).withJSONB(isJSONB), isJSONB);
    }

    /**
     * Whether membership in a list held in JSON ({@link #writeJSONArrayMembership},
     * {@link #writeNestedJSONArrayMembership}, {@link #writeJSONValueInJSONArray}) is NULL when
     * the list, or the JSON value sought, is NULL. Where it is not, the converter guards
     * membership in a list read from a JSON key away from the top of the condition:
     * {@code CASE WHEN <list> IS NOT NULL THEN ... END} (cel2sql-conformance SPEC.md, "Missing
     * keys and JSON null"). The default is false. MySQL ({@code JSON_OVERLAPS},
     * {@code MEMBER OF}) answers true. Spark's {@code array_contains} is NULL for a NULL list too,
     * but it is guarded for {@link #jsonArrayMembershipNeedsCoalesce}.
     */
    default boolean jsonArrayMembershipIsNullSafe() {
        return false;
    }

    /**
     * Whether membership in a list read from a JSON key, inside its guard below the top, is
     * written {@code COALESCE(<form>, FALSE)}: the form is NULL for a list that holds a JSON null
     * and not the value ({@code = ANY}, {@code IN UNNEST}, {@code array_contains}), where CEL gives
     * false (cel2sql-conformance SPEC.md, "NULL columns"). The default is false; PostgreSQL,
     * BigQuery and Spark answer true.
     */
    default boolean jsonArrayMembershipNeedsCoalesce() {
        return false;
    }

    /**
     * Whether {@code TRUE IN (SELECT p FROM <JSON elements>)} and
     * {@code FALSE NOT IN (SELECT p FROM <JSON elements>)}, the forms of {@code exists()} and
     * {@code all()} over a list of objects whose predicate reads a field of the element, are
     * written {@code (<form>) = TRUE} except in three places: {@code FALSE NOT IN} at the top of
     * the condition, {@code TRUE IN} as the operand of a {@code NOT} that is at the top, and
     * either inside the guard of a list read from a JSON key (cel2sql-conformance SPEC.md,
     * "Missing keys and JSON null", MySQL). The default is false. MySQL answers true: 8.0 and
     * 8.4 make a semijoin of an {@code IN} subquery that is a conjunct of the {@code WHERE} once
     * {@code NOT} is pushed through {@code AND}, {@code OR} and {@code NOT}, and over a
     * {@code JSON_TABLE} of a column of the outer row the semijoin selects nothing:
     * {@code TRUE IN (...)} at the top, under {@code IS TRUE} or under two {@code NOT}s, and
     * {@code NOT (FALSE NOT IN (...))}.
     */
    default boolean anyOfSubqueryNeedsTruthTest() {
        return false;
    }

    /** Writes a JSON path extraction function. */
    void writeJSONExtractPath(StringBuilder w, List<String> pathSegments, SqlWriter writeRoot) throws ConversionException;

    /**
     * Writes the presence test of a path of two or more keys in a JSON value, {@code has(x.a.b)},
     * knowing whether the value is {@code jsonb}. The default ignores {@code isJSONB} and calls
     * {@link #writeJSONExtractPath(StringBuilder, List, SqlWriter)}. PostgreSQL overrides it:
     * {@code json} has no {@code jsonb_extract_path}, so there it is a chain of {@code ->},
     * {@code x->'a'->'b' IS NOT NULL}.
     *
     * @param isJSONB whether the value is {@code jsonb} rather than {@code json}, where the
     *                dialect tells them apart
     */
    default void writeJSONExtractPath(StringBuilder w, boolean isJSONB, List<String> pathSegments,
                                      SqlWriter writeRoot) throws ConversionException {
        writeJSONExtractPath(w, pathSegments, writeRoot);
    }

    /** Writes a JSON array membership test for the IN operator. */
    void writeJSONArrayMembership(StringBuilder w, String jsonFunc, SqlWriter writeElem, SqlWriter writeArray) throws ConversionException;

    /** Writes a nested JSON array membership test. */
    void writeNestedJSONArrayMembership(StringBuilder w, SqlWriter writeElem, SqlWriter writeArray) throws ConversionException;

    // --- Timestamps ---

    /** Writes a duration/interval literal. */
    void writeDuration(StringBuilder w, long value, String unit);

    /**
     * The finest duration the dialect adds exactly, in nanoseconds: {@code duration()} of a value
     * that is not a whole number of it fails with "Unsupported dialect feature"
     * (cel2sql-conformance SPEC.md, "Durations finer than a dialect keeps"). The default is a
     * microsecond, which no dialect goes below; SQLite, which computes a time to the millisecond,
     * answers a millisecond.
     */
    default long durationResolutionNanos() {
        return 1_000L;
    }

    /** Writes an INTERVAL expression from a variable. */
    void writeInterval(StringBuilder w, SqlWriter writeValue, String unit) throws ConversionException;

    /**
     * Writes the length of a string in characters: CEL {@code size(string)}. The default is
     * {@code LENGTH(expr)}. A dialect whose {@code LENGTH} counts bytes overrides it. It is
     * not used for {@code bytes} values, whose size is their length in bytes: see
     * {@link #writeBytesLength}.
     */
    default void writeStringLength(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        w.append("LENGTH(");
        writeExpr.write();
        w.append(')');
    }

    /**
     * Writes the length of a bytes value in bytes: CEL {@code size(bytes)}, chosen by the
     * checked CEL type of the operand. The default is {@code LENGTH(expr)}, which counts the
     * bytes of a binary value on PostgreSQL, MySQL, SQLite, BigQuery and Spark. DuckDB, which
     * has no {@code LENGTH} for a {@code BLOB}, writes {@code octet_length(expr)}.
     */
    default void writeBytesLength(StringBuilder w, SqlWriter writeExpr) throws ConversionException {
        w.append("LENGTH(");
        writeExpr.write();
        w.append(')');
    }

    /**
     * Writes the extraction of one field of a timestamp. {@code writeTZ} is null, or writes the
     * time zone the field is to be read in; a dialect that cannot convert between time zones
     * throws rather than ignore it.
     *
     * <p>{@code part} is one of the names below, and the expression written must have exactly
     * this value, whatever the database's own field of that name returns. A dialect that
     * cannot express a part throws.</p>
     * <ul>
     *   <li>{@code YEAR}: the year</li>
     *   <li>{@code MONTH}: 1 to 12</li>
     *   <li>{@code DAY}: day of the month, 1 to 31</li>
     *   <li>{@code DOY}: day of the year, 1 to 366</li>
     *   <li>{@code DOW}: day of the week, 0 for Sunday to 6 for Saturday</li>
     *   <li>{@code HOUR}, {@code MINUTE}: 0 to 23, 0 to 59</li>
     *   <li>{@code SECOND}: 0 to 59, a whole number: a fraction of a second is dropped</li>
     *   <li>{@code MILLISECOND}: the milliseconds within the second, 0 to 999</li>
     * </ul>
     *
     * <p>The converter subtracts one from {@code MONTH}, {@code DAY} and {@code DOY} for the CEL
     * accessors that count from zero ({@code getMonth}, {@code getDayOfMonth},
     * {@code getDayOfYear}). When the accessor is an operand of {@code + - * / %} or unary
     * minus, the converter puts it in parentheses if, and only if, its SQL is more than one
     * term: if {@link #isCompoundExtract} says so for {@code part}, or a {@code - 1} was
     * appended. So the expression written here need not be parenthesized, and one that is
     * (BigQuery's {@code (EXTRACT(DAYOFWEEK FROM x) - 1)}) gets no second pair.</p>
     */
    void writeExtract(StringBuilder w, String part, SqlWriter writeExpr, SqlWriter writeTZ) throws ConversionException;

    /**
     * Reports whether the SQL that {@link #writeExtract} writes for {@code part}, with or
     * without a time zone, has an operator at its top level, outside every pair of parentheses:
     * {@code DAYOFWEEK(x) - 1} or {@code EXTRACT(MILLISECONDS FROM x) % 1000} does;
     * {@code EXTRACT(DOW FROM x)}, {@code FLOOR(EXTRACT(SECOND FROM x))} and
     * {@code (EXTRACT(DAYOFWEEK FROM x) - 1)} do not. The converter parenthesizes such an
     * accessor as an operand of an arithmetic operator, and no other.
     *
     * <p>The default answers true for {@code DOW} and {@code MILLISECOND}, the parts the
     * converter parenthesized before this method existed, so a dialect that does not override
     * it keeps its output. Every built-in dialect overrides it with the shape of its own
     * forms.</p>
     */
    default boolean isCompoundExtract(String part) {
        return "DOW".equals(part) || "MILLISECOND".equals(part);
    }

    /** Writes timestamp arithmetic. */
    void writeTimestampArithmetic(StringBuilder w, String op, SqlWriter writeTS, SqlWriter writeDur) throws ConversionException;

    /**
     * Writes a timestamp moved by a duration that is not a literal, such as a conditional of
     * durations, {@code created_at + (CASE ... END)} (cel2sql-conformance SPEC.md, "Durations");
     * {@code writeDur} writes it in parentheses if it is an operator expression. The default is
     * {@link #writeTimestampArithmetic}. BigQuery overrides it with the {@code TIMESTAMP +
     * INTERVAL} operator, since {@code TIMESTAMP_ADD} takes only {@code INTERVAL n unit}; MySQL's
     * {@link #writeTimestampArithmetic} refuses anything but an {@code INTERVAL} literal.
     */
    default void writeTimestampMoveByValue(StringBuilder w, String op, SqlWriter writeTS, SqlWriter writeDur)
            throws ConversionException {
        writeTimestampArithmetic(w, op, writeTS, writeDur);
    }

    /**
     * Writes a CEL timestamp plus or minus an interval from {@code interval(n, part)}
     * ({@code op} is {@code "+"} or {@code "-"}), which {@code SqlTypes.library()} declares
     * (cel2sql-conformance SPEC.md, "The {@code sql-datetime} environment", "Intervals"). The
     * default is the infix operator, {@code created_at + INTERVAL '1 HOUR'}, BigQuery's included,
     * whose interval operators take a {@code TIMESTAMP}. OpenSearch writes
     * {@code DATE_ADD(x, i)} and {@code DATE_SUB(x, i)}, and SQLite moves the timestamp by the
     * modifier as for a duration, {@code strftime('%Y-%m-%d %H:%M:%f', x, m)}. The converter
     * parenthesizes an operand that needs it.
     */
    default void writeTimestampIntervalArithmetic(StringBuilder w, String op, SqlWriter writeTS,
                                                  SqlWriter writeInterval) throws ConversionException {
        writeTS.write();
        w.append(' ').append(op).append(' ');
        writeInterval.write();
    }

    // --- SQL date and time types (com.spandigital.cel2sql.sqltypes.SqlTypes) ---

    /**
     * Writes {@code value + interval} or {@code value - interval} ({@code op} is {@code "+"} or
     * {@code "-"}) for a value of the SQL type {@code sqlType}, {@code "DATE"}, {@code "TIME"} or
     * {@code "DATETIME"}, and an interval from {@code interval(n, part)} ({@link #writeInterval}).
     * The default is the infix operator, {@code birthday + INTERVAL '1 MONTH'}. The converter
     * parenthesizes an operand that needs it.
     */
    default void writeDateIntervalArithmetic(StringBuilder w, String op, String sqlType, SqlWriter writeValue,
                                             SqlWriter writeInterval) throws ConversionException {
        writeValue.write();
        w.append(' ').append(op).append(' ');
        writeInterval.write();
    }

    /**
     * Writes a call of one of the functions {@code SqlTypes.library()} declares, other than
     * {@code interval()}: {@code date(s)}, {@code time(s)}, {@code datetime(s)},
     * {@code datetime(date, time)}, {@code current_date()}, {@code current_datetime(tz)} and
     * {@code timestamp(datetime, tz)}. {@code args} writes each argument.
     *
     * <p>The default is PostgreSQL's: {@code DATE(s)} (the form the conformance suite expects
     * on every dialect), {@code CAST(s AS TIME)}, {@code CAST(s AS TIMESTAMP)},
     * {@code (date + time)}, {@code CURRENT_DATE}, {@code (CURRENT_TIMESTAMP AT TIME ZONE tz)}
     * and {@code datetime AT TIME ZONE tz}. A dialect overrides the forms it writes otherwise,
     * and throws for one it cannot express.</p>
     */
    default void writeSqlTypeFunction(StringBuilder w, String function, List<SqlWriter> args)
            throws ConversionException {
        switch (function) {
            case "date" -> SqlEmitters.writeCall(w, "DATE", args);
            case "time" -> SqlEmitters.writeCast(w, args.get(0), "TIME");
            case "datetime" -> {
                if (args.size() == 2) {
                    w.append('(');
                    args.get(0).write();
                    w.append(" + ");
                    args.get(1).write();
                    w.append(')');
                } else {
                    SqlEmitters.writeCast(w, args.get(0), "TIMESTAMP");
                }
            }
            case "current_date" -> w.append("CURRENT_DATE");
            case "current_datetime" -> {
                w.append("(CURRENT_TIMESTAMP AT TIME ZONE ");
                args.get(0).write();
                w.append(')');
            }
            case "timestamp" -> {
                args.get(0).write();
                w.append(" AT TIME ZONE ");
                args.get(1).write();
            }
            default -> throw ConversionException.of(com.spandigital.cel2sql.error.ErrorMessages.UNSUPPORTED_EXPRESSION,
                    "unsupported function: " + function);
        }
    }

    // --- String Functions ---

    /** Writes a string contains expression. */
    void writeContains(StringBuilder w, SqlWriter writeHaystack, SqlWriter writeNeedle) throws ConversionException;

    /** Writes a string split expression. */
    void writeSplit(StringBuilder w, SqlWriter writeStr, SqlWriter writeDelim) throws ConversionException;

    /**
     * Whether the dialect's split takes its delimiter as a Java regular expression
     * (cel2sql-conformance SPEC.md, "Splitting a string", the delimiter on Spark). Where it does,
     * the converter writes a literal delimiter with a backslash before each of
     * {@code \^$.|?*+()[]{}}, inline and as the bound value alike, and refuses a delimiter that is
     * not a literal, which cannot be escaped, as an unsupported dialect feature. The default is
     * false: the delimiter is passed as text. Spark answers true.
     */
    default boolean splitDelimiterIsRegex() {
        return false;
    }

    /**
     * Writes a string split with a limit of 2 or more: at most {@code limit} pieces, the last
     * holding the rest of the string, as CEL's {@code split(delim, limit)}. The converter calls it
     * only for a literal limit of 2 or more; a negative limit is {@link #writeSplit}, and 0 and 1
     * are written by the converter (the conformance suite's SPEC.md, "Splitting a string"). On
     * PostgreSQL, with {@code A} the split without a limit:
     * {@code CASE WHEN CARDINALITY(A) > n THEN (A)[1:n-1] || ARRAY_TO_STRING((A)[n:], delim) ELSE A END},
     * the numbers folded. {@code writeDelim} is called each time the delimiter is written, so it
     * is bound each time in the parameterized conversion.
     */
    void writeSplitWithLimit(StringBuilder w, SqlWriter writeStr, SqlWriter writeDelim, long limit) throws ConversionException;

    /** Writes an array join expression. */
    void writeJoin(StringBuilder w, SqlWriter writeArray, SqlWriter writeDelim) throws ConversionException;

    /**
     * Writes a string format expression. The format string has already been validated against
     * cel2sql's accepted specifiers ({@code %s}, {@code %d}, {@code %f}). Implementations
     * should render {@code formatSpec} as a string literal using the dialect's normal
     * literal-escaping rules (e.g. via {@link #writeStringLiteral}), then emit the argument
     * writers comma-separated.
     *
     * @param w           the output buffer
     * @param formatSpec  format string value, unquoted and already validated
     * @param writeArgs   list of writers, one per argument, to be emitted comma-separated after the format spec
     */
    void writeFormat(StringBuilder w, String formatSpec, java.util.List<SqlWriter> writeArgs) throws ConversionException;

    // --- Comprehensions ---

    /**
     * Whether a comprehension is written as a higher-order function of the list rather than as a
     * subquery over its elements (cel2sql-conformance SPEC.md, "Comprehensions on Spark"):
     * {@code exists(L, x -> p)}, {@code forall(L, x -> p)}, {@code size(filter(L, x -> p)) = 1},
     * {@code transform(L, x -> e)} and {@code filter(L, x -> p)}, each by
     * {@link #writeHigherOrderFunction}. The default is false; Spark answers true, as a subquery
     * over {@code EXPLODE} does not run there.
     */
    default boolean writesComprehensionsAsHigherOrderFunctions() {
        return false;
    }

    /**
     * Writes the higher-order function {@code function(L, iterVar -> body)} for a dialect that
     * {@link #writesComprehensionsAsHigherOrderFunctions}. The default fails.
     */
    default void writeHigherOrderFunction(StringBuilder w, String function, SqlWriter writeList, String iterVar,
                                          SqlWriter writeBody) throws ConversionException {
        throw ConversionException.of("Unsupported dialect feature",
                "the " + name() + " dialect has no higher-order function " + function + "()");
    }

    /**
     * Writes a {@code filter()} whose predicate can fail, for a dialect that
     * {@link #writesComprehensionsAsHigherOrderFunctions}: NULL if the predicate is NULL on any
     * element, or the list is NULL, and otherwise the elements on which it is true
     * (cel2sql-conformance SPEC.md, "Comprehensions on Spark"). The list and the predicate are
     * each written once, so that nested filters grow linearly. {@code emptyArray} writes an
     * empty array of the element type ({@link #writeEmptyTypedArray}, or
     * {@link #writeEmptyArrayLike} where the element type is not known). {@code accumulator} is
     * the name of the accumulator, one that neither {@code writeList} nor {@code writePredicate}
     * references (SPEC.md, "The name of the accumulator"). The default fails.
     */
    default void writeFilterAggregate(StringBuilder w, SqlWriter writeList, SqlWriter emptyArray, String accumulator,
                                      String iterVar, SqlWriter writePredicate) throws ConversionException {
        throw ConversionException.of("Unsupported dialect feature",
                "the " + name() + " dialect has no higher-order function aggregate()");
    }

    /**
     * Writes an empty array of the type of the array {@code writeList} writes, NULL for a NULL
     * array: the start of {@link #writeFilterAggregate} where the element type is not known
     * (cel2sql-conformance SPEC.md, "Comprehensions on Spark"). Spark's {@code slice(L, 1, 0)}.
     * The default fails.
     */
    default void writeEmptyArrayLike(StringBuilder w, SqlWriter writeList) throws ConversionException {
        throw ConversionException.of("Unsupported dialect feature",
                "the " + name() + " dialect has no empty array of the type of another");
    }

    /**
     * Writes an array held in JSON as an array value, the list of a higher-order function
     * ({@link #writesComprehensionsAsHigherOrderFunctions}): Spark
     * {@code from_json(x, 'ARRAY<STRING>')}. The default fails.
     */
    default void writeJSONArrayValue(StringBuilder w, SqlWriter writeArray) throws ConversionException {
        throw ConversionException.of("Unsupported dialect feature",
                "the " + name() + " dialect has no array value of a JSON array");
    }

    /**
     * Writes a list held in JSON (a repeated JSON column, or a list read from a JSON key) as an
     * operand of list concatenation: the dialect's native list of its elements as text, as
     * membership reads them. {@code writeArray} writes the list as JSON. The concatenation's NULL
     * test still guards it. The default refuses it.
     */
    /**
     * Whether {@link #writeJSONArrayInConcat} reads the elements as text, so that a list of
     * numbers held in JSON cannot be concatenated with a native list ({@code text[] || integer[]}
     * on PostgreSQL) and is refused. The default is true; MySQL, which keeps the JSON array,
     * answers false.
     */
    default boolean jsonArrayInConcatIsText() {
        return true;
    }

    default void writeJSONArrayInConcat(StringBuilder w, SqlWriter writeArray, boolean isJSONB)
            throws ConversionException {
        throw ConversionException.of("Unsupported dialect feature",
                "the " + name() + " dialect has no concatenation with a list held in JSON");
    }

    /**
     * Whether {@link #writeTypedJSONArray} can be written: PostgreSQL, DuckDB, BigQuery and Spark
     * answer true. MySQL keeps JSON arrays, and SQLite's {@code json_each} gives numbers, so
     * they read a JSON list of numbers as they read any JSON list. The default is false.
     */
    default boolean supportsTypedJSONArrays() {
        return false;
    }

    /**
     * Writes a list held in JSON whose declared element type is a number as a native array of
     * that type, for membership (cel2sql-conformance SPEC.md, "JSON lists", JSON lists of
     * numbers). {@code elemType} is {@code BIGINT} for {@code list<int>} and {@code DOUBLE} for
     * {@code list<double>}; {@code writeArray} writes the list as JSON. Called only where
     * {@link #supportsTypedJSONArrays} is true. The default refuses it.
     */
    default void writeTypedJSONArray(StringBuilder w, SqlWriter writeArray, boolean isJSONB, String elemType)
            throws ConversionException {
        throw ConversionException.of("Unsupported dialect feature",
                "the " + name() + " dialect has no native array of a JSON list of numbers");
    }

    /**
     * Writes {@link #writeTypedJSONArray} as an operand of list concatenation. The default is
     * {@link #writeTypedJSONArray}; DuckDB parenthesizes its cast, as it does the text form.
     */
    default void writeTypedJSONArrayInConcat(StringBuilder w, SqlWriter writeArray, boolean isJSONB, String elemType)
            throws ConversionException {
        writeTypedJSONArray(w, writeArray, isJSONB, elemType);
    }

    /** Writes the UNNEST source for comprehensions. */
    void writeUnnest(StringBuilder w, SqlWriter writeSource) throws ConversionException;

    /**
     * Writes the comprehension source (UNNEST/json_each + alias) for subqueries.
     * Default implementation calls {@link #writeUnnest} and appends {@code AS iterVar}.
     * Dialects that need different aliasing (e.g. DuckDB column alias, SQLite derived table)
     * should override this method.
     */
    default void writeComprehensionSource(StringBuilder w, SqlWriter writeSource, String iterVar) throws ConversionException {
        writeUnnest(w, writeSource);
        w.append(" AS ").append(iterVar);
    }

    /**
     * Wraps a comprehension's existential subquery: {@code EXISTS (SELECT 1 FROM <body>)}.
     * MySQL overrides this with a COUNT comparison because its 8.x optimizer turns a
     * correlated EXISTS into a semijoin and loses the correlation to a JSON_TABLE source,
     * silently matching nothing.
     */
    default void writeComprehensionExists(StringBuilder w, SqlWriter writeBody) throws ConversionException {
        w.append("EXISTS (SELECT 1 FROM ");
        writeBody.write();
        w.append(')');
    }

    /** Negation of {@link #writeComprehensionExists}: {@code NOT EXISTS (SELECT 1 FROM <body>)}. */
    default void writeComprehensionNotExists(StringBuilder w, SqlWriter writeBody) throws ConversionException {
        w.append("NOT EXISTS (SELECT 1 FROM ");
        writeBody.write();
        w.append(')');
    }

    /**
     * Writes a reference to the element of a comprehension, the variable that
     * {@link #writeComprehensionSource} named {@code iterVar}. The default is the bare name,
     * which is right where the source yields the element as a column of that name
     * ({@code UNNEST(x) AS iterVar}). MySQL and SQLite name the row of a table function
     * ({@code JSON_TABLE(...) AS x}, {@code json_each(...) AS x}), so the element is its
     * {@code value} column: {@code x.value}.
     */
    default void writeComprehensionElement(StringBuilder w, String iterVar) {
        w.append(iterVar);
    }

    /**
     * Writes the source of a comprehension over an array held in JSON (a JSON column, or a value
     * inside a JSON column or variable), with each element as text, named {@code iterVar} as
     * {@link #writeComprehensionSource} names it. The default is
     * {@link #writeJSONArrayElements} with {@code asText} followed by {@code AS iterVar}:
     * {@code jsonb_array_elements_text(x) AS iterVar} on PostgreSQL. DuckDB overrides it for its
     * column alias, {@code UNNEST(CAST(x AS VARCHAR[])) AS _t(iterVar)}.
     *
     * @param isJSONB whether the value is {@code jsonb} rather than {@code json}, where the
     *                dialect tells them apart
     */
    default void writeJSONArrayComprehensionSource(StringBuilder w, SqlWriter writeArray, boolean isJSONB,
                                                   String iterVar) throws ConversionException {
        writeJSONArrayElements(w, isJSONB, true, writeArray);
        w.append(" AS ").append(iterVar);
    }

    /**
     * Writes the source of a comprehension over an array held in JSON, as
     * {@link #writeJSONArrayComprehensionSource(StringBuilder, SqlWriter, boolean, String)} does
     * when {@code asText} is true. When it is false each element is a JSON value, as for an
     * array of objects whose fields the comprehension reads ({@code items.exists(i, has(i.sku))}):
     * the default is {@link #writeJSONArrayElements} without {@code asText} followed by
     * {@code AS iterVar}, {@code jsonb_array_elements(x) AS iterVar} on PostgreSQL.
     *
     * @param isJSONB whether the value is {@code jsonb} rather than {@code json}, where the
     *                dialect tells them apart
     * @param asText  whether each element is given as text rather than as JSON
     */
    default void writeJSONArrayComprehensionSource(StringBuilder w, SqlWriter writeArray, boolean isJSONB,
                                                   boolean asText, String iterVar) throws ConversionException {
        if (asText) {
            writeJSONArrayComprehensionSource(w, writeArray, isJSONB, iterVar);
            return;
        }
        writeJSONArrayElements(w, isJSONB, false, writeArray);
        w.append(" AS ").append(iterVar);
    }

    /**
     * Whether the array that a comprehension over a list held in JSON ranges over is read with
     * its last step as text ({@code doc->>'$.labels'}) rather than as JSON
     * ({@code doc->'$.labels'}). The default is false. MySQL answers true: {@code JSON_TABLE}
     * takes the text of a JSON array as well as the JSON value, and the text is the form the
     * conformance suite expects there.
     */
    default boolean readsJSONArrayComprehensionRangeAsText() {
        return false;
    }

    /**
     * Whether the alias of a comprehension over a list held in JSON names the column of the
     * table function as well as its row, {@code AS page(page)}, where the iteration variable has
     * the name of a variable: {@code jsonb_array_elements_text} names its column {@code value},
     * and {@code page} alone would find the outer column (cel2sql-conformance SPEC.md, "JSON
     * lists"). The alias is passed as {@code iterVar} to
     * {@link #writeJSONArrayComprehensionSource}. The default is false; PostgreSQL answers true.
     */
    default boolean namesJSONElementColumn() {
        return false;
    }

    /**
     * Whether a {@code map()} or {@code filter()} that is the range of another comprehension is
     * written as a derived table, {@code (SELECT <element> AS value FROM <source> [WHERE ...]) AS y},
     * instead of an array the outer comprehension unnests. The default is false. MySQL answers
     * true: {@code JSON_TABLE} cannot take a subquery that refers to a column of the outer query
     * ("Unknown column ... in 'a table function argument'"), and the outer comprehension refers
     * to the rows of the derived table by {@link #writeComprehensionElement}, {@code y.value}.
     */
    default boolean writesComprehensionRangeAsDerivedTable() {
        return false;
    }

    /**
     * Whether {@code exists()} is written without a subquery, as a predicate on the list itself,
     * for an engine that has no subquery over a list. The default is false.
     *
     * <p>Where true, only {@code exists()} is translated, in three shapes; {@code all()},
     * {@code exists_one()}, {@code map()}, {@code filter()}, a comprehension inside another and
     * any other {@code exists()} fail with "Unsupported dialect feature"
     * (cel2sql-conformance SPEC.md, "OpenSearch", "Comprehensions"):</p>
     * <ul>
     *   <li>over a list of scalars, one comparison ({@code == < <= > >=}) of the element with a
     *       constant is that comparison on the list, the list on the left:
     *       {@code string_list = 'good'} (a multi-valued field matches when any value does);</li>
     *   <li>over a list literal, the {@code OR} of the predicate with each element in place of
     *       the variable, in parentheses: {@code (17 = age OR 45 = age)};</li>
     *   <li>over a list of objects, one comparison of a field of the element with a constant is
     *       that comparison on {@link #writeNestedField}.</li>
     * </ul>
     *
     * <p>Whether a list holds scalars or objects is read from its CEL element type (a struct or a
     * map is an object), then from its schema ({@code elementType} json, jsonb or nested, or a
     * nested schema), and otherwise, for a list in JSON, from the predicate.</p>
     */
    default boolean existsAsFieldPredicate() {
        return false;
    }

    /**
     * Writes a field of the elements of a list of objects, compared as a whole where
     * {@link #existsAsFieldPredicate}: {@code writeField} writes {@code list.field} and
     * {@code writeList} the list. The default throws. OpenSearch writes
     * {@code nested(list.field, list)}.
     */
    default void writeNestedField(StringBuilder w, SqlWriter writeField, SqlWriter writeList)
            throws ConversionException {
        throw ConversionException.of("Unsupported dialect feature",
                "a field of a list of objects is not supported by the " + name() + " dialect");
    }

    /** Writes the prefix before the transform expression in an array-building subquery. */
    void writeArraySubqueryOpen(StringBuilder w);

    /** Writes the suffix after the transform expression and before FROM. */
    void writeArraySubqueryExprClose(StringBuilder w);

    // --- Struct ---

    /** Writes the opening of a struct/row literal. */
    void writeStructOpen(StringBuilder w);

    /** Writes the closing of a struct/row literal. */
    void writeStructClose(StringBuilder w);

    // --- Validation ---

    /** Returns the maximum identifier length for this dialect. */
    int maxIdentifierLength();

    /**
     * The dialect's limit, in characters, for an alias, which is what a loop variable is written
     * as (a table alias, a {@code _t(x)} column alias or a lambda variable, never a table column),
     * or 0 for no limit (cel2sql-conformance SPEC.md, "Limits", "Identifier length"). It holds a
     * CEL loop variable ({@link #validateLoopVariableName}) and a generated one ("JSON lists",
     * "Two names that differ only in case, both read"), whose base is truncated to leave room for
     * its suffix. PostgreSQL 63 bytes (NAMEDATALEN - 1; a CEL identifier is ASCII, so bytes are
     * characters), MySQL 256, BigQuery 300; SQLite, DuckDB and Spark none.
     */
    default int maxGeneratedNameLength() {
        return 0;
    }

    /** Validates a field name for this dialect. */
    void validateFieldName(String name) throws ConversionException;

    /**
     * Validates the name of a loop variable: the rules of {@link #validateFieldName}, but held to
     * the alias limit ({@link #maxGeneratedNameLength}) instead of the column-name limit
     * (cel2sql-conformance SPEC.md, "Limits", "Identifier length"). The default is
     * {@code validateFieldName}, for a dialect whose two limits agree (PostgreSQL's 63 bytes, so a
     * CEL name past it fails with {@code invalid-field-name}; BigQuery's 300; none elsewhere).
     */
    default void validateLoopVariableName(String name) throws ConversionException {
        validateFieldName(name);
    }

    /**
     * Validates a key of a JSON or map value ({@code page.update}, {@code page["select"]}, each
     * key of a path, a key under {@code has()}, a key of an element a comprehension reaches). A
     * key is not a field name: the six SQL dialects write it as data inside a quoted string (a
     * step of {@code ->}/{@code ->>} or a JSON path, {@code '$.update'}), so it meets neither the
     * dialect's reserved words nor its limit for a column name (cel2sql-conformance SPEC.md,
     * "Reserved words", "JSON keys"; "Limits", "Column names"). The default requires a plain name
     * (letters, digits and {@code _}, not starting with a digit), as before, since the suite does
     * not yet say what a port does with any other key. OpenSearch, which writes a key bare as a
     * segment of a dotted path, holds it to the rules of a field name.
     */
    default void validateJSONKey(String key) throws ConversionException {
        if (key == null || key.isEmpty()) {
            throw ConversionException.of("Invalid field name", "JSON key cannot be empty");
        }
        if (!PLAIN_NAME.matcher(key).matches()) {
            throw ConversionException.of("Invalid field name", String.format(
                    "JSON key \"%s\" must start with a letter or underscore and contain only "
                            + "alphanumeric characters and underscores", key));
        }
    }

    /** A plain name: a letter or {@code _}, then letters, digits and {@code _}. */
    java.util.regex.Pattern PLAIN_NAME = java.util.regex.Pattern.compile("^[a-zA-Z_][a-zA-Z0-9_]*$");

    /** Returns the set of reserved SQL keywords for this dialect. */
    Set<String> reservedKeywords();

    // --- Regex ---

    /**
     * Converts an RE2 regex pattern to the dialect's native format.
     *
     * @return a {@link RegexResult} containing the converted pattern and case sensitivity flag
     */
    RegexResult convertRegex(String re2Pattern) throws ConversionException;

    /** Indicates whether this dialect supports regex matching. */
    boolean supportsRegex();

    // --- Capabilities ---

    /** Indicates whether this dialect has native array types. */
    boolean supportsNativeArrays();

    /** Indicates whether this dialect has a distinct JSONB type. */
    boolean supportsJSONB();

    /** Indicates whether index analysis is supported. */
    boolean supportsIndexAnalysis();

    /**
     * Indicates whether a subquery may appear as a value expression: {@code ARRAY(SELECT ...)},
     * {@code (SELECT collect_list(...))} or {@code (SELECT COUNT(*) ...) = 1}. The
     * {@code filter()}, {@code map()} and {@code exists_one()} comprehensions are written in
     * that form, so the converter rejects them for a dialect that answers false. The default is
     * true; OpenSearch, which allows a subquery only inside an {@code EXISTS} or {@code IN}
     * predicate, answers false.
     */
    default boolean supportsSubqueryExpressions() {
        return true;
    }
}
