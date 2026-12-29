package com.spandigital.cel2sql.dialect;

import com.spandigital.cel2sql.error.ConversionException;
import com.spandigital.cel2sql.error.ErrorMessages;

import java.util.regex.Pattern;

/**
 * Shared ReDoS-safety validation for the RE2-style regex dialects
 * (PostgreSQL, MySQL, DuckDB, BigQuery, Spark).
 *
 * <p>Every dialect that accepts regular expressions enforces the same structural
 * limits to prevent catastrophic-backtracking attacks (CWE-1333): a maximum
 * pattern length, capture-group count, and nesting depth, plus heuristics that
 * reject nested quantifiers and quantified alternation. Those checks are
 * dialect-agnostic — they operate on the RE2 source pattern before any
 * dialect-specific conversion — so they live here once instead of being copied
 * into each {@code XxxRegex} class.</p>
 *
 * <p>Dialect-specific concerns (unsupported-feature detection, the actual
 * RE2-to-native conversion) remain in the per-dialect classes. They read the
 * pattern through {@link #maskLiterals(String)}, as these checks do, so that a
 * {@code (?=} inside a bracket expression is not taken for a lookahead.</p>
 */
public final class RegexSafety {

    /** Maximum allowed regex pattern length. */
    public static final int MAX_PATTERN_LENGTH = 500;

    /** Maximum allowed capture groups in a pattern. */
    public static final int MAX_GROUPS = 20;

    /** Maximum allowed nesting depth of parenthesized groups. */
    public static final int MAX_NESTING_DEPTH = 10;

    private static final Pattern NESTED_QUANTIFIERS = Pattern.compile("[*+][*+]");

    /**
     * How a dialect's regex engine reads a <code>{</code> that does not open a well-formed counted
     * repetition, <code>{n}</code>, <code>{n,}</code> or <code>{n,m}</code>: a brace before text
     * that is not a count, such as <code>{x}</code> or <code>{red,blue}</code>, or with no closing
     * brace.
     */
    public enum BraceMode {
        /** RE2's reading (DuckDB, BigQuery): such a brace is literal text. */
        LITERAL,
        /**
         * PostgreSQL's ARE reading: a <code>{</code> followed by a character other than a digit
         * is literal text, and one followed by a digit opens a bound, which must be well formed:
         * <code>a{x}</code> matches <code>a{x}</code>, and <code>a{2,x}</code> does not compile.
         */
        LITERAL_BEFORE_NON_DIGIT,
        /**
         * The reading of Java regular expressions (Spark, OpenSearch) and ICU (MySQL): every
         * <code>{</code> opens a counted repetition, and one that is not well formed does not
         * compile ("Illegal repetition").
         */
        COUNT_ONLY
    }

    /**
     * How a dialect's regex engine reads a <code>[</code> inside a bracket expression, and the two
     * characters <code>&amp;&amp;</code> there (suite SPEC.md, "Regular expression safety", rule 8).
     */
    public enum SetMode {
        /**
         * The reading of RE2 (DuckDB, BigQuery) and PostgreSQL's ARE: such a <code>[</code> is a
         * member of the set, unless it opens a class such as <code>[:alpha:]</code>, and
         * <code>&amp;&amp;</code> is two members.
         */
        FLAT,
        /**
         * The reading of ICU (MySQL) and Java (Spark, OpenSearch): such a <code>[</code> opens a
         * nested class and <code>&amp;&amp;</code> is an intersection, so <code>^[[(]</code> does
         * not compile, <code>[[:alpha:]]</code> is the set of {@code :}, {@code a}, {@code l},
         * {@code p} and {@code h} in Java, and <code>[a&amp;&amp;b]</code> matches nothing. A
         * bracket expression holding either is refused.
         */
        NESTED
    }

    private RegexSafety() {
    }

    /**
     * Enforces the maximum pattern-length limit.
     *
     * @param pattern the RE2 regex pattern
     * @throws ConversionException if the pattern exceeds {@link #MAX_PATTERN_LENGTH}
     */
    public static void checkLength(String pattern) throws ConversionException {
        if (pattern.length() > MAX_PATTERN_LENGTH) {
            throw new ConversionException(
                    "Invalid pattern in expression",
                    String.format(java.util.Locale.ROOT, "pattern length %d exceeds limit of %d characters",
                            pattern.length(), MAX_PATTERN_LENGTH));
        }
    }

    /**
     * Runs the shared structural ReDoS checks against a pattern, in order:
     * <ol>
     *   <li>simple back-to-back quantifiers ({@code a*+}, {@code a++})</li>
     *   <li>quantified groups that themselves contain inner quantifiers ({@code (a+)+})</li>
     *   <li>capture-group count limit</li>
     *   <li>quantified alternation ({@code (a|b)+}), also where the alternation is in a nested
     *       group ({@code (a|(?:aa))+}, {@code (x(a|aa))+})</li>
     *   <li>group nesting-depth limit</li>
     * </ol>
     *
     * <p>The checks refuse quoted text <code>\Q...\E</code> and then read the pattern through
     * {@link #maskLiterals(String)}: a {@code (}, {@code )}, {@code |} or quantifier inside a
     * bracket expression or an escape is not syntax. Read as syntax it could close a group early and hide a nested quantifier:
     * {@code ([)*a]+)+b} is {@code ([...]+)+b}.</p>
     *
     * <p>This overload reads a brace that opens no counted repetition as RE2 does,
     * {@link BraceMode#LITERAL}.</p>
     *
     * @param re2Pattern the RE2 regex pattern (after any case-insensitivity flag has been stripped)
     * @throws ConversionException if any limit is exceeded or a catastrophic construct is detected
     */
    public static void checkReDoS(String re2Pattern) throws ConversionException {
        checkReDoS(re2Pattern, BraceMode.LITERAL);
    }

    /**
     * Runs the shared structural checks of {@link #checkReDoS(String)}, after refusing the
     * constructs that regex engines read differently:
     * <ul>
     *   <li>quoted text <code>\Q...\E</code>, empty or not, anywhere: read as one character, an
     *       empty quote hides a quantifier on the group before it, so <code>(a+)\Q\E+b</code>,
     *       which is <code>(a+)+b</code>, would pass the nested-quantifier check;</li>
     *   <li>extended mode <code>(?x)</code>, alone or with other flags: Java and PostgreSQL
     *       ignore the space in <code>(a+){1, }</code>, which RE2 reads as literal text;</li>
     *   <li>white space in a flag group, <code>(?x )</code>, <code>(?x :...)</code>,
     *       <code>(? i)</code> or <code>(?i x)</code>: Java skips the space once {@code x} is on,
     *       so <code>(?x )(a+) +b</code> is <code>(a+)+b</code> there;</li>
     *   <li>a standalone flag group such as <code>(?i)</code> anywhere but at the start of the
     *       pattern (after a leading <code>(?i)</code>): RE2 attaches a quantifier that follows
     *       the group to the atom before it, so <code>(a+)(?i)+b</code> is <code>(a+)+b</code>,
     *       and PostgreSQL, MySQL and Java reject the pattern;</li>
     *   <li>a count with a space or a leading zero, <code>{01,2}</code> or <code>{1, }</code>:
     *       RE2 reads it as literal text, the other engines as a count or an error;</li>
     *   <li>any other brace that opens no count, such as <code>{x}</code>, where {@code braces}
     *       says the dialect's engine rejects it.</li>
     * </ul>
     *
     * @param re2Pattern the RE2 regex pattern; a leading <code>(?i)</code> may be present
     * @param braces how the dialect's engine reads a brace that opens no counted repetition
     * @throws ConversionException if any limit is exceeded or a refused construct is detected
     */
    public static void checkReDoS(String re2Pattern, BraceMode braces) throws ConversionException {
        checkReDoS(re2Pattern, braces, SetMode.FLAT);
    }

    /**
     * Runs the checks of {@link #checkReDoS(String, BraceMode)}, and also refuses:
     * <ul>
     *   <li>where {@code sets} is {@link SetMode#NESTED}, a bracket expression that holds a
     *       <code>[</code> other than an escaped <code>\[</code>, a POSIX class such as
     *       <code>[:alpha:]</code> among them, or the two characters <code>&amp;&amp;</code>, so
     *       that every bracket expression of a pattern that passes ends where RE2 ends it;</li>
     *   <li>a pattern that does not compile as RE2 ({@link #checkCompilesAsRe2(String)}), whatever
     *       the dialect's engine.</li>
     * </ul>
     *
     * <p>Suite SPEC.md, "Regular expression safety", rules 8 and 9.</p>
     *
     * @param re2Pattern the RE2 regex pattern; a leading <code>(?i)</code> may be present
     * @param braces how the dialect's engine reads a brace that opens no counted repetition
     * @param sets how the dialect's engine reads a <code>[</code> or <code>&amp;&amp;</code> in a
     *        bracket expression
     * @throws ConversionException if any limit is exceeded or a refused construct is detected
     */
    public static void checkReDoS(String re2Pattern, BraceMode braces, SetMode sets) throws ConversionException {
        if (hasQuotedText(re2Pattern)) {
            throw invalid("quoted text \\Q...\\E is not supported");
        }
        if (sets == SetMode.NESTED && hasNestedSetSyntax(re2Pattern)) {
            throw invalid("a [ (other than an escaped \\[) or && in a bracket expression is read as a nested "
                    + "class or an intersection on this dialect; it is not supported");
        }
        String pattern = maskLiterals(re2Pattern);
        checkInlineFlags(pattern);
        checkBraces(pattern, braces);
        if (NESTED_QUANTIFIERS.matcher(pattern).find()) {
            throw new ConversionException(
                    "Invalid pattern in expression",
                    "regex contains catastrophic nested quantifiers that could cause ReDoS");
        }

        validateNoNestedQuantifiers(pattern);

        int groupCount = countUnescapedParens(pattern);
        if (groupCount > MAX_GROUPS) {
            throw new ConversionException(
                    "Invalid pattern in expression",
                    String.format(java.util.Locale.ROOT, "regex contains %d capture groups, exceeds limit of %d",
                            groupCount, MAX_GROUPS));
        }

        if (hasQuantifiedAlternation(pattern)) {
            throw new ConversionException(
                    "Invalid pattern in expression",
                    "regex contains quantified alternation that could cause ReDoS");
        }

        int maxDepth = computeMaxNestingDepth(pattern);
        if (maxDepth > MAX_NESTING_DEPTH) {
            throw new ConversionException(
                    "Invalid pattern in expression",
                    String.format(java.util.Locale.ROOT, "nesting depth %d exceeds limit of %d", maxDepth, MAX_NESTING_DEPTH));
        }

        checkCompilesAsRe2(re2Pattern);
    }

    /**
     * Reports whether the pattern has a <code>\Q</code> escape anywhere, in a bracket expression
     * too. An escaped backslash, <code>\\Q</code>, is a backslash and then {@code Q}, and is not
     * one.
     */
    private static boolean hasQuotedText(String pattern) {
        for (int i = 0; i + 1 < pattern.length(); i++) {
            if (pattern.charAt(i) == '\\') {
                if (pattern.charAt(i + 1) == 'Q') {
                    return true;
                }
                i++;
            }
        }
        return false;
    }

    /**
     * Refuses an inline flag group that the engines read differently: extended mode
     * <code>(?x)</code> anywhere, white space in a flag group, every flag but <code>i</code>, and a standalone flag group anywhere but at the start of
     * the pattern or right after a leading <code>(?i)</code>. The flag part of a group is every
     * letter, {@code -} and white space after the <code>(?</code>, so an {@code x} or a space
     * anywhere in it is refused whatever follows: Java's flag parser skips white space once
     * {@code x} is on, so <code>(?x )</code> and <code>(?x :...)</code> are extended mode there.
     * Any flag other than {@code i} is refused: {@code m}, {@code s}, {@code U}, {@code -}, and
     * the flags only Java has, such as {@code d} and {@code u}.
     * The pattern is the one {@link #maskLiterals(String)} returns.
     */
    private static void checkInlineFlags(String pattern) throws ConversionException {
        int start = pattern.startsWith("(?i)") ? 4 : 0;
        for (int i = 0; i + 1 < pattern.length(); i++) {
            if (pattern.charAt(i) != '(' || pattern.charAt(i + 1) != '?') {
                continue;
            }
            int j = i + 2;
            while (j < pattern.length()
                    && (isAsciiLetter(pattern.charAt(j)) || pattern.charAt(j) == '-' || isAsciiSpace(pattern.charAt(j)))) {
                j++;
            }
            String flags = pattern.substring(i + 2, j);
            if (flags.indexOf('x') >= 0) {
                throw invalid("extended mode (?x) is not supported");
            }
            if (flags.chars().anyMatch(c -> isAsciiSpace((char) c))) {
                throw invalid("white space in an inline flag group is not supported");
            }
            if (j == i + 2 || j == pattern.length() || (pattern.charAt(j) != ')' && pattern.charAt(j) != ':')) {
                continue; // (?:, (?=, (?P<name>, ... or no flag group
            }
            if (flags.chars().anyMatch(c -> c != 'i')) {
                throw invalid("inline flags other than (?i) are not supported");
            }
            if (pattern.charAt(j) == ')' && i != 0 && i != start) {
                throw invalid("an inline flag group such as (?i) is supported only at the start of the pattern");
            }
        }
    }

    /**
     * Refuses a <code>{</code> that does not open a well-formed counted repetition where the
     * engines disagree on it or the dialect's engine rejects it. A well-formed count is
     * <code>{n}</code>, <code>{n,}</code> or <code>{n,m}</code>, of ASCII digits with no spaces
     * and no leading zero on a number of more than one digit. A count with a space or such a
     * leading zero is refused whatever {@code braces} says. The pattern is the one
     * {@link #maskLiterals(String)} returns, so a brace in a bracket expression or after a
     * backslash is not seen.
     */
    private static void checkBraces(String pattern, BraceMode braces) throws ConversionException {
        for (int i = 0; i < pattern.length(); i++) {
            if (pattern.charAt(i) != '{' || countedRepeatEnd(pattern, i) > 0) {
                continue;
            }
            String ambiguous = ambiguousCountAt(pattern, i);
            if (ambiguous != null) {
                throw invalid("repetition count " + ambiguous + " has a space or a leading zero, which regex "
                        + "engines read differently; write it as {n}, {n,} or {n,m}");
            }
            switch (braces) {
                case LITERAL -> {
                }
                case LITERAL_BEFORE_NON_DIGIT -> {
                    if (i + 1 < pattern.length() && isAsciiDigit(pattern.charAt(i + 1))) {
                        throw invalid("a { followed by a digit must open a repetition count {n}, {n,} or {n,m} "
                                + "on this dialect");
                    }
                }
                case COUNT_ONLY -> throw invalid("a { must open a repetition count {n}, {n,} or {n,m} on this "
                        + "dialect; write a literal brace as \\{");
            }
        }
    }

    /**
     * Returns the brace opening at {@code pattern[i]} if it holds only digits, commas and white
     * space, at least one digit, and a space or a number of more than one digit with a leading
     * zero, such as <code>{01,2}</code>, <code>{1, }</code> or <code>{ 3}</code>; otherwise null.
     */
    private static String ambiguousCountAt(String pattern, int i) {
        int end = pattern.indexOf('}', i);
        if (end < 0) {
            return null;
        }
        String body = pattern.substring(i + 1, end);
        boolean digits = false;
        boolean space = false;
        boolean leadingZero = false;
        for (int k = 0; k < body.length(); k++) {
            char c = body.charAt(k);
            if (isAsciiDigit(c)) {
                digits = true;
                if (c == '0' && (k == 0 || !isAsciiDigit(body.charAt(k - 1)))
                        && k + 1 < body.length() && isAsciiDigit(body.charAt(k + 1))) {
                    leadingZero = true;
                }
            } else if (c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\u000B') {
                space = true;
            } else if (c != ',') {
                return null;
            }
        }
        return digits && (space || leadingZero) ? pattern.substring(i, end + 1) : null;
    }

    /**
     * Returns the pattern with a backslash before each <code>{</code> that RE2 reads as literal
     * text, one outside a bracket expression, an escape and quoted text that does not open a
     * well-formed counted repetition. {@code java.util.regex} rejects such a brace ("Illegal
     * repetition"), so a dialect whose engine is RE2 checks that a pattern compiles with this
     * form of it.
     *
     * @param pattern the RE2 regex pattern
     * @return the pattern with its literal braces escaped
     */
    public static String escapeLiteralBraces(String pattern) {
        StringBuilder out = new StringBuilder(pattern.length() + 4);
        int i = 0;
        while (i < pattern.length()) {
            char ch = pattern.charAt(i);
            int next;
            if (ch == '\\') {
                if (i + 1 < pattern.length() && pattern.charAt(i + 1) == 'Q') {
                    int end = pattern.indexOf("\\E", i + 2);
                    next = end < 0 ? pattern.length() : end + 2;
                } else {
                    next = skipEscape(pattern, i);
                }
            } else if (ch == '[') {
                int end = bracketEnd(pattern, i);
                next = end < 0 ? pattern.length() : end + 1;
            } else {
                if (ch == '{' && countedRepeatEnd(pattern, i) < 0) {
                    out.append('\\');
                }
                next = i + 1;
            }
            out.append(pattern, i, next);
            i = next;
        }
        return out.toString();
    }

    /**
     * Reports whether a bracket expression of the pattern holds a <code>[</code> that is not
     * escaped, a POSIX class such as <code>[:alpha:]</code> among them, or the two characters
     * <code>&amp;&amp;</code>. RE2 reads such a <code>[</code> as a member and
     * <code>&amp;&amp;</code> as two members; ICU and Java read a nested class and an
     * intersection. An escape, in a bracket expression or out of one, is one character:
     * <code>\[</code> and <code>\&amp;</code> are members. An unterminated bracket expression
     * is left to {@link #checkCompilesAsRe2(String)}.
     */
    private static boolean hasNestedSetSyntax(String pattern) {
        int i = 0;
        while (i < pattern.length()) {
            char ch = pattern.charAt(i);
            if (ch == '\\') {
                i = skipEscape(pattern, i);
            } else if (ch == '[') {
                int end = bracketEnd(pattern, i);
                if (end < 0) {
                    return false;
                }
                int j = i + 1;
                if (j < end && pattern.charAt(j) == '^') {
                    j++;
                }
                while (j < end) {
                    char c = pattern.charAt(j);
                    if (c == '\\') {
                        j = skipEscape(pattern, j);
                    } else if (c == '[' || (c == '&' && j + 1 < end && pattern.charAt(j + 1) == '&')) {
                        return true;
                    } else {
                        j++;
                    }
                }
                i = end + 1;
            } else {
                i++;
            }
        }
        return false;
    }

    /**
     * Refuses a pattern that does not compile as RE2 (suite SPEC.md, "Regular expression
     * safety", rule 9), whatever the engine of the dialect, and a backreference anywhere.
     *
     * <p>Java has no RE2, and {@code java.util.regex} reads many patterns RE2 rejects, so the
     * pattern is parsed by {@code Re2Syntax}, a port of the checks of Go's {@code regexp/syntax}
     * (the Perl flags RE2's syntax uses): an escape RE2 does not know, a backreference,
     * lookaround, atomic groups, a possessive or doubled quantifier, an unknown Unicode or POSIX
     * class, a count above 1000 and unbalanced parentheses or brackets are refused. A
     * <code>[</code> in a bracket expression is a member there, so
     * <code>([a[b]c)]+)+b</code>, an unbalanced parenthesis in RE2, is refused, and
     * <code>^[[(]</code> compiles.</p>
     *
     * <p>A backslash and a digit 1 to 9 is refused anywhere, a bracket expression included: a
     * single digit is a backreference RE2 does not compile, and <code>\12</code>, an octal escape
     * in RE2, is a backreference in PostgreSQL, ICU and Java. An escaped backslash,
     * <code>\\1</code>, is a backslash and then {@code 1}.</p>
     *
     * @param pattern the RE2 regex pattern
     * @throws ConversionException if the pattern does not compile as RE2 or has a backreference
     */
    public static void checkCompilesAsRe2(String pattern) throws ConversionException {
        for (int i = 0; i + 1 < pattern.length(); i++) {
            if (pattern.charAt(i) == '\\') {
                char next = pattern.charAt(i + 1);
                if (next >= '1' && next <= '9') {
                    throw invalid("a backreference \\" + next + " is not supported");
                }
                i++;
            }
        }
        String error = Re2Syntax.error(pattern);
        if (error != null) {
            throw invalid("regex pattern does not compile as RE2: " + error);
        }
    }

    private static boolean isAsciiLetter(char c) {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
    }

    private static boolean isAsciiSpace(char c) {
        return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\u000B';
    }

    private static boolean isAsciiDigit(char c) {
        return c >= '0' && c <= '9';
    }

    private static ConversionException invalid(String details) {
        return new ConversionException(ErrorMessages.INVALID_PATTERN, details);
    }

    /**
     * Returns the pattern with each piece that matches one character, and holds no group,
     * alternation or quantifier, replaced by the single character {@code x}: a bracket
     * expression from {@code [} to the {@code ]} that closes it, an escape such as {@code \(}
     * or {@code \d} (with its braces, for {@code \p{Greek}} and {@code \x{41}}), and quoted
     * text from {@code \Q} to {@code \E} or the end. In a bracket expression a {@code ]} right
     * after the {@code [} or after {@code [^} is a member, and so are a class such as
     * {@code [:alpha:]} and an escaped character. The result has the groups, alternations and
     * quantifiers of the pattern and nothing else that the structural checks read as syntax.
     * An unterminated bracket expression is left as it stands, from its {@code [} to the end.
     *
     * @param pattern the regex pattern
     * @return the pattern with its literal pieces masked
     */
    public static String maskLiterals(String pattern) {
        StringBuilder out = new StringBuilder(pattern.length());
        int i = 0;
        while (i < pattern.length()) {
            char ch = pattern.charAt(i);
            if (ch == '\\') {
                if (i + 1 < pattern.length() && pattern.charAt(i + 1) == 'Q') {
                    int end = pattern.indexOf("\\E", i + 2);
                    i = end < 0 ? pattern.length() : end + 2;
                } else {
                    i = skipEscape(pattern, i);
                }
                out.append('x');
            } else if (ch == '[') {
                int end = bracketEnd(pattern, i);
                if (end < 0) {
                    out.append(pattern, i, pattern.length());
                    return out.toString();
                }
                out.append('x');
                i = end + 1;
            } else {
                out.append(ch);
                i++;
            }
        }
        return out.toString();
    }

    /**
     * Returns the offset just past the escape that begins with the backslash at
     * {@code pattern[i]}, including a braced argument: {@code \p{Greek}}, {@code \x{41}}.
     */
    private static int skipEscape(String pattern, int i) {
        if (i + 2 < pattern.length() && pattern.charAt(i + 2) == '{' && "pPx".indexOf(pattern.charAt(i + 1)) >= 0) {
            int end = pattern.indexOf('}', i + 2);
            if (end >= 0) {
                return end + 1;
            }
        }
        return Math.min(i + 2, pattern.length());
    }

    /**
     * Returns the offset of the {@code ]} that closes the bracket expression opening at
     * {@code pattern[start]}, or -1 if none does.
     */
    private static int bracketEnd(String pattern, int start) {
        int i = start + 1;
        if (i < pattern.length() && pattern.charAt(i) == '^') {
            i++;
        }
        if (i < pattern.length() && pattern.charAt(i) == ']') {
            i++; // a ] first in the set is a member
        }
        while (i < pattern.length()) {
            char ch = pattern.charAt(i);
            if (ch == '\\') {
                i = skipEscape(pattern, i);
            } else if (ch == ']') {
                return i;
            } else if (pattern.startsWith("[:", i)) {
                int end = pattern.indexOf(":]", i + 2);
                i = end < 0 ? i + 1 : end + 2;
            } else {
                i++;
            }
        }
        return -1;
    }

    /**
     * Validates that no quantified groups contain inner quantifiers (nested quantifiers).
     * This detects patterns like {@code (a+)+} and {@code (?:a+)+} that can cause catastrophic
     * backtracking. The {@code ?} right after a group's {@code (} is part of the group's opening,
     * not a quantifier, so {@code (?:ab)+} is accepted.
     */
    private static void validateNoNestedQuantifiers(String pattern) throws ConversionException {
        int depth = 0;
        boolean[] groupHasQuantifier = new boolean[pattern.length() + 1]; // oversized but safe
        int stackTop = -1;
        int lastGroupOpen = -2; // the index of the last unescaped '('

        for (int i = 0; i < pattern.length(); i++) {
            char ch = pattern.charAt(i);

            // Skip escaped characters
            if (i > 0 && pattern.charAt(i - 1) == '\\') {
                continue;
            }

            switch (ch) {
                case '(' -> {
                    lastGroupOpen = i;
                    depth++;
                    stackTop++;
                    groupHasQuantifier[stackTop] = false;
                }
                case ')' -> {
                    if (depth > 0) {
                        depth--;
                        if (quantifierAt(pattern, i + 1) && stackTop >= 0 && groupHasQuantifier[stackTop]) {
                            throw new ConversionException(
                                    "Invalid pattern in expression",
                                    "regex contains catastrophic nested quantifiers that could cause ReDoS");
                        }
                        if (stackTop > 0 && groupHasQuantifier[stackTop]) {
                            groupHasQuantifier[stackTop - 1] = true;
                        }
                        if (stackTop >= 0) {
                            stackTop--;
                        }
                    }
                }
                case '*', '+', '?', '{' -> {
                    // The ? of (?:, (?i) and the like opens a group; it is not a quantifier.
                    if (ch == '?' && lastGroupOpen == i - 1) {
                        continue;
                    }
                    if (stackTop >= 0 && quantifierAt(pattern, i)) {
                        groupHasQuantifier[stackTop] = true;
                    }
                }
            }
        }
    }

    /**
     * Reports whether a group that holds an alternation, at its own level or in a group nested
     * in it, repeats without bound: it is followed by {@code *}, {@code +} or a {@code {n,}} or
     * {@code {n,m}} repetition. {@code (a|aa)+b}, {@code (a|(?:aa))+b} and {@code (x(a|aa))+b}
     * each try every way of splitting a run of {@code a} among the alternatives. A {@code |}
     * outside every group, as in {@code a|b+}, and an alternation in a group that is not
     * repeated, {@code (?:a|b)c+}, are not refused; nor are {@code {n}} and {@code ?}, which
     * are bounded, and a brace that opens no counted repetition, {@code (a|b){red,blue}}, which
     * RE2 reads as literal text ({@link #checkBraces} refuses it where the engine does not). The pattern is the one {@link #maskLiterals(String)} returns, so a {@code |}
     * in a bracket expression or after a backslash is no alternation.
     */
    private static boolean hasQuantifiedAlternation(String pattern) {
        boolean[] hasAlt = new boolean[pattern.length() + 1]; // per open group: holds an alternation
        int top = -1;
        for (int i = 0; i < pattern.length(); i++) {
            switch (pattern.charAt(i)) {
                case '\\' -> i++;
                case '(' -> hasAlt[++top] = false;
                case '|' -> {
                    if (top >= 0) {
                        hasAlt[top] = true;
                    }
                }
                case ')' -> {
                    if (top < 0) {
                        continue;
                    }
                    boolean alt = hasAlt[top--];
                    if (!alt) {
                        continue;
                    }
                    if (unboundedRepeatAt(pattern, i + 1)) {
                        return true;
                    }
                    if (top >= 0) {
                        hasAlt[top] = true;
                    }
                }
                default -> {
                }
            }
        }
        return false;
    }

    /**
     * Reports whether {@code pattern[i..]} opens with {@code *}, {@code +} or a counted
     * repetition with a comma, {@code {n,}} or {@code {n,m}}.
     */
    private static boolean unboundedRepeatAt(String pattern, int i) {
        if (i >= pattern.length()) {
            return false;
        }
        char ch = pattern.charAt(i);
        if (ch == '*' || ch == '+') {
            return true;
        }
        int end = countedRepeatEnd(pattern, i);
        return end > 0 && pattern.substring(i, end).indexOf(',') >= 0;
    }

    /**
     * Reports whether {@code pattern[i..]} opens with a quantifier: {@code *}, {@code +},
     * {@code ?} or a counted repetition, {@code {n}}, {@code {n,}} or {@code {n,m}}.
     */
    private static boolean quantifierAt(String pattern, int i) {
        if (i >= pattern.length()) {
            return false;
        }
        char ch = pattern.charAt(i);
        return ch == '*' || ch == '+' || ch == '?' || countedRepeatEnd(pattern, i) > 0;
    }

    /**
     * Returns the offset of the closing brace of the well-formed counted repetition,
     * {@code {n}}, {@code {n,}} or {@code {n,m}}, opening at {@code pattern[i]}, or -1 if none
     * opens there. Each number is ASCII digits with no leading zero unless it is 0.
     * {@link #checkBraces} refuses, or lets through as literal text, every other brace.
     */
    private static int countedRepeatEnd(String pattern, int i) {
        if (i >= pattern.length() || pattern.charAt(i) != '{') {
            return -1;
        }
        int j = countNumberEnd(pattern, i + 1);
        if (j < 0) {
            return -1;
        }
        if (j < pattern.length() && pattern.charAt(j) == ',') {
            j++;
            if (j < pattern.length() && isAsciiDigit(pattern.charAt(j))) {
                j = countNumberEnd(pattern, j);
                if (j < 0) {
                    return -1;
                }
            }
        }
        return j < pattern.length() && pattern.charAt(j) == '}' ? j : -1;
    }

    /**
     * Returns the offset just past the number of a count that starts at {@code pattern[i]}, or
     * -1 if there is none or it has a leading zero.
     */
    private static int countNumberEnd(String pattern, int i) {
        int j = i;
        while (j < pattern.length() && isAsciiDigit(pattern.charAt(j))) {
            j++;
        }
        if (j == i || (pattern.charAt(i) == '0' && j - i > 1)) {
            return -1;
        }
        return j;
    }

    /**
     * Counts the number of unescaped opening parentheses in the pattern.
     */
    private static int countUnescapedParens(String pattern) {
        int count = 0;
        for (int i = 0; i < pattern.length(); i++) {
            if (pattern.charAt(i) == '(' && (i == 0 || pattern.charAt(i - 1) != '\\')) {
                count++;
            }
        }
        return count;
    }

    /**
     * Computes the maximum nesting depth of parenthesized groups in the pattern.
     */
    private static int computeMaxNestingDepth(String pattern) {
        int maxDepth = 0;
        int currentDepth = 0;
        for (int i = 0; i < pattern.length(); i++) {
            char ch = pattern.charAt(i);
            if (ch == '(' && (i == 0 || pattern.charAt(i - 1) != '\\')) {
                currentDepth++;
                if (currentDepth > maxDepth) {
                    maxDepth = currentDepth;
                }
            } else if (ch == ')' && (i == 0 || pattern.charAt(i - 1) != '\\')) {
                currentDepth--;
            }
        }
        return maxDepth;
    }
}
